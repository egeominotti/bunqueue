/**
 * HTTP Handler Registry
 * Spawns Workers that auto-process jobs via HTTP calls.
 * Allows AI agents to register handlers so cron/queued jobs execute automatically.
 *
 * The workers run where the MCP backend's jobs live: embedded by default, or over TCP
 * against the remote broker when the registry is given a connection (TCP mode).
 */

import type { Job, WorkerOptions } from '../client/types';
import { brokerConnectionFromEnv } from './backend/tcp/env';
import { Worker } from '../client/worker/worker';
import { parseHttpUrl, pinnedSsrfRequest, type HostResolver } from '../shared/ssrfFetch';
import { validateWebhookUrl } from '../shared/webhookValidation';

export const DEFAULT_MAX_HTTP_HANDLERS = 64;
export const DEFAULT_MAX_HANDLER_RESPONSE_BYTES = 1024 * 1024;
const MAX_HANDLER_HEADERS = 32;
const MAX_HANDLER_HEADER_VALUE_LEN = 4096;
const HEADER_CRLF_RE = /[\r\n\0]/;
const RFC7230_HEADER_NAME_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const FORBIDDEN_HANDLER_HEADERS = new Set([
  'host',
  'content-length',
  'transfer-encoding',
  'connection',
  'te',
  'upgrade',
  'proxy-connection',
  'keep-alive',
]);

export interface HttpHandlerRegistryOptions {
  /** Enforce SSRF protection on handler URLs and DNS resolutions (default true). */
  validateUrls?: boolean;
  /** Maximum distinct queue handlers allowed simultaneously (default 64). */
  maxHandlers?: number;
  /** Maximum response body bytes buffered per handler invocation (default 1 MiB). */
  maxResponseBytes?: number;
  /** Optional DNS resolver seam for tests. */
  resolveHost?: HostResolver;
}

export interface HttpHandler {
  url: string;
  method: 'GET' | 'POST' | 'PUT' | 'DELETE';
  headers?: Record<string, string>;
  body?: unknown;
  timeoutMs?: number;
}

/** Remote broker the handler workers connect to in TCP mode. */
export interface HandlerConnection {
  host?: string;
  port?: number;
  token?: string;
}

interface ActiveHandler {
  handler: HttpHandler;
  worker: Worker;
}

/**
 * The handler connection for an MCP server environment: the remote broker when
 * BUNQUEUE_MODE=tcp (BUNQUEUE_HOST / BUNQUEUE_PORT / BUNQUEUE_TOKEN, parsed like
 * createBackend), otherwise undefined (embedded). A TCP-mode MCP server must never open a
 * local embedded database for its handlers.
 */
export function handlerConnectionFromEnv(
  env: Record<string, string | undefined> = process.env
): HandlerConnection | undefined {
  if ((env.BUNQUEUE_MODE ?? 'embedded') !== 'tcp') return undefined;
  return brokerConnectionFromEnv(env);
}

function validateHandlerHeaders(headers: Record<string, string> | undefined): void {
  if (!headers) return;
  const entries = Object.entries(headers);
  if (entries.length > MAX_HANDLER_HEADERS) {
    throw new Error(`Too many custom headers (max ${MAX_HANDLER_HEADERS})`);
  }
  for (const [key, value] of entries) {
    if (!key || key.length > 256 || !RFC7230_HEADER_NAME_RE.test(key)) {
      throw new Error(`Invalid HTTP header name: ${key}`);
    }
    if (FORBIDDEN_HANDLER_HEADERS.has(key.toLowerCase())) {
      throw new Error(`Forbidden HTTP header name: ${key}`);
    }
    if (
      typeof value !== 'string' ||
      HEADER_CRLF_RE.test(value) ||
      value.length > MAX_HANDLER_HEADER_VALUE_LEN
    ) {
      throw new Error(`Invalid HTTP header value for "${key}"`);
    }
  }
}

/** Job processor that forwards the job to the handler's HTTP endpoint with SSRF protection. */
function httpProcessor(
  handler: HttpHandler,
  opts: { validateUrls: boolean; maxResponseBytes: number; resolveHost?: HostResolver }
) {
  const timeout = handler.timeoutMs ?? 30_000;
  return async (job: Job) => {
    const body =
      handler.method !== 'GET' && handler.method !== 'DELETE'
        ? JSON.stringify(handler.body ?? job.data)
        : undefined;

    const res = await pinnedSsrfRequest({
      url: handler.url,
      method: handler.method,
      headers: {
        'Content-Type': 'application/json',
        ...handler.headers,
      },
      body,
      timeoutMs: timeout,
      validateUrls: opts.validateUrls,
      resolveHost: opts.resolveHost,
      maxResponseBytes: opts.maxResponseBytes,
    });

    const resBody: unknown =
      res.contentType.includes('json') && res.bodyText.length > 0
        ? JSON.parse(res.bodyText)
        : res.bodyText;

    if (res.status < 200 || res.status >= 300) {
      throw new Error(
        `HTTP ${res.status}: ${typeof resBody === 'string' ? resBody : JSON.stringify(resBody)}`
      );
    }

    return { status: res.status, body: resBody };
  };
}

export class HttpHandlerRegistry {
  private readonly handlers = new Map<string, ActiveHandler>();
  private readonly validateUrls: boolean;
  private readonly maxHandlers: number;
  private readonly maxResponseBytes: number;
  private readonly resolveHost?: HostResolver;

  /** @param connection the remote broker (TCP mode); omit to process jobs embedded. */
  constructor(
    private readonly connection?: HandlerConnection,
    options?: HttpHandlerRegistryOptions
  ) {
    this.validateUrls = options?.validateUrls !== false;
    this.maxHandlers = options?.maxHandlers ?? DEFAULT_MAX_HTTP_HANDLERS;
    this.maxResponseBytes = options?.maxResponseBytes ?? DEFAULT_MAX_HANDLER_RESPONSE_BYTES;
    this.resolveHost = options?.resolveHost;
  }

  register(queue: string, handler: HttpHandler): void {
    // Always enforce http:/https: scheme to block file:// local file reads.
    parseHttpUrl(handler.url);
    if (this.validateUrls) {
      const urlError = validateWebhookUrl(handler.url);
      if (urlError) throw new Error(urlError);
    }
    validateHandlerHeaders(handler.headers);

    const replacing = this.handlers.has(queue);
    if (!replacing && this.handlers.size >= this.maxHandlers) {
      throw new Error(`Maximum HTTP handler limit reached (${this.maxHandlers})`);
    }
    // Stop existing handler on this queue if any
    if (replacing) {
      this.unregister(queue);
    }

    const worker = new Worker(
      queue,
      httpProcessor(handler, {
        validateUrls: this.validateUrls,
        maxResponseBytes: this.maxResponseBytes,
        resolveHost: this.resolveHost,
      }),
      this.workerOptions()
    );
    // Worker infrastructure errors (registration, heartbeats) must not crash the MCP
    // server; report them on stderr, which never carries MCP protocol traffic.
    worker.on('error', (error: Error) => {
      if (this.handlers.get(queue)?.worker !== worker) return;
      process.stderr.write(`bunqueue MCP: HTTP handler on queue "${queue}": ${error.message}\n`);
    });

    this.handlers.set(queue, { handler, worker });
  }

  unregister(queue: string): boolean {
    const entry = this.handlers.get(queue);
    if (!entry) return false;

    this.handlers.delete(queue);
    void entry.worker.close(true);
    return true;
  }

  list(): Array<{ queue: string; handler: HttpHandler; active: boolean }> {
    const result: Array<{ queue: string; handler: HttpHandler; active: boolean }> = [];
    for (const [queue, entry] of this.handlers) {
      result.push({
        queue,
        handler: entry.handler,
        active: entry.worker.isRunning(),
      });
    }
    return result;
  }

  shutdown(): void {
    const entries = [...this.handlers.values()];
    this.handlers.clear();
    for (const entry of entries) {
      void entry.worker.close(true);
    }
  }

  private workerOptions(): WorkerOptions {
    if (!this.connection) return { embedded: true, concurrency: 1 };
    const { host, port, token } = this.connection;
    return { embedded: false, concurrency: 1, connection: { host, port, token } };
  }
}
