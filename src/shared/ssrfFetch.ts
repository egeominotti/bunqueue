/**
 * IP-pinned outbound HTTP/HTTPS request helper with SSRF and redirect protection.
 *
 * Shared by WebhookManager and MCP HttpHandlerRegistry so both enforce identical
 * scheme checks, DNS resolution validation, socket-level IP pinning (eliminating
 * DNS rebinding TOCTOU), manual redirect refusal, and bounded response reading.
 */

import { lookup } from 'node:dns/promises';
import http from 'node:http';
import https from 'node:https';
import type { LookupAddress } from 'node:dns';
import { validateWebhookIp, validateWebhookUrl } from './webhookValidation';

export type HostResolver = (hostname: string) => Promise<Array<{ address: string }>>;

export interface PinnedRequestOptions {
  readonly url: string;
  readonly method: 'GET' | 'POST' | 'PUT' | 'DELETE';
  readonly headers?: Record<string, string>;
  readonly body?: string;
  readonly timeoutMs: number;
  readonly validateUrls: boolean;
  readonly resolveHost?: HostResolver;
  /** Maximum response body bytes to buffer (0 = discard body without buffering). */
  readonly maxResponseBytes: number;
}

export interface PinnedResponse {
  readonly status: number;
  readonly contentType: string;
  readonly bodyText: string;
}

export class SsrfBlockedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SsrfBlockedError';
  }
}

const IPV4_LITERAL_RE = /^\d{1,3}(\.\d{1,3}){3}$/;

/** Parse URL and strictly require http: or https: regardless of validateUrls. */
export function parseHttpUrl(rawUrl: string): URL {
  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    throw new SsrfBlockedError('Invalid URL format');
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new SsrfBlockedError('URL must use http or https protocol');
  }
  return parsed;
}

function isIpLiteral(hostname: string): boolean {
  return hostname.startsWith('[') || hostname.includes(':') || IPV4_LITERAL_RE.test(hostname);
}

function stripIpv6Brackets(hostname: string): string {
  return hostname.startsWith('[') && hostname.endsWith(']') ? hostname.slice(1, -1) : hostname;
}

/** Validate URL and resolve + pin an IP address when SSRF validation is enabled. */
async function resolvePinnedAddress(
  rawUrl: string,
  validateUrls: boolean,
  resolveHost: HostResolver
): Promise<{ parsed: URL; pinnedIp: string | null; family: 4 | 6 }> {
  const parsed = parseHttpUrl(rawUrl);
  if (!validateUrls) {
    return { parsed, pinnedIp: null, family: 4 };
  }

  const urlError = validateWebhookUrl(rawUrl);
  if (urlError) throw new SsrfBlockedError(urlError);

  const host = parsed.hostname;
  if (isIpLiteral(host)) {
    const bare = stripIpv6Brackets(host);
    const ipError = validateWebhookIp(bare);
    if (ipError) throw new SsrfBlockedError(ipError);
    return { parsed, pinnedIp: bare, family: bare.includes(':') ? 6 : 4 };
  }

  const resolved = await resolveHost(host);
  if (!Array.isArray(resolved) || resolved.length === 0) {
    throw new SsrfBlockedError('DNS resolution returned no addresses');
  }
  for (const entry of resolved) {
    const ipError = validateWebhookIp(entry.address);
    if (ipError) throw new SsrfBlockedError(ipError);
  }

  const first = resolved[0].address.trim();
  return { parsed, pinnedIp: first, family: first.includes(':') ? 6 : 4 };
}

function buildPinnedLookup(pinnedIp: string, family: 4 | 6) {
  return (
    _hostname: string,
    options: unknown,
    callback: (
      err: NodeJS.ErrnoException | null,
      address: string | LookupAddress[],
      family?: number
    ) => void
  ): void => {
    if (typeof options === 'object' && options !== null && (options as { all?: boolean }).all) {
      callback(null, [{ address: pinnedIp, family }]);
      return;
    }
    callback(null, pinnedIp, family);
  };
}

/** Execute an outbound HTTP/HTTPS request with IP pinning, redirect refusal, and response cap. */
export async function pinnedSsrfRequest(options: PinnedRequestOptions): Promise<PinnedResponse> {
  const resolver: HostResolver = options.resolveHost ?? ((host) => lookup(host, { all: true }));
  const { parsed, pinnedIp, family } = await resolvePinnedAddress(
    options.url,
    options.validateUrls,
    resolver
  );

  const isHttps = parsed.protocol === 'https:';
  const transport = isHttps ? https : http;
  const bareHost = stripIpv6Brackets(parsed.hostname);
  const headers: Record<string, string> = { ...options.headers };
  const hasContentLength = Object.keys(headers).some((k) => k.toLowerCase() === 'content-length');
  if (options.body !== undefined && !hasContentLength) {
    headers['Content-Length'] = String(Buffer.byteLength(options.body));
  }
  const hasAuthHeader = Object.keys(headers).some((k) => k.toLowerCase() === 'authorization');
  if (!hasAuthHeader && (parsed.username || parsed.password)) {
    let creds: string;
    try {
      creds = `${decodeURIComponent(parsed.username)}:${decodeURIComponent(parsed.password)}`;
    } catch {
      throw new SsrfBlockedError('Invalid URL credentials encoding');
    }
    headers.Authorization = `Basic ${Buffer.from(creds, 'utf8').toString('base64')}`;
  }

  return await new Promise<PinnedResponse>((resolve, reject) => {
    let settled = false;
    const finish = (err: Error | null, value?: PinnedResponse): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (err) reject(err);
      else resolve(value!);
    };

    const reqOptions: https.RequestOptions = {
      protocol: parsed.protocol,
      hostname: bareHost,
      port: parsed.port ? Number(parsed.port) : isHttps ? 443 : 80,
      path: `${parsed.pathname}${parsed.search}`,
      method: options.method,
      headers,
      agent: false,
      ...(isHttps && !isIpLiteral(parsed.hostname) ? { servername: bareHost } : {}),
      ...(pinnedIp !== null ? { lookup: buildPinnedLookup(pinnedIp, family) as never } : {}),
    };

    const req = transport.request(reqOptions, (res) => {
      const status = res.statusCode ?? 0;
      const rawCt = res.headers['content-type'];
      const contentType = Array.isArray(rawCt) ? rawCt.join(', ') : (rawCt ?? '');

      if (status >= 300 && status < 400) {
        res.resume();
        req.destroy();
        finish(new SsrfBlockedError('Redirect blocked for SSRF protection'));
        return;
      }

      if (options.maxResponseBytes <= 0) {
        res.resume();
        res.once('end', () => finish(null, { status, contentType, bodyText: '' }));
        res.once('error', (err) => finish(err instanceof Error ? err : new Error(String(err))));
        return;
      }

      const chunks: Buffer[] = [];
      let total = 0;
      res.on('data', (chunk: Buffer | string) => {
        const buf = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
        total += buf.byteLength;
        if (total > options.maxResponseBytes) {
          req.destroy();
          res.destroy();
          finish(
            new Error(
              `Response body exceeds maximum allowed size (${options.maxResponseBytes} bytes)`
            )
          );
          return;
        }
        chunks.push(buf);
      });
      res.once('end', () => {
        finish(null, {
          status,
          contentType,
          bodyText: Buffer.concat(chunks, total).toString('utf8'),
        });
      });
      res.once('error', (err) => finish(err instanceof Error ? err : new Error(String(err))));
    });

    const timer = setTimeout(() => {
      req.destroy(new Error(`Request timed out after ${options.timeoutMs}ms`));
    }, options.timeoutMs);

    req.once('error', (err) => finish(err instanceof Error ? err : new Error(String(err))));
    if (options.body !== undefined) req.write(options.body);
    req.end();
  });
}
