/**
 * Transparent loopback TCP fault-injection proxy + shared real-broker helper for
 * sdk/typescript tests (runtime-neutral: Bun, Node 20+, Deno 2+).
 * Every normal command flows verbatim to a real spawned `bun src/main.ts` broker.
 */
import type { ChildProcess } from 'node:child_process';
import { createServer, connect, type Server, type Socket } from 'node:net';
import { decodeFrame, FrameParser, frame } from '../src/frame.js';
import { encodeMessagePack } from '../src/msgpack-encode.js';
import { cleanTempDirs, startServer } from './harness.js';

export interface ProxiedSdkCommand {
  readonly cmd: string;
  readonly payload: Record<string, unknown>;
}

export type SdkProxyAction =
  | 'forward'
  | 'hold'
  | 'drop'
  | { readonly reply: Record<string, unknown> }
  | { readonly rawBytes: Buffer }
  | { readonly delayMs: number };

export interface RealSdkTcpProxyOptions {
  readonly upstreamPort: number;
  onRequest?: (cmd: string, payload: Record<string, unknown>) => SdkProxyAction;
  onResponse?: (payload: Record<string, unknown>) => SdkProxyAction;
}

export interface RealSdkTcpProxy {
  readonly port: number;
  readonly commands: ProxiedSdkCommand[];
  close(): Promise<void>;
}

let sharedBroker: { port: number; proc: ChildProcess } | null = null;
let sharedBrokerPromise: Promise<{ port: number; proc: ChildProcess }> | null = null;
let exitHookRegistered = false;
let queueCounter = 0;

export function uniqueQueue(prefix: string): string {
  queueCounter += 1;
  return `sdk-ts-${prefix}-${Date.now().toString(36)}-${queueCounter}-${Math.random().toString(36).slice(2, 6)}`;
}

/** Lazily start a single shared real `bunqueue` broker for the test process. */
export async function getSharedBrokerPort(): Promise<number> {
  if (sharedBroker && sharedBroker.proc.exitCode === null) {
    return sharedBroker.port;
  }
  if (!sharedBrokerPromise) {
    sharedBrokerPromise = startServer()
      .then((started) => {
        sharedBroker = started;
        // Allow bun test to exit without waiting on the shared broker; closing stdin on
        // parent exit triggers parent-eof-exit.ts so zero bun processes survive.
        started.proc.unref();
        (started.proc.stdin as { unref?: () => void } | null)?.unref?.();
        if (!exitHookRegistered) {
          exitHookRegistered = true;
          process.once('exit', () => {
            if (sharedBroker && sharedBroker.proc.exitCode === null) {
              try {
                sharedBroker.proc.stdin?.end();
                sharedBroker.proc.kill('SIGKILL');
              } catch {
                /* ignore */
              }
            }
            cleanTempDirs();
          });
        }
        return started;
      })
      .catch((err) => {
        sharedBrokerPromise = null;
        throw err;
      });
  }
  const started = await sharedBrokerPromise;
  return started.port;
}

export async function stopSharedBroker(): Promise<void> {
  const current = sharedBroker;
  sharedBroker = null;
  sharedBrokerPromise = null;
  if (current && current.proc.exitCode === null) {
    await new Promise<void>((resolve) => {
      current.proc.once('exit', () => resolve());
      current.proc.stdin?.end();
      current.proc.kill('SIGTERM');
      setTimeout(() => {
        if (current.proc.exitCode === null) current.proc.kill('SIGKILL');
        resolve();
      }, 3_000).unref();
    });
  }
  cleanTempDirs();
}

export async function startRealTcpProxy(options: RealSdkTcpProxyOptions): Promise<RealSdkTcpProxy> {
  const commands: ProxiedSdkCommand[] = [];
  const sockets = new Set<Socket>();
  const allTimers = new Set<ReturnType<typeof setTimeout>>();
  let closed = false;

  const server: Server = createServer((client) => {
    sockets.add(client);
    const clientParser = new FrameParser();
    const upstreamParser = new FrameParser();
    const pendingToUpstream: Buffer[] = [];
    const connTimers = new Set<ReturnType<typeof setTimeout>>();
    let upstreamReady = false;
    let peerClosed = false;

    const scheduleTimer = (delayMs: number, fn: () => void) => {
      const timer = setTimeout(() => {
        connTimers.delete(timer);
        allTimers.delete(timer);
        if (!peerClosed && !closed) fn();
      }, delayMs);
      timer.unref?.();
      connTimers.add(timer);
      allTimers.add(timer);
    };

    const upstream = connect({ host: '127.0.0.1', port: options.upstreamPort }, () => {
      if (peerClosed || closed) {
        upstream.destroy();
        return;
      }
      upstreamReady = true;
      for (const buf of pendingToUpstream) upstream.write(buf);
      pendingToUpstream.length = 0;
    });
    sockets.add(upstream);

    const teardown = () => {
      if (peerClosed) return;
      peerClosed = true;
      for (const t of connTimers) {
        clearTimeout(t);
        allTimers.delete(t);
      }
      connTimers.clear();
      sockets.delete(client);
      sockets.delete(upstream);
      if (!client.destroyed) client.destroy();
      if (!upstream.destroyed) upstream.destroy();
    };

    const sendUpstream = (buf: Buffer) => {
      if (peerClosed || closed) return;
      if (upstreamReady) upstream.write(buf);
      else pendingToUpstream.push(buf);
    };

    client.on('data', (chunk: Buffer) => {
      if (peerClosed || closed) return;
      let frames: Buffer[];
      try {
        frames = clientParser.addData(chunk);
      } catch {
        teardown();
        return;
      }
      for (const body of frames) {
        const framed = frame(body);
        let decoded: unknown;
        try {
          decoded = decodeFrame(body);
        } catch {
          sendUpstream(framed);
          continue;
        }
        const payload =
          decoded && typeof decoded === 'object' ? (decoded as Record<string, unknown>) : {};
        const cmd = typeof payload.cmd === 'string' ? payload.cmd : '';
        commands.push({ cmd, payload });
        const action = options.onRequest?.(cmd, payload) ?? 'forward';
        if (action === 'hold') continue;
        if (action === 'drop') {
          teardown();
          return;
        }
        if (action === 'forward') {
          sendUpstream(framed);
        } else if ('reply' in action) {
          const reply: Record<string, unknown> = { ...action.reply };
          if (payload.reqId !== undefined && reply.reqId === undefined) {
            reply.reqId = payload.reqId;
          }
          client.write(frame(encodeMessagePack(reply)));
        } else if ('rawBytes' in action) {
          client.write(action.rawBytes);
        } else if ('delayMs' in action) {
          scheduleTimer(action.delayMs, () => sendUpstream(framed));
        }
      }
    });

    upstream.on('data', (chunk: Buffer) => {
      if (peerClosed || closed) return;
      if (!options.onResponse) {
        client.write(chunk);
        return;
      }
      let frames: Buffer[];
      try {
        frames = upstreamParser.addData(chunk);
      } catch {
        teardown();
        return;
      }
      for (const body of frames) {
        const framed = frame(body);
        let decoded: unknown;
        try {
          decoded = decodeFrame(body);
        } catch {
          client.write(framed);
          continue;
        }
        const payload =
          decoded && typeof decoded === 'object' ? (decoded as Record<string, unknown>) : {};
        const action = options.onResponse(payload);
        if (action === 'hold') continue;
        if (action === 'drop') {
          teardown();
          return;
        }
        if (action === 'forward') {
          client.write(framed);
        } else if ('reply' in action) {
          client.write(frame(encodeMessagePack(action.reply)));
        } else if ('rawBytes' in action) {
          client.write(action.rawBytes);
        } else if ('delayMs' in action) {
          scheduleTimer(action.delayMs, () => client.write(framed));
        }
      }
    });

    client.on('close', teardown);
    client.on('error', teardown);
    upstream.on('close', teardown);
    upstream.on('error', teardown);
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  const port = typeof addr === 'object' && addr ? addr.port : 0;

  return {
    port,
    commands,
    async close() {
      closed = true;
      for (const t of allTimers) clearTimeout(t);
      allTimers.clear();
      for (const s of [...sockets]) {
        s.destroy();
      }
      sockets.clear();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
