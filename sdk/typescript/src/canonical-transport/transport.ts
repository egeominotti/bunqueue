/** Node socket boundary; command, health, retry and event behavior stays canonical. */
import { createConnection as connectTcp, type Socket } from 'node:net';
import { connect as connectTls } from 'node:tls';
import {
  FrameParser,
  FrameSizeError,
} from '../../../../src/infrastructure/server/protocol/frameParser.js';
import type { SocketWrapper } from '../../../../src/client/tcp/types/socket.js';
import { safeTimeout, type SafeTimer } from '../../../../src/shared/timers.js';
import type {
  ConnectionEvents,
  ConnectionResult,
  ConnectionTarget,
} from '../../../../src/client/tcp/transport.js';
import { buildClientTls, stripBrackets, tlsRequiresVerification } from './tls.js';

export type { ConnectionEvents, ConnectionResult, ConnectionTarget };
export { buildClientTls, stripBrackets, tlsRequiresVerification };

export const CLIENT_MAX_WRITE_QUEUE_BYTES = 64 * 1024 * 1024 + 4;
const MAX_WRITE_QUEUE_BYTES = CLIENT_MAX_WRITE_QUEUE_BYTES;
const CORK_FLUSH_BYTES = 64 * 1024;

function toFrameError(error: unknown): Error {
  if (error instanceof FrameSizeError) {
    return new Error(
      `Frame too large: ${error.requestedSize} bytes exceeds maximum ${error.maxSize}`
    );
  }
  return error instanceof Error ? error : new Error(String(error));
}

export function createConnection(
  target: ConnectionTarget,
  connectTimeout: number,
  events: ConnectionEvents
): Promise<ConnectionResult> {
  return new Promise((resolve, reject) => {
    const socketPath = target.socketPath || undefined;
    const host = target.host ?? 'localhost';
    const bareHost = stripBrackets(host);
    const port = target.port ?? 6789;
    const description = socketPath ? `unix:${socketPath}` : `${host}:${port}`;
    const tls = buildClientTls(target.tls, socketPath ? undefined : host);
    const parser = new FrameParser();
    let state: 'pending' | 'open' | 'failed' = 'pending';
    let tcpOpened = false;
    let fallbackQueuedBytes = 0;
    let socket: Socket | undefined;
    let timer: SafeTimer | undefined;

    const cleanup = () => {
      timer?.clear();
      timer = undefined;
    };
    const fail = (error: Error, abandon = false) => {
      if (state !== 'pending') return;
      state = 'failed';
      cleanup();
      reject(error);
      if (abandon) socket?.destroy();
    };

    // Armed before connect so NaN delays throw upfront and timeouts > 2^31-1 ms stay exact.
    timer = safeTimeout(() => {
      fail(new Error(`Connection timeout to ${description}`), true);
    }, connectTimeout);

    try {
      const addr = socketPath ? { path: socketPath } : { host: bareHost, port };
      socket =
        tls === undefined
          ? connectTcp(addr)
          : connectTls({ ...addr, ...(tls === true ? {} : tls) });
    } catch (error) {
      fail(new Error(`Failed to connect to ${description}: ${String(error)}`));
      return;
    }

    const activeSocket = socket;
    const readWritableLength = (): number | undefined => {
      const len = activeSocket.writableLength;
      return typeof len === 'number' && Number.isFinite(len) && len >= 0 ? len : undefined;
    };
    const canCork =
      typeof activeSocket.cork === 'function' && typeof activeSocket.uncork === 'function';
    let corked = false;
    let corkScheduled = false;
    const uncorkNow = (fromMicrotask = false) => {
      if (fromMicrotask) corkScheduled = false;
      if (!corked) return;
      corked = false;
      if (activeSocket.destroyed || activeSocket.writableEnded) return;
      try {
        activeSocket.uncork();
      } catch (error) {
        // Ignore teardown races if the socket closed while uncorking; surface open-socket errors.
        if (activeSocket.destroyed || activeSocket.writableEnded) return;
        const reason = error instanceof Error ? error : new Error(String(error));
        try {
          events.onError(reason);
        } finally {
          activeSocket.destroy();
        }
      }
    };
    const flushCork = () => uncorkNow(true);
    const wrapper: SocketWrapper = {
      frameParser: parser,
      write(data) {
        if (activeSocket.destroyed) return;
        if (activeSocket.writableEnded) {
          corked = false;
          activeSocket.destroy(new Error('Socket write end already closed'));
          return;
        }
        const byteLength = typeof data === 'string' ? Buffer.byteLength(data) : data.byteLength;
        const queued = readWritableLength();
        const totalBytes = (queued ?? fallbackQueuedBytes) + byteLength;
        if (totalBytes > MAX_WRITE_QUEUE_BYTES) {
          corked = false;
          activeSocket.destroy(
            new Error(
              `Write queue overflow: ${totalBytes} bytes exceeds maximum ${MAX_WRITE_QUEUE_BYTES}`
            )
          );
          return;
        }
        if (canCork && queued !== undefined && !corked && totalBytes < CORK_FLUSH_BYTES) {
          try {
            activeSocket.cork();
            corked = true;
            if (!corkScheduled) {
              corkScheduled = true;
              queueMicrotask(flushCork);
            }
          } catch {
            // Corking is a pure batching optimization; fall back to direct write.
            corked = false;
          }
        }
        if (queued !== undefined) {
          activeSocket.write(data);
        } else {
          let accounted = false;
          const release = () => {
            if (accounted) return;
            accounted = true;
            fallbackQueuedBytes = Math.max(0, fallbackQueuedBytes - byteLength);
          };
          fallbackQueuedBytes += byteLength;
          if (activeSocket.write(data, release)) release();
        }
        if (corked) {
          const afterLen = readWritableLength();
          if (afterLen === undefined || afterLen >= CORK_FLUSH_BYTES) uncorkNow();
        }
      },
      end() {
        const hadCorked = corked;
        uncorkNow();
        fallbackQueuedBytes = 0;
        if (hadCorked && !activeSocket.destroyed && !activeSocket.writableEnded) {
          activeSocket.end(() => {
            if (!activeSocket.destroyed) activeSocket.destroy();
          });
          return;
        }
        activeSocket.destroy();
      },
    };

    const open = () => {
      if (state !== 'pending') {
        activeSocket.destroy();
        return;
      }
      // Best-effort tuning (Unix domain or non-TCP sockets may not support these).
      try {
        activeSocket.setNoDelay?.(true);
      } catch {}
      try {
        activeSocket.setKeepAlive?.(true, 15000);
      } catch {}
      state = 'open';
      cleanup();
      resolve({ socket: wrapper, cleanup });
    };

    // TLS sockets also emit TCP-level 'connect' before 'secureConnect' (matches Bun `open`).
    activeSocket.on('connect', () => {
      if (state === 'pending') tcpOpened = true;
      if (tls === undefined) open();
    });
    if (tls !== undefined) activeSocket.on('secureConnect', open);
    activeSocket.on('data', (data: Buffer) => {
      if (state === 'failed') return;
      try {
        parser.forEachFrame(data, (frame) => {
          if (state !== 'open' || activeSocket.destroyed) return false;
          events.onData(frame);
        });
      } catch (error) {
        const reason = toFrameError(error);
        if (state === 'pending') {
          fail(reason, true);
          return;
        }
        try {
          events.onError(reason);
        } finally {
          activeSocket.destroy();
        }
      }
    });
    activeSocket.on('error', (error: Error) => {
      if (state === 'failed') return;
      if (state === 'pending') {
        fail(new Error(`Failed to connect to ${description}: ${error.message}`), true);
      } else {
        events.onError(error);
      }
    });
    activeSocket.on('close', () => {
      corked = false;
      fallbackQueuedBytes = 0;
      fail(new Error('Connection closed'));
      cleanup();
      if (tcpOpened) events.onClose();
    });
  });
}
