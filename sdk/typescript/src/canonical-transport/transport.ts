/** Node socket boundary; command, health, retry and event behavior stays canonical. */
import { readFileSync } from 'node:fs';
import { createConnection as connectTcp, isIP, type Socket } from 'node:net';
import { connect as connectTls } from 'node:tls';
import {
  FrameParser,
  FrameSizeError,
} from '../../../../src/infrastructure/server/protocol/frameParser.js';
import type { ClientTlsOptions } from '../../../../src/client/tcp/types/tls.js';
import type { SocketWrapper } from '../../../../src/client/tcp/types/socket.js';
import { safeTimeout, type SafeTimer } from '../../../../src/shared/timers.js';
import type {
  ConnectionEvents,
  ConnectionResult,
  ConnectionTarget,
} from '../../../../src/client/tcp/transport.js';

export type {
  ConnectionEvents,
  ConnectionResult,
  ConnectionTarget,
} from '../../../../src/client/tcp/transport.js';

const MAX_WRITE_QUEUE_BYTES = 64 * 1024 * 1024;

type AttemptState = 'pending' | 'open' | 'failed';

export function buildClientTls(
  tls: boolean | ClientTlsOptions | undefined,
  host?: string
): true | Record<string, unknown> | undefined {
  if (!tls) return undefined;
  const defaultServername = host && isIP(host) === 0 ? host : undefined;
  if (tls === true) return defaultServername ? { servername: defaultServername } : true;
  const servername = tls.servername ?? defaultServername;
  const ca =
    tls.ca !== undefined ? tls.ca : tls.caFile !== undefined ? readFileSync(tls.caFile) : undefined;
  const cert =
    tls.cert !== undefined
      ? tls.cert
      : tls.certFile !== undefined
        ? readFileSync(tls.certFile)
        : undefined;
  const key =
    tls.key !== undefined
      ? tls.key
      : tls.keyFile !== undefined
        ? readFileSync(tls.keyFile)
        : undefined;
  return {
    ...(tls.rejectUnauthorized !== undefined && { rejectUnauthorized: tls.rejectUnauthorized }),
    ...(ca !== undefined && { ca }),
    ...(cert !== undefined && { cert }),
    ...(key !== undefined && { key }),
    ...(tls.passphrase !== undefined && { passphrase: tls.passphrase }),
    ...(servername !== undefined && { servername }),
  };
}

export function tlsRequiresVerification(tls: boolean | ClientTlsOptions | undefined): boolean {
  return !!tls && (tls === true || tls.rejectUnauthorized !== false);
}

export function createConnection(
  target: ConnectionTarget,
  connectTimeout: number,
  events: ConnectionEvents
): Promise<ConnectionResult> {
  return new Promise((resolve, reject) => {
    const socketPath = target.socketPath || undefined;
    const host = target.host ?? 'localhost';
    const port = target.port ?? 6789;
    const description = socketPath ? `unix:${socketPath}` : `${host}:${port}`;
    const tls = buildClientTls(target.tls, socketPath ? undefined : host);
    const parser = new FrameParser();
    let state: AttemptState = 'pending';
    // TCP reached the peer during this attempt (Bun's `open`); TLS may still fail.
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

    // Armed before the socket, so a delay safeTimeout refuses (NaN) throws before
    // anything opens; it honours a connectTimeout above 2^31 - 1 ms, which a raw
    // setTimeout ran after about 1 ms (every attempt failed with a timeout). It cannot
    // fire before `socket` is assigned below: a throwing connect clears it in `fail`.
    timer = safeTimeout(() => {
      fail(new Error(`Connection timeout to ${description}`), true);
    }, connectTimeout);

    try {
      socket =
        tls === undefined
          ? socketPath
            ? connectTcp({ path: socketPath })
            : connectTcp({ host, port })
          : socketPath
            ? connectTls({ path: socketPath, ...(tls === true ? {} : tls) })
            : connectTls({ host, port, ...(tls === true ? {} : tls) });
    } catch (error) {
      fail(new Error(`Failed to connect to ${description}: ${String(error)}`));
      return;
    }

    const activeSocket = socket;
    const wrapper: SocketWrapper = {
      frameParser: parser,
      write(data) {
        if (activeSocket.destroyed || activeSocket.writableEnded) return;
        const byteLength = typeof data === 'string' ? Buffer.byteLength(data) : data.byteLength;
        const hasWritableLength = typeof activeSocket.writableLength === 'number';
        const queuedBytes = hasWritableLength ? activeSocket.writableLength : fallbackQueuedBytes;
        if (queuedBytes + byteLength > MAX_WRITE_QUEUE_BYTES) {
          activeSocket.destroy(
            new Error(
              `Write queue overflow: ${queuedBytes + byteLength} bytes exceeds maximum ${MAX_WRITE_QUEUE_BYTES}`
            )
          );
          return;
        }
        if (!hasWritableLength) {
          let accounted = false;
          const release = () => {
            if (accounted) return;
            accounted = true;
            fallbackQueuedBytes = Math.max(0, fallbackQueuedBytes - byteLength);
          };
          fallbackQueuedBytes += byteLength;
          const ok = activeSocket.write(data, release);
          if (ok) release();
        } else {
          // Node buffers partial writes internally and resumes them on drain.
          activeSocket.write(data);
        }
      },
      end() {
        fallbackQueuedBytes = 0;
        // Shutdown cancels pending requests in the canonical client first.
        // Destroy also handles a peer that never acknowledges a TCP half-close.
        activeSocket.destroy();
      },
    };

    const open = () => {
      if (state !== 'pending') {
        // A late socket from an abandoned attempt never reaches the client.
        activeSocket.destroy();
        return;
      }
      try {
        activeSocket.setNoDelay?.(true);
      } catch {
        // Best-effort: Unix domain sockets or non-TCP sockets may not support TCP_NODELAY.
      }
      try {
        activeSocket.setKeepAlive?.(true, 15000);
      } catch {
        // Best-effort: Unix domain sockets or non-TCP sockets may not support SO_KEEPALIVE.
      }
      state = 'open';
      cleanup();
      resolve({ socket: wrapper, cleanup });
    };

    activeSocket.on('drain', () => {
      fallbackQueuedBytes = 0;
    });
    // TLS sockets also emit the TCP-level `connect` before `secureConnect`.
    activeSocket.on('connect', () => {
      if (state === 'pending') tcpOpened = true;
      if (tls === undefined) open();
    });
    if (tls !== undefined) activeSocket.on('secureConnect', open);
    activeSocket.on('data', (data: Buffer) => {
      if (state === 'failed') return;
      let frames: Uint8Array[];
      try {
        frames = parser.addData(data);
      } catch (error) {
        const reason =
          error instanceof FrameSizeError
            ? new Error(
                `Frame too large: ${error.requestedSize} bytes exceeds maximum ${error.maxSize}`
              )
            : error instanceof Error
              ? error
              : new Error(String(error));
        if (state === 'pending') {
          fail(reason);
          return;
        }
        try {
          events.onError(reason);
        } finally {
          activeSocket.destroy();
        }
        return;
      }
      for (const frame of frames) events.onData(frame);
    });
    activeSocket.on('error', (error: Error) => {
      if (state === 'failed') return;
      if (state === 'pending') {
        fail(new Error(`Failed to connect to ${description}: ${error.message}`));
      } else {
        events.onError(error);
      }
    });
    activeSocket.on('close', () => {
      fallbackQueuedBytes = 0;
      fail(new Error('Connection closed'));
      cleanup();
      // Like Bun, only a socket whose TCP connection opened reports a close. A
      // refused attempt, or one abandoned before TCP opened, only fails the
      // connect: the canonical client keeps queued commands and retries instead
      // of running its lost-connection path.
      if (tcpOpened) events.onClose();
    });
  });
}
