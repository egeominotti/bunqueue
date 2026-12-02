/** Low-level framed MessagePack TCP+TLS socket handle for `bunqueue top`. */

import type { Socket } from 'bun';
import { buildClientTls } from '../../client/tcp/connection';
import type { ClientTlsOptions } from '../../client/tcp/types';
import { FrameParser, FrameSizeError } from '../../infrastructure/server/protocol';
import { decodeMessagePack, encodeMessagePack } from '../../shared/msgpack';
import { safeTimeout } from '../../shared/timers';

export interface TopSocketOptions {
  readonly host: string;
  readonly port: number;
  readonly tls?: boolean | ClientTlsOptions;
  readonly connectTimeoutMs: number;
  readonly onDrop: (handle: TopSocketHandle, reason: Error) => void;
}

export interface TopSocketHandle {
  readonly write: (data: Uint8Array) => void;
  readonly close: () => void;
  readonly frameParser: FrameParser;
  resolve: ((value: Record<string, unknown>) => void) | null;
  reject: ((error: Error) => void) | null;
  closed: boolean;
}

/** Open a framed TCP/TLS socket to a bunqueue broker. */
export function openTopSocket(options: TopSocketOptions): Promise<TopSocketHandle> {
  const { host, port, tls, connectTimeoutMs, onDrop } = options;
  const targetDesc = `${host}:${port}`;

  return new Promise((resolve, reject) => {
    let settled = false;
    const finish = (err: Error | null, handle?: TopSocketHandle) => {
      if (settled) return;
      settled = true;
      timer.clear();
      if (err) reject(err);
      else resolve(handle!);
    };

    const frameParser = new FrameParser();
    let handle: TopSocketHandle | null = null;

    const timer = safeTimeout(() => {
      finish(new Error(`Connection timeout to ${targetDesc}`));
    }, connectTimeoutMs);

    const failActive = (err: Error) => {
      if (!settled) {
        finish(err);
        return;
      }
      if (handle) onDrop(handle, err);
    };

    try {
      const tlsValue = buildClientTls(tls);
      void (Bun.connect as (opts: unknown) => Promise<unknown>)({
        hostname: host,
        port,
        ...(tlsValue !== undefined && { tls: tlsValue }),
        socket: {
          open(sock: Socket<unknown>) {
            if (settled) {
              try {
                sock.end();
              } catch {
                // Socket already closed.
              }
              return;
            }
            handle = {
              write: (data: Uint8Array) => sock.write(data),
              close: () => sock.end(),
              frameParser,
              resolve: null,
              reject: null,
              closed: false,
            };
            finish(null, handle);
          },
          data(_sock: Socket<unknown>, data: Buffer) {
            if (!handle) return;
            let frames: Uint8Array[];
            try {
              frames = handle.frameParser.addData(new Uint8Array(data));
            } catch (err) {
              const message =
                err instanceof FrameSizeError
                  ? `Frame too large: ${err.requestedSize} bytes exceeds ${err.maxSize} (try --tls if server uses TLS)`
                  : err instanceof Error
                    ? err.message
                    : 'Protocol frame error';
              failActive(new Error(message));
              return;
            }
            for (const frame of frames) {
              const cb = handle.resolve;
              if (!cb) continue;
              let decoded: unknown;
              try {
                decoded = decodeMessagePack<unknown>(frame);
              } catch {
                failActive(new Error('Invalid msgpack response from server'));
                return;
              }
              if (decoded === null || typeof decoded !== 'object' || Array.isArray(decoded)) {
                failActive(new Error('Invalid response object from server'));
                return;
              }
              handle.resolve = null;
              handle.reject = null;
              cb(decoded as Record<string, unknown>);
            }
          },
          close() {
            failActive(new Error(`Connection closed by ${targetDesc}`));
          },
          error(_sock: Socket<unknown>, error: Error) {
            failActive(new Error(`Connection error (${targetDesc}): ${error.message}`));
          },
          connectError(_sock: Socket<unknown>, error: Error) {
            failActive(new Error(`Failed to connect to ${targetDesc}: ${error.message}`));
          },
        },
      }).catch((err: unknown) => {
        const message = err instanceof Error ? err.message : String(err);
        failActive(new Error(`Failed to connect to ${targetDesc}: ${message}`));
      });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      failActive(new Error(`Failed to connect to ${targetDesc}: ${message}`));
    }
  });
}

/** Send one framed msgpack command over an open handle and await its reply. */
export function sendTopFrame(
  handle: TopSocketHandle,
  command: Record<string, unknown>,
  timeoutMs: number,
  onTimeout: (handle: TopSocketHandle, err: Error) => void
): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    if (handle.closed) {
      reject(new Error('Connection closed'));
      return;
    }
    const timer = safeTimeout(() => {
      const err = new Error('Command timeout');
      onTimeout(handle, err);
    }, timeoutMs);

    handle.resolve = (value) => {
      timer.clear();
      resolve(value);
    };
    handle.reject = (error) => {
      timer.clear();
      reject(error);
    };
    try {
      handle.write(FrameParser.frame(encodeMessagePack(command)));
    } catch (err) {
      timer.clear();
      const message = err instanceof Error ? err.message : String(err);
      const writeErr = new Error(`Write failed: ${message}`);
      onTimeout(handle, writeErr);
      if (handle.reject) {
        handle.resolve = null;
        handle.reject = null;
        reject(writeErr);
      }
    }
  });
}
