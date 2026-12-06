/** Socket factory: opens a plain, Unix-domain, or TLS socket with timeout & abort. */

import { readFileSync } from 'node:fs';
import { isIP, connect as netConnect, type Socket } from 'node:net';
import { type ConnectionOptions as TlsConnectOptions, connect as tlsConnect } from 'node:tls';
import type { TlsOption } from './connection-types.js';
import { ConnectionClosedError } from './errors.js';
import { safeTimeout } from './timing.js';

export interface OpenSocketExtra {
  socketPath?: string;
  signal?: AbortSignal;
  /** Invoked synchronously on socket ready before temporary error/close listeners detach. */
  onOpen?: (socket: Socket) => void;
}

export function destroySocket(socket: Socket | undefined): void {
  if (!socket) return;
  socket.removeAllListeners();
  socket.on('error', () => {});
  socket.destroy();
}

export function configureSocket(socket: Socket): void {
  try {
    socket.setNoDelay?.(true);
  } catch {
    /* Unix domain or closing socket */
  }
  try {
    socket.setKeepAlive?.(true, 15_000);
  } catch {
    /* Unix domain or closing socket */
  }
}

export function stripHostBrackets(host: string): string {
  return host.startsWith('[') && host.endsWith(']') ? host.slice(1, -1) : host;
}

export function buildTlsOptions(host: string, port: number, tls: TlsOption, socketPath?: string) {
  const bareHost = stripHostBrackets(host);
  const tlsOpts: TlsConnectOptions = socketPath
    ? { path: socketPath, minVersion: 'TLSv1.2' }
    : { host: bareHost, port, minVersion: 'TLSv1.2' };
  const explicitServername = typeof tls === 'object' ? tls.servername : undefined;
  const servername =
    explicitServername ?? (!socketPath && isIP(bareHost) === 0 ? bareHost : undefined);
  if (servername !== undefined) tlsOpts.servername = servername;

  if (typeof tls === 'object') {
    if (tls.ca !== undefined) tlsOpts.ca = tls.ca;
    else if (tls.caFile) tlsOpts.ca = readFileSync(tls.caFile);
    if (tls.cert !== undefined) tlsOpts.cert = tls.cert;
    else if (tls.certFile) tlsOpts.cert = readFileSync(tls.certFile);
    if (tls.key !== undefined) tlsOpts.key = tls.key;
    else if (tls.keyFile) tlsOpts.key = readFileSync(tls.keyFile);
    if (tls.passphrase !== undefined) tlsOpts.passphrase = tls.passphrase;
    if (tls.rejectUnauthorized !== undefined) tlsOpts.rejectUnauthorized = tls.rejectUnauthorized;
    if (tls.minVersion !== undefined) tlsOpts.minVersion = tls.minVersion;
  }
  return tlsOpts;
}

export function openSocket(
  host: string,
  port: number,
  tls: TlsOption,
  connectTimeoutMs: number,
  extra?: OpenSocketExtra
): Promise<Socket> {
  const socketPath = extra?.socketPath;
  const signal = extra?.signal;
  if (signal?.aborted) {
    return Promise.reject(new ConnectionClosedError('connection closed by client'));
  }

  const target = socketPath ?? `${host}:${port}`;
  return new Promise((resolve, reject) => {
    let settled = false;
    let socket: Socket | undefined;

    const cleanup = () => {
      timer.clear();
      signal?.removeEventListener('abort', onAbort);
      socket?.off('error', onError);
      socket?.off('close', onClose);
    };

    const fail = (error: ConnectionClosedError, destroy: boolean) => {
      if (settled) return;
      settled = true;
      cleanup();
      if (destroy) destroySocket(socket);
      reject(error);
    };

    const timer = safeTimeout(() => {
      fail(new ConnectionClosedError(`connect timeout to ${target}`), true);
    }, connectTimeoutMs);

    const onAbort = () => {
      fail(new ConnectionClosedError('connection closed by client'), true);
    };

    const onError = (err: Error) => {
      fail(new ConnectionClosedError(`connect failed: ${err.message}`, { cause: err }), true);
    };

    const onClose = () => {
      fail(new ConnectionClosedError(`connect closed before ready to ${target}`), false);
    };

    const onReady = () => {
      if (settled) {
        destroySocket(socket);
        return;
      }
      settled = true;
      // Hand off synchronously BEFORE removing error/close listeners (zero-gap handoff).
      try {
        extra?.onOpen?.(socket!);
      } catch (err) {
        cleanup();
        destroySocket(socket);
        const msg = err instanceof Error ? err.message : String(err);
        reject(new ConnectionClosedError(`connect failed: ${msg}`, { cause: err }));
        return;
      }
      cleanup();
      resolve(socket!);
    };

    signal?.addEventListener('abort', onAbort, { once: true });

    try {
      if (tls) {
        socket = tlsConnect(buildTlsOptions(host, port, tls, socketPath), onReady);
      } else if (socketPath) {
        socket = netConnect({ path: socketPath }, onReady);
      } else {
        socket = netConnect({ host: stripHostBrackets(host), port }, onReady);
      }
      socket.on('error', onError);
      socket.on('close', onClose);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      fail(new ConnectionClosedError(`connect failed: ${msg}`, { cause: err }), true);
    }
  });
}
