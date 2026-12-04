/** Option normalization and error-mapping helpers for {@link BrokerAdmin}. */

import type { BrokerAdminConnectionConfig, BrokerAdminOptions } from './admin-types.js';
import type { ConnectionLike, ConnectionOptions } from './connection-types.js';
import { CommandError } from './errors.js';

export const isConnectionLike = (v: unknown): v is ConnectionLike =>
  typeof v === 'object' &&
  v !== null &&
  typeof (v as ConnectionLike).call === 'function' &&
  typeof (v as ConnectionLike).close === 'function';

export function resolveEnvToken(explicit: string | undefined): string | undefined {
  if (explicit !== undefined) return explicit || undefined;
  if (typeof process === 'undefined' || !process.env) return undefined;
  return process.env.BQ_TOKEN || process.env.BUNQUEUE_TOKEN || undefined;
}

export function normalizeAdminOptions(opts: BrokerAdminOptions): ConnectionOptions {
  if ((opts as { embedded?: unknown }).embedded === true) {
    throw new Error('BrokerAdmin is TCP-only; embedded mode is not supported');
  }
  if ('connection' in opts && opts.connection !== undefined) {
    const c: BrokerAdminConnectionConfig = opts.connection;
    return {
      host: c.host,
      port: c.port,
      socketPath: c.socketPath,
      token: resolveEnvToken(c.token),
      tls: c.tls,
      connectTimeoutMs: c.connectTimeoutMs ?? c.connectTimeout,
      commandTimeoutMs: c.commandTimeoutMs ?? c.commandTimeout,
      maxInFlight: c.maxInFlight,
      maxWriteQueueBytes: c.maxWriteQueueBytes,
      logger: opts.logger,
      onTelemetry: opts.onTelemetry,
    };
  }
  const flat = opts as ConnectionOptions;
  return { ...flat, token: resolveEnvToken(flat.token) };
}

export const mapNotFound = async <T>(p: Promise<T>, fallback: T): Promise<T> => {
  try {
    return await p;
  } catch (err) {
    if (err instanceof CommandError && /not found/i.test(err.message)) return fallback;
    throw err;
  }
};
