/** Option normalization and error-mapping helpers for {@link BrokerAdmin}. */

import type {
  AddCronJobOptions,
  BrokerAdminConnectionConfig,
  BrokerAdminOptions,
  WorkersListResult,
} from './admin-types.js';
import type { ConnectionLike, ConnectionOptions } from './connection-types.js';
import { CommandError } from './errors.js';
import { compactDeep } from './frame.js';
import { resolveKeepJobsOption } from './keep-jobs.js';
import { normalizeBackoffOption } from './types.js';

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

export function emptyWorkers(): WorkersListResult {
  return {
    workers: [],
    stats: {
      total: 0,
      active: 0,
      totalProcessed: 0,
      totalFailed: 0,
      activeJobs: 0,
      concurrencySlots: 0,
    },
  };
}

export function formatLogEntry(entry: unknown): string {
  if (typeof entry === 'string') return entry;
  if (typeof entry === 'object' && entry !== null && 'message' in entry) {
    const item = entry as { level?: unknown; message: unknown };
    return `[${String(item.level ?? 'info')}] ${String(item.message)}`;
  }
  return String(entry);
}

export function normalizeCronJobOptions(
  raw: AddCronJobOptions | undefined
): Record<string, unknown> | undefined {
  if (!raw) return undefined;
  const compacted = compactDeep(raw as Record<string, unknown>);
  if (raw.backoff !== undefined) {
    compacted.backoff = normalizeBackoffOption(raw.backoff, 'jobOptions.');
  }
  if (raw.removeOnComplete !== undefined) {
    compacted.removeOnComplete = resolveKeepJobsOption(
      raw.removeOnComplete,
      'removeOnComplete',
      'jobOptions.'
    );
  }
  if (raw.removeOnFail !== undefined) {
    compacted.removeOnFail = resolveKeepJobsOption(raw.removeOnFail, 'removeOnFail', 'jobOptions.');
  }
  return Object.keys(compacted).length > 0 ? compacted : undefined;
}
