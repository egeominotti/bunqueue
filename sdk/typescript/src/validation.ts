/**
 * Boundary validation for the legacy Connection, ConnectionPool, Queue and Worker
 * options, with the main client's bounds and messages (src/client/tcp/options.ts,
 * src/client/worker/runtime/options.ts), except the four options sdk/CLAUDE.md rule 4
 * pins, which clamp instead (`sdk-clamps.ts`).
 */

import type { ConnectionOptions, TlsConfig, TlsOption } from './connection-types.js';
import { MAX_FRAME_SIZE } from './frame.js';
import { legacyDelay, numericString } from './legacy-coercion.js';
import { clampBatchSize, clampPollTimeout, heartbeatSeconds } from './sdk-clamps.js';
import { assertDuration, assertInteger, describeValue } from './timing.js';
import type { WorkerGroupOptions, WorkerOptions } from './worker-types.js';

/** Connections per pool: the TCP connections one address can hold to one broker. */
export const MAX_POOL_SIZE = 65_535;
/** Maximum batch items accepted by broker batch commands (ACKB, JobHeartbeatB). */
export const MAX_BATCH_COMMAND_ITEMS = 10_000;
const DEFAULT_MAX_WRITE_QUEUE_BYTES = MAX_FRAME_SIZE + 4;

type ConnectionTimingOptions = Pick<
  ConnectionOptions,
  'connectTimeoutMs' | 'commandTimeoutMs' | 'maxInFlight'
>;

export interface ConnectionTimings {
  connectTimeoutMs: number;
  commandTimeoutMs: number;
  /** 0 or Infinity: unbounded. */
  maxInFlight: number;
}

export interface ResolvedConnectionOptions extends ConnectionTimings {
  host: string;
  port: number;
  socketPath: string | undefined;
  token: string | undefined;
  tls: TlsOption;
  maxWriteQueueBytes: number;
}

export interface ResolvedWorkerOptions {
  concurrency: number;
  batchSize: number;
  pollTimeoutMs: number;
  lockTtlMs: number;
  /** Seconds; 0 means heartbeats are disabled. */
  heartbeatIntervalS: number;
  /** Present only when ACK batching is enabled. */
  ackBatch: { maxSize: number; maxDelayMs: number } | null;
  group: WorkerGroupOptions | undefined;
}

/** `undefined` and `null` both mean "use the default". */
export function isSet<T>(value: T | null | undefined): value is T {
  return value !== undefined && value !== null;
}

export function resolveConnectionTimings(
  owner: string,
  options: ConnectionTimingOptions | null | undefined
): ConnectionTimings {
  const connectTimeoutMs = numericString(options?.connectTimeoutMs ?? 5000);
  const commandTimeoutMs = numericString(options?.commandTimeoutMs ?? 10_000);
  return {
    connectTimeoutMs: assertDuration(connectTimeoutMs, `${owner}: connectTimeoutMs`, { min: 1 }),
    commandTimeoutMs: assertDuration(commandTimeoutMs, `${owner}: commandTimeoutMs`, {
      min: 1,
      allowInfinity: true,
    }),
    maxInFlight: resolveMaxInFlight(`${owner}: maxInFlight`, options?.maxInFlight ?? 0),
  };
}

function resolveMaxInFlight(name: string, value: unknown): number {
  const limit = numericString(value);
  if (typeof limit !== 'number' || limit !== limit) {
    const ErrorType = typeof limit === 'number' ? RangeError : TypeError;
    throw new ErrorType(
      `${name} must be a number of commands, 0 or below for unbounded (got ${describeValue(value)})`
    );
  }
  return limit > 0 ? limit : 0;
}

function validateTlsOption(owner: string, tls: unknown): TlsOption {
  if (tls === undefined || typeof tls === 'boolean') return tls;
  if (typeof tls !== 'object' || tls === null || Array.isArray(tls)) {
    throw new TypeError(`${owner}: tls must be a boolean or an options object`);
  }
  const cfg = tls as Record<string, unknown>;
  for (const key of ['ca', 'cert', 'key'] as const) {
    const val = cfg[key];
    if (val !== undefined && typeof val !== 'string' && !Buffer.isBuffer(val)) {
      throw new TypeError(`${owner}: tls.${key} must be a string or Buffer`);
    }
  }
  for (const key of ['caFile', 'certFile', 'keyFile', 'passphrase', 'servername'] as const) {
    const val = cfg[key];
    if (val !== undefined && typeof val !== 'string') {
      throw new TypeError(`${owner}: tls.${key} must be a string`);
    }
  }
  if (cfg.rejectUnauthorized !== undefined && typeof cfg.rejectUnauthorized !== 'boolean') {
    throw new TypeError(`${owner}: tls.rejectUnauthorized must be a boolean`);
  }
  if (
    cfg.minVersion !== undefined &&
    cfg.minVersion !== 'TLSv1.2' &&
    cfg.minVersion !== 'TLSv1.3'
  ) {
    throw new TypeError(`${owner}: tls.minVersion must be 'TLSv1.2' or 'TLSv1.3'`);
  }
  return tls as TlsConfig;
}

/** Validate and normalize all Connection / ConnectionPool options. */
export function resolveConnectionOptions(
  owner: string,
  options: ConnectionOptions | null | undefined
): ResolvedConnectionOptions {
  const timings = resolveConnectionTimings(owner, options);
  const rawSocketPath = options?.socketPath;
  let socketPath: string | undefined;
  if (rawSocketPath !== undefined) {
    if (typeof rawSocketPath !== 'string' || rawSocketPath.trim().length === 0) {
      throw new TypeError(`${owner}: socketPath must be a non-empty string`);
    }
    socketPath = rawSocketPath;
  }

  let host = 'localhost';
  let port = 6789;
  if (!socketPath) {
    const rawHost = options?.host ?? 'localhost';
    if (typeof rawHost !== 'string' || rawHost.trim().length === 0) {
      throw new TypeError(`${owner}: host must be a non-empty string`);
    }
    host = rawHost;
    port = assertInteger(numericString(options?.port ?? 6789), `${owner}: port`, {
      min: 1,
      max: 65_535,
    });
  } else {
    if (typeof options?.host === 'string' && options.host.trim().length > 0) host = options.host;
    if (options?.port !== undefined) {
      port = assertInteger(numericString(options.port), `${owner}: port`, {
        min: 1,
        max: 65_535,
      });
    }
  }

  const token = options?.token;
  if (token !== undefined && typeof token !== 'string') {
    throw new TypeError(`${owner}: token must be a string`);
  }
  const tls = validateTlsOption(owner, options?.tls);
  const maxWriteQueueBytes = assertDuration(
    numericString(options?.maxWriteQueueBytes ?? DEFAULT_MAX_WRITE_QUEUE_BYTES),
    `${owner}: maxWriteQueueBytes`,
    { min: 1 }
  );

  return { ...timings, host, port, socketPath, token, tls, maxWriteQueueBytes };
}

/** A per-call timeout of `Connection.call()`: >= 1 ms or Infinity; omitted = default. */
export function commandDeadline(timeoutMs: number | null | undefined, fallback: number): number {
  if (!isSet(timeoutMs)) return fallback;
  return assertDuration(numericString(timeoutMs), 'Connection: call() timeoutMs', {
    min: 1,
    allowInfinity: true,
  });
}

export function resolvePoolSize(name: string, value: unknown): number {
  if (value === null) return 1;
  const size = numericString(value);
  const whole = typeof size === 'number' ? Math.floor(size) : Number.NaN;
  if (whole <= MAX_POOL_SIZE) return Math.max(1, whole);
  const ErrorType = typeof size === 'number' ? RangeError : TypeError;
  throw new ErrorType(
    `${name} must be a number of connections up to ${MAX_POOL_SIZE} (got ${describeValue(value)})`
  );
}

export function resolveWorkerOptions(opts: WorkerOptions): ResolvedWorkerOptions {
  const ack = opts.ackBatch;
  return {
    concurrency: resolveConcurrency(opts.concurrency ?? 4),
    batchSize: clampBatchSize(opts.batchSize ?? 10),
    pollTimeoutMs: clampPollTimeout(opts.pollTimeoutMs ?? 5000),
    lockTtlMs: assertDuration(numericString(opts.lockTtlMs ?? 30_000), 'Worker: lockTtlMs', {
      min: 1,
    }),
    heartbeatIntervalS: heartbeatSeconds(opts.heartbeatIntervalS ?? 10),
    ackBatch: ack?.enabled
      ? {
          maxSize: resolveAckBatchMaxSize(ack.maxSize ?? 50),
          maxDelayMs: legacyDelay(ack.maxDelayMs ?? 5, 'Worker: ackBatch.maxDelayMs'),
        }
      : null,
    group: resolveWorkerGroup(opts.group),
  };
}

function resolveWorkerGroup(value: unknown): WorkerGroupOptions | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError('Worker: group must be an options object');
  }
  const raw = value as Record<string, unknown>;
  const out: WorkerGroupOptions = {};
  if (raw.concurrency !== undefined) {
    out.concurrency = assertInteger(raw.concurrency, 'Worker: group.concurrency', { min: 1 });
  }
  if (raw.limit !== undefined) {
    if (typeof raw.limit !== 'object' || raw.limit === null || Array.isArray(raw.limit)) {
      throw new TypeError('Worker: group.limit must be an object');
    }
    const lim = raw.limit as Record<string, unknown>;
    out.limit = {
      max: assertInteger(lim.max, 'Worker: group.limit.max', { min: 1 }),
      duration: assertInteger(lim.duration, 'Worker: group.limit.duration', { min: 1 }),
    };
  }
  return out.concurrency !== undefined || out.limit !== undefined ? out : undefined;
}

function resolveAckBatchMaxSize(value: unknown): number {
  const size = numericString(value);
  if (typeof size !== 'number' || size !== size) {
    const ErrorType = typeof size === 'number' ? RangeError : TypeError;
    throw new ErrorType(
      `Worker: ackBatch.maxSize must be a number, 0 or below to flush immediately (got ${describeValue(value)})`
    );
  }
  return Math.min(size, MAX_BATCH_COMMAND_ITEMS);
}

function resolveConcurrency(value: unknown): number {
  const concurrency = numericString(value);
  if (typeof concurrency === 'number' && concurrency < 1) {
    throw new RangeError(`Worker: concurrency must be >= 1 (got ${describeValue(value)})`);
  }
  return assertInteger(concurrency, 'Worker: concurrency', { min: 1 });
}
