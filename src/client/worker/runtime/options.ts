import type { ConnectionOptions, WorkerOptions } from '../../types';
import { assertConcurrencyPool } from '../../concurrencyPool';
import {
  assertGroupPullOptions,
  assertPositiveSafeInteger,
  type GroupPullOptions,
} from '../../../domain/types/group';
import { normalizeKeepJobs, validateKeepJobs } from '../../../domain/types/jobs/retention';
import {
  assertPullFilterField,
  assertPullFilterTags,
  normalizePullFilter,
} from '../../../domain/types/pullFilter';
import { assertDuration, assertInteger, describeValue } from '../../../shared/durations';
import { rejectLegacyConnectionOptions } from '../../legacyConnectionOptions';
import { resolveToken } from '../../resolveToken';
import { coerceNumericString, isFiniteNumber } from '../../tcp/numeric';
import { TcpConnectionPool } from '../../tcpPool';
import { WORKER_CONSTANTS } from '../constants';
import type { ExtendedWorkerOptions } from '../types';
import { validateWorkerTtl } from '../workerTtl';
import { resolveWorkerV6Options } from './v6Options';

type WorkerDurations = Pick<
  ExtendedWorkerOptions,
  'heartbeatInterval' | 'pollTimeout' | 'drainDelay' | 'lockDuration'
>;

/**
 * Validate the duration options before anything is armed or sent, so a typo throws
 * here, naming the option, instead of becoming a hot loop or a broken lease. A numeric
 * string ("1000") is that number, as 2.9.10's comparisons and timers read it
 * (`tcp/numeric.ts`).
 *
 * - `heartbeatInterval` (default 10000): 0 disables both heartbeats, and so does a
 *   negative value or NaN, as 2.9.10's `heartbeatInterval > 0` guard read them; any
 *   other value is finite and >= 1, as in SandboxedWorker (a positive period below
 *   1 ms ticks about every millisecond and floods the broker). Values above the native
 *   timer limit are honoured by `safeInterval`.
 * - `pollTimeout` (default 0): >= 0; a negative value or NaN means 0 (no long-poll), as
 *   2.9.10's `pollTimeout > 0` guard read them; values above 30000, Infinity included,
 *   are clamped to 30000, the documented maximum of the PULL long-poll.
 * - `drainDelay` (default 50): finite, >= 1, checked only without a long-poll, the only
 *   mode that reads it (`pollTimeout > 0 ? 10 : drainDelay`). It re-arms the
 *   empty-queue pull loop, so 0 would re-poll continuously (the same ~870 pulls/s as
 *   NaN); 1 ms is the timer resolution.
 * - `lockDuration` (default 30000): finite, >= 1, checked only with `useLocks` (it is
 *   the lease TTL, unused without locks). The lease expires at `now + lockDuration`, so
 *   0 or less is already expired when granted and NaN or Infinity never expires. There
 *   is no timer, so any length up to the broker's `lockTtl` bound
 *   (`Number.MAX_SAFE_INTEGER`) is accepted.
 */
function resolveDurations(options: WorkerOptions, hasConcurrencyPool: boolean): WorkerDurations {
  const pollTimeout = disabledUnlessPositive(options.pollTimeout, 0, (value) =>
    assertDuration(value, 'Worker: pollTimeout', { allowInfinity: true })
  );
  const drainDelay = coerceNumericString(options.drainDelay ?? 50);
  const lockDuration = coerceNumericString(options.lockDuration ?? 30_000);
  const rawHeartbeat =
    options.heartbeatInterval !== undefined ? options.heartbeatInterval : options.lockRenewTime;
  const heartbeatLabel =
    options.heartbeatInterval !== undefined ? 'Worker: heartbeatInterval' : 'Worker: lockRenewTime';
  return {
    heartbeatInterval: disabledUnlessPositive(rawHeartbeat, 10_000, (value) =>
      assertDuration(value, heartbeatLabel, { min: 1 })
    ),
    pollTimeout: Math.min(pollTimeout, WORKER_CONSTANTS.MAX_POLL_TIMEOUT),
    drainDelay:
      pollTimeout > 0 && !hasConcurrencyPool
        ? unusedNumber(drainDelay, 50)
        : assertDuration(drainDelay, 'Worker: drainDelay', { min: 1 }),
    // Read only by a lock-based pull (`if (config.useLocks)`), so the same truthiness.
    lockDuration: !(options.useLocks ?? true)
      ? unusedNumber(lockDuration, 30_000)
      : assertDuration(lockDuration, 'Worker: lockDuration', {
          min: 1,
          max: Number.MAX_SAFE_INTEGER, // the broker's lockTtl bound (domain/job/options.ts)
        }),
  };
}

/**
 * A duration 2.9.10 used only when `> 0`: 0, a negative number and NaN mean 0
 * (disabled); anything else goes through `validate`. `undefined`/`null` mean `fallback`.
 */
function disabledUnlessPositive(
  raw: unknown,
  fallback: number,
  validate: (value: unknown) => number
): number {
  const value = coerceNumericString(raw ?? fallback);
  if (typeof value === 'number' && !(value > 0)) return 0;
  return validate(value);
}

/** An option the active mode never reads: kept when it is a number, else the default. */
function unusedNumber(value: unknown, fallback: number): number {
  return typeof value === 'number' ? value : fallback;
}

/**
 * Worker `concurrency`: a number > 0 or Infinity. 2.9.10 gated starts with
 * `active >= concurrency`, so a fraction ran the next whole number of jobs (2.5 ran 3)
 * and Infinity ran every pulled job; it is normalized to that. 0, a negative value and
 * NaN never started a job, so they throw. A numeric string is that number.
 */
export function resolveWorkerConcurrency(raw: unknown, name: string): number {
  const value = coerceNumericString(raw);
  if (value === Infinity) return value;
  if (isFiniteNumber(value) && value > 0) return Math.ceil(value);
  const message = `${name} must be a number > 0 or Infinity (got ${describeValue(value)})`;
  throw typeof value === 'number' ? new RangeError(message) : new TypeError(message);
}

/**
 * Worker `batchSize`: a number >= 1 or Infinity (clamped to 1000 by the caller). A
 * fraction rounds up, as 2.9.10's pull read it (`jobs.length < count`: 2.5 pulled 3);
 * 0, a negative value or NaN never pulled, so they throw.
 */
function resolveBatchSize(raw: unknown): number {
  const value = coerceNumericString(raw);
  if (isFiniteNumber(value) && value > 0) return Math.ceil(value);
  return assertInteger(value, 'Worker: batchSize', { min: 1, allowInfinity: true });
}

/**
 * Worker display `name`: optional non-empty string up to 256 chars after trimming,
 * with no NUL bytes.
 */
export function resolveWorkerName(raw: unknown, owner = 'Worker'): string | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== 'string') {
    throw new TypeError(`${owner}: name must be a non-empty string (max 256 chars)`);
  }
  const trimmed = raw.trim();
  if (trimmed.length === 0 || trimmed.length > 256 || trimmed.includes('\0')) {
    throw new RangeError(`${owner}: name must be a non-empty string (max 256 chars)`);
  }
  return trimmed;
}

/** Clone group pull options so caller-owned objects are isolated from worker updates. */
export function cloneGroupOptions<T extends GroupPullOptions>(group: T | undefined): T | undefined {
  if (!group) return undefined;
  return {
    ...group,
    ...(group.limit ? { limit: { ...group.limit } } : {}),
    ...(group.batch ? { batch: { ...group.batch } } : {}),
  };
}

/** Validate and produce an updated group options snapshot for `groupConcurrency`. */
export function updateGroupConcurrency<T extends GroupPullOptions>(
  current: T | undefined,
  value: number
): { next: T; previous: number } {
  if (current?.concurrency === undefined) {
    throw new Error('Cannot set groupConcurrency on a worker created without group.concurrency');
  }
  assertPositiveSafeInteger(value, 'groupConcurrency');
  return {
    previous: current.concurrency,
    next: {
      ...current,
      ...(current.limit ? { limit: { ...current.limit } } : {}),
      ...(current.batch ? { batch: { ...current.batch } } : {}),
      concurrency: value,
    },
  };
}

export function resolveWorkerOptions(
  options: WorkerOptions,
  embedded: boolean
): ExtendedWorkerOptions {
  rejectLegacyConnectionOptions('Worker', options, embedded);
  const name = resolveWorkerName(options.name, 'Worker');
  const concurrencyPool = assertConcurrencyPool(options.concurrencyPool, 'Worker');
  const ttl = validateWorkerTtl(options.ttl, 'Worker');
  assertGroupPullOptions(options.group);
  const minWaitMs = assertPullFilterField(options.minWaitMs, 'minWaitMs', 'Worker: ');
  const minWaiting = assertPullFilterField(options.minWaiting, 'minWaiting', 'Worker: ');
  const tags = assertPullFilterTags(options.tags, 'Worker: ');
  const pullFilter = normalizePullFilter({ minWaitMs, minWaiting, tags });
  const removeOnCompleteErr = validateKeepJobs(
    options.removeOnComplete,
    'removeOnComplete',
    'Worker: '
  );
  if (removeOnCompleteErr) throw new Error(removeOnCompleteErr);
  const removeOnFailErr = validateKeepJobs(options.removeOnFail, 'removeOnFail', 'Worker: ');
  if (removeOnFailErr) throw new Error(removeOnFailErr);
  const removeOnComplete =
    options.removeOnComplete !== undefined
      ? normalizeKeepJobs(options.removeOnComplete)
      : undefined;
  const removeOnFail =
    options.removeOnFail !== undefined ? normalizeKeepJobs(options.removeOnFail) : undefined;
  let settings: WorkerOptions['settings'];
  if (options.settings !== undefined) {
    if (
      typeof options.settings !== 'object' ||
      options.settings === null ||
      Array.isArray(options.settings)
    ) {
      throw new TypeError('Worker: settings must be an object');
    }
    if (
      options.settings.backoffStrategy !== undefined &&
      typeof options.settings.backoffStrategy !== 'function'
    ) {
      throw new TypeError('Worker: settings.backoffStrategy must be a function');
    }
    settings = { backoffStrategy: options.settings.backoffStrategy };
  }
  const durations = resolveDurations(options, concurrencyPool !== undefined);
  const v6 = resolveWorkerV6Options(options);
  // It gates starts and sizes the TCP pool (min(concurrency, 8)).
  const concurrency = resolveWorkerConcurrency(options.concurrency ?? 1, 'Worker: concurrency');
  const batch = options.batch;
  // Unused under a native `batch`, whose size is the pull size. Values above the
  // documented maximum of 1000, Infinity included, are clamped below.
  const batchSize = batch ? batch.size : resolveBatchSize(options.batchSize ?? 10);
  if (batch) {
    if (!Number.isSafeInteger(batch.size) || batch.size <= 0 || batch.size > 1000) {
      throw new Error('batch.size must be a positive safe integer no greater than 1000');
    }
    const minSize = batch.minSize ?? 1;
    if (!Number.isSafeInteger(minSize) || minSize <= 0 || minSize > batch.size) {
      throw new Error('batch.minSize must be between 1 and batch.size');
    }
    if (options.limiter && !options.limiter.groupKey && minSize > options.limiter.max) {
      throw new Error('batch.minSize cannot exceed limiter.max');
    }
    if (
      batch.timeout !== undefined &&
      (!Number.isSafeInteger(batch.timeout) || batch.timeout < 0)
    ) {
      throw new Error('batch.timeout must be a non-negative safe integer');
    }
  }
  return {
    name,
    concurrency,
    autorun: options.autorun ?? true,
    heartbeatInterval: durations.heartbeatInterval,
    batchSize: Math.min(batchSize, 1000),
    pollTimeout: durations.pollTimeout,
    embedded,
    useLocks: options.useLocks ?? true,
    skipLockRenewal: options.skipLockRenewal ?? false,
    skipStalledCheck: options.skipStalledCheck ?? false,
    drainDelay: durations.drainDelay,
    lockDuration: durations.lockDuration,
    maxStalledCount: options.maxStalledCount ?? 1,
    removeOnComplete,
    removeOnFail,
    connection: options.connection,
    group: cloneGroupOptions(options.group),
    batch: batch
      ? {
          size: batch.size,
          minSize: batch.minSize ?? 1,
          timeout: batch.timeout ?? 0,
          groupAffinity: batch.groupAffinity ?? false,
        }
      : undefined,
    pullFilter,
    settings,
    concurrencyPool,
    ttl,
    telemetry: options.telemetry,
    ...v6,
  };
}

export function createTcpPool(options: WorkerOptions, concurrency: number): TcpConnectionPool {
  const connection: ConnectionOptions = options.connection ?? {};
  const poolSize = connection.poolSize ?? Math.min(concurrency, 8);
  const token = resolveToken(connection.token);
  return new TcpConnectionPool({
    host: connection.host ?? 'localhost',
    port: connection.port ?? 6789,
    socketPath: connection.socketPath,
    token,
    tls: connection.tls,
    poolSize,
    connectTimeout: connection.connectTimeout,
    autoReconnect: connection.autoReconnect,
    maxReconnectAttempts: connection.maxReconnectAttempts,
    reconnectDelay: connection.reconnectDelay,
    maxReconnectDelay: connection.maxReconnectDelay,
    pingInterval: connection.pingInterval,
    maxPingFailures: connection.maxPingFailures,
    commandTimeout: connection.commandTimeout,
    maxCommandTimeouts: connection.maxCommandTimeouts,
    pipelining: connection.pipelining,
    maxInFlight: connection.maxInFlight,
  });
}
