/**
 * Boundary validation for the SandboxedWorker numeric options.
 *
 * A NaN, infinite or sub-millisecond period used to reach a timer or Bun.sleep, which
 * turned it into a ~1 ms interval or a hot pull loop, and an infinite `concurrency`
 * made start() spawn threads endlessly. The constructor resolves these options here,
 * before it acquires a TCP pool or the shared embedded manager, and throws a TypeError
 * or RangeError naming the option. Long durations stay valid: the timer helpers
 * honour them. Values 2.9.10 read with a well-defined result keep it: a numeric string
 * is that number (`tcp/numeric.ts`), an "after this many ms" option that is not above 0
 * (NaN included) is disabled, and a finite `concurrency` is rounded up, at least 1.
 */

import { fileURLToPath } from 'node:url';
import { assertDuration, describeValue } from '../../../shared/durations';
import { validateKeepJobs } from '../../../domain/types/jobs/retention';
import { ceilAtLeast, coerceNumericString, isFiniteNumber } from '../../tcp/numeric';
import type { JobTtlMap } from '../../types';
import { validateWorkerTtl } from '../../worker/workerTtl';
import type { SandboxedIsolationMode, SandboxedWorkerOptions } from '../types';

/** Resolved durations in ms; 0 means disabled where the option allows it. */
export interface SandboxedDurations {
  timeout: number;
  pollInterval: number;
  heartbeatInterval: number;
  lockDuration: number | undefined;
  idleTimeout: number;
  idleRecycleMs: number;
  autoStartPollMs: number;
}

const OWNER = 'SandboxedWorker';

/**
 * "After this many ms": a finite number > 0, or disabled (stored as 0). 0 disables
 * (documented); Infinity means "never" and disables as well; a negative value or NaN
 * disables too, as 2.9.10 read every one of these options only when `> 0`.
 */
function delayOrNever(raw: unknown, name: string, fallback: number): number {
  const value = coerceNumericString(raw ?? fallback);
  if (typeof value === 'number' && !(value > 0 && value < Infinity)) return 0;
  return assertDuration(value, `${OWNER}: ${name}`);
}

/**
 * A period re-armed while the worker runs: finite and at least 1 ms. Below timer
 * resolution Bun.sleep resolves at once and a native interval ticks every ~1 ms.
 */
function period(raw: unknown, name: string, fallback: number): number {
  return assertDuration(coerceNumericString(raw ?? fallback), `${OWNER}: ${name}`, { min: 1 });
}

/** A non-positive heartbeatInterval/lockRenewTime disables heartbeats; stored as 0. */
function heartbeatPeriod(raw: unknown, fallback: number, name: string): number {
  const ms = coerceNumericString(raw ?? fallback);
  if (typeof ms === 'number' && ms <= 0) return 0;
  return period(ms, name, fallback);
}

/**
 * The number of threads start() spawns. 2.9.10 spawned slot 0 and then
 * `for (i = 1; i < concurrency; i++)`, so a value below 1 starts 1 thread and a finite
 * one is rounded up (2.5 starts 3). Infinity (endless spawning), NaN and a value beyond
 * `Number.MAX_SAFE_INTEGER` throw.
 */
export function resolveConcurrency(raw: number | undefined): number {
  const value = coerceNumericString(raw ?? 1);
  if (typeof value === 'number' && value < 1) return 1;
  if (isFiniteNumber(value) && Number.isSafeInteger(Math.ceil(value))) {
    return ceilAtLeast(value, 1);
  }
  const message = `${OWNER}: concurrency must be a finite number of threads (got ${describeValue(value)})`;
  throw typeof value === 'number' ? new RangeError(message) : new TypeError(message);
}

export function resolveProcessorPath(raw: unknown): string {
  if (raw instanceof URL) {
    if (raw.protocol !== 'file:') {
      throw new TypeError(`${OWNER}: processor URL must use file: protocol (got ${raw.protocol})`);
    }
    return fileURLToPath(raw);
  }
  if (typeof raw !== 'string' || raw.trim().length === 0) {
    throw new TypeError(`${OWNER}: processor must be a non-empty file path string or file: URL`);
  }
  if (raw.startsWith('file://')) return fileURLToPath(raw);
  return raw;
}

export function resolveIsolation(raw: unknown): SandboxedIsolationMode {
  if (raw === undefined) return 'thread';
  if (raw === 'thread' || raw === 'process') return raw;
  throw new TypeError(
    `${OWNER}: isolation must be 'thread' or 'process' (got ${describeValue(raw)})`
  );
}

export function resolveMemoryCheckInterval(raw: unknown): number {
  if (raw === undefined) return 250;
  const value = coerceNumericString(raw);
  if (typeof value === 'number' && value <= 0) return 0;
  return assertDuration(value, `${OWNER}: memoryCheckInterval`, { min: 1 });
}

export function resolveKillGraceMs(raw: unknown): number {
  if (raw === undefined) return 250;
  const value = coerceNumericString(raw);
  if (typeof value === 'number' && value === 0) return 0;
  return assertDuration(value, `${OWNER}: killGraceMs`, { min: 0 });
}

export function resolveMaxMemory(raw: unknown): number {
  if (raw === undefined) return 256;
  const value = coerceNumericString(raw);
  if (isFiniteNumber(value) && value > 0) return value;
  const message = `${OWNER}: maxMemory must be a positive finite number (got ${describeValue(value)})`;
  throw typeof value === 'number' ? new RangeError(message) : new TypeError(message);
}

export function resolveMaxRestarts(raw: unknown): number {
  if (raw === undefined) return 10;
  const value = coerceNumericString(raw);
  if (isFiniteNumber(value) && value >= 0 && Number.isSafeInteger(value)) {
    return value;
  }
  const message = `${OWNER}: maxRestarts must be a non-negative finite integer (got ${describeValue(value)})`;
  throw typeof value === 'number' ? new RangeError(message) : new TypeError(message);
}

export function resolveTtl(raw: unknown): number | JobTtlMap | undefined {
  return validateWorkerTtl(raw, OWNER);
}

export function resolvePlainRecordOption(
  raw: unknown,
  name: string
): Record<string, unknown> | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw new TypeError(`${OWNER}: ${name} must be a plain object`);
  }
  return { ...(raw as Record<string, unknown>) };
}

export function resolveUseWorkerThreads(raw: unknown): boolean | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== 'boolean') {
    throw new TypeError(`${OWNER}: useWorkerThreads must be a boolean`);
  }
  return raw;
}

export function resolveSandboxedDurations(
  options: SandboxedWorkerOptions,
  tcp: boolean
): SandboxedDurations {
  const rocError = validateKeepJobs(options.removeOnComplete, 'removeOnComplete');
  if (rocError) throw new RangeError(`${OWNER}: ${rocError}`);
  const rofError = validateKeepJobs(options.removeOnFail, 'removeOnFail');
  if (rofError) throw new RangeError(`${OWNER}: ${rofError}`);
  const heartbeatFallback = tcp ? 10000 : 5000;
  const heartbeatLabel =
    options.heartbeatInterval !== undefined ? 'heartbeatInterval' : 'lockRenewTime';
  const rawHeartbeat =
    options.skipLockRenewal === true
      ? 0
      : options.heartbeatInterval !== undefined
        ? options.heartbeatInterval
        : options.lockRenewTime;
  const lockDuration =
    options.useLocks !== false && options.lockDuration !== undefined
      ? assertDuration(coerceNumericString(options.lockDuration), `${OWNER}: lockDuration`, {
          min: 1,
          max: Number.MAX_SAFE_INTEGER,
        })
      : undefined;
  return {
    timeout: delayOrNever(options.timeout, 'timeout', 30000),
    pollInterval: period(options.pollInterval, 'pollInterval', 10),
    heartbeatInterval: heartbeatPeriod(rawHeartbeat, heartbeatFallback, heartbeatLabel),
    lockDuration,
    idleTimeout: delayOrNever(options.idleTimeout, 'idleTimeout', 0),
    idleRecycleMs: delayOrNever(options.idleRecycleMs, 'idleRecycleMs', 30000),
    autoStartPollMs: period(options.autoStartPollMs, 'autoStartPollMs', 5000),
  };
}
