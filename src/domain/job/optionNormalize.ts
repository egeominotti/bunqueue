/**
 * The stored form of validated job options, shared by every engine.
 *
 * `validateJobOptions` admits every value 2.9.10 ran with a well-defined result;
 * `normalizeJobInput` turns it into the value 2.9.10 effectively used, so all
 * admission paths (embedded, TCP, HTTP, flows, cron templates, MCP, Cloud, the
 * PostgreSQL engine and direct QueueManager calls) store the same job:
 * - a plain decimal numeric string becomes its number (2.9.10 coerced `'3'` in
 *   arithmetic; `delay: '1000'` and `timeout: '50'` were broken by string `+`);
 * - `maxAttempts` follows `attemptCount` (1 or less runs once, a fraction rounds up,
 *   Infinity and huge values are the INTEGER maximum);
 * - finite `delay`, `timeout`, `ttl`, `dedup.ttl`, `debounceTtl` and `repeat.every`
 *   beyond the honoured range (±MAX_JOB_DURATION_MS) are clamped to it.
 * Everything else is kept as given. Values validation would refuse (NaN, ±Infinity,
 * objects) are left untouched: a direct caller that stores one gets the shared rules'
 * 2.9.10 meaning (a ±Infinity or NaN `timeout` is no timeout, `timeoutRule.ts`), never a
 * finite deadline made up here; createJob applies its own fallbacks.
 *
 * Hot path (once per admitted job): direct inline checks with zero iterator/tuple
 * allocations, and a shallow copy only when a field actually changes.
 */

import type { JobInput } from '../types/jobs/model';
import {
  attemptCount,
  clampDuration,
  coerceNumericString,
  MAX_JOB_ATTEMPTS,
  MAX_JOB_DURATION_MS,
} from './optionBounds';

/** A finite duration clamped to the honoured range; ±Infinity is kept (see above). */
function clampFinite(value: number): number {
  return Number.isFinite(value) ? clampDuration(value) : value;
}

/** `value` read as a number (a numeric string coerced), then `normalize`d; else unchanged. */
function normalized(value: unknown, normalize: ((value: number) => number) | null): unknown {
  const number = coerceNumericString(value);
  return typeof number === 'number' && normalize ? normalize(number) : number;
}

/** A copy of `object` with `key` set to its normalized value, or `object` when unchanged. */
function withNormalized<T extends object>(
  object: T,
  key: keyof T,
  normalize: ((value: number) => number) | null
): T {
  const value = object[key];
  if (value === undefined || value === null) return object;
  const next = normalized(value, normalize);
  return Object.is(next, value) ? object : { ...object, [key]: next };
}

function normalizedBackoff(backoff: JobInput['backoff']): JobInput['backoff'] {
  if (typeof backoff === 'object' && backoff !== null) {
    return withNormalized(
      withNormalized(withNormalized(backoff, 'delay', null), 'maxDelay', null),
      'jitter',
      null
    );
  }
  return backoff === undefined || backoff === null
    ? backoff
    : (coerceNumericString(backoff) as JobInput['backoff']);
}

function normalizeDurationValue(value: unknown): unknown {
  if (typeof value === 'number' && value >= -MAX_JOB_DURATION_MS && value <= MAX_JOB_DURATION_MS) {
    return value;
  }
  return normalized(value, clampFinite);
}

function normalizeAttemptsValue(value: unknown): unknown {
  if (
    typeof value === 'number' &&
    value >= 1 &&
    value <= MAX_JOB_ATTEMPTS &&
    (value | 0) === value
  ) {
    return value;
  }
  return normalized(value, attemptCount);
}

/** `input` with its option values in their stored form (see the module comment). */
export function normalizeJobInput(input: JobInput): JobInput {
  let out: JobInput | null = null;
  let v: unknown;
  let next: unknown;

  if (typeof (v = input.priority) === 'string') {
    next = coerceNumericString(v);
    if (!Object.is(next, v)) (out ??= { ...input }).priority = next as number;
  }
  if ((v = input.delay) !== undefined && v !== null) {
    next = normalizeDurationValue(v);
    if (!Object.is(next, v)) (out ??= { ...input }).delay = next as number;
  }
  if ((v = input.timeout) !== undefined && v !== null) {
    next = normalizeDurationValue(v);
    if (!Object.is(next, v)) (out ??= { ...input }).timeout = next as number;
  }
  if ((v = input.maxAttempts) !== undefined && v !== null) {
    next = normalizeAttemptsValue(v);
    if (!Object.is(next, v)) (out ??= { ...input }).maxAttempts = next as number;
  }
  if ((v = input.ttl) !== undefined && v !== null) {
    next = normalizeDurationValue(v);
    if (!Object.is(next, v)) (out ??= { ...input }).ttl = next as number;
  }
  if (typeof (v = input.stallTimeout) === 'string') {
    next = coerceNumericString(v);
    if (!Object.is(next, v)) (out ??= { ...input }).stallTimeout = next as number;
  }
  if (typeof (v = input.timestamp) === 'string') {
    next = coerceNumericString(v);
    if (!Object.is(next, v)) (out ??= { ...input }).timestamp = next as number;
  }
  if (typeof (v = input.stackTraceLimit) === 'string') {
    next = coerceNumericString(v);
    if (!Object.is(next, v)) (out ??= { ...input }).stackTraceLimit = next as number;
  }
  if (typeof (v = input.keepLogs) === 'string') {
    next = coerceNumericString(v);
    if (!Object.is(next, v)) (out ??= { ...input }).keepLogs = next as number;
  }
  if (typeof (v = input.sizeLimit) === 'string') {
    next = coerceNumericString(v);
    if (!Object.is(next, v)) (out ??= { ...input }).sizeLimit = next as number;
  }
  if ((v = input.debounceTtl) !== undefined && v !== null) {
    next = normalizeDurationValue(v);
    if (!Object.is(next, v)) (out ??= { ...input }).debounceTtl = next as number;
  }
  if (typeof (v = input.groupMaxSize) === 'string') {
    next = coerceNumericString(v);
    if (!Object.is(next, v)) (out ??= { ...input }).groupMaxSize = next as number;
  }
  if ((v = input.backoff) !== undefined && v !== null) {
    next = normalizedBackoff(v as JobInput['backoff']);
    if (!Object.is(next, v)) (out ??= { ...input }).backoff = next as JobInput['backoff'];
  }
  if (typeof input.dedup === 'object' && input.dedup !== null) {
    const dedup = withNormalized(input.dedup, 'ttl', clampFinite);
    if (dedup !== input.dedup) (out ??= { ...input }).dedup = dedup;
  }
  if (typeof input.repeat === 'object' && input.repeat !== null) {
    const repeat = withNormalized(input.repeat, 'every', clampFinite);
    if (repeat !== input.repeat) (out ??= { ...input }).repeat = repeat;
  }
  return out ?? input;
}
