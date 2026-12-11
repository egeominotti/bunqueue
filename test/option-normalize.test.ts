import { describe, expect, test } from 'bun:test';
import { MAX_JOB_ATTEMPTS, MAX_JOB_DURATION_MS } from '../src/domain/job/optionBounds';
import { normalizeJobInput } from '../src/domain/job/optionNormalize';
import type { JobInput } from '../src/domain/types/jobs/model';

describe('normalizeJobInput', () => {
  test('returns the exact original input reference when all fields are already normalized', () => {
    const clean: JobInput = {
      name: 'send',
      data: { ok: true },
      priority: 5,
      delay: 1000,
      timeout: 30_000,
      maxAttempts: 3,
      ttl: 60_000,
      stallTimeout: 5000,
      timestamp: 1_750_000_000_000,
      stackTraceLimit: 10,
      keepLogs: 25,
      sizeLimit: 1024,
      debounceTtl: 500,
      groupMaxSize: 100,
      backoff: { type: 'exponential', delay: 250, maxDelay: 5000 },
      dedup: { ttl: 5000, extend: true },
      repeat: { every: 1000, limit: 5 },
    };
    expect(normalizeJobInput(clean)).toBe(clean);
  });

  test('coerces numeric strings, rounds maxAttempts, and clamps finite durations beyond MAX_JOB_DURATION_MS', () => {
    const input = {
      name: 'job',
      data: {},
      priority: ' 7 ',
      delay: String(MAX_JOB_DURATION_MS + 500),
      timeout: -MAX_JOB_DURATION_MS - 10,
      maxAttempts: ' 2.5 ',
      ttl: MAX_JOB_DURATION_MS + 1,
      stallTimeout: '4000',
      timestamp: '1700000000000',
      stackTraceLimit: '12',
      keepLogs: '20',
      sizeLimit: '4096',
      debounceTtl: MAX_JOB_DURATION_MS + 99,
      groupMaxSize: '50',
      backoff: { type: 'fixed', delay: '150', maxDelay: '900' },
      dedup: { ttl: MAX_JOB_DURATION_MS + 5, extend: true },
      repeat: { every: String(MAX_JOB_DURATION_MS + 2) },
    } as unknown as JobInput;

    const out = normalizeJobInput(input);
    expect(out).not.toBe(input);
    expect(out.priority).toBe(7);
    expect(out.delay).toBe(MAX_JOB_DURATION_MS);
    expect(out.timeout).toBe(-MAX_JOB_DURATION_MS);
    expect(out.maxAttempts).toBe(3);
    expect(out.ttl).toBe(MAX_JOB_DURATION_MS);
    expect(out.stallTimeout).toBe(4000);
    expect(out.timestamp).toBe(1_700_000_000_000);
    expect(out.stackTraceLimit).toBe(12);
    expect(out.keepLogs).toBe(20);
    expect(out.sizeLimit).toBe(4096);
    expect(out.debounceTtl).toBe(MAX_JOB_DURATION_MS);
    expect(out.groupMaxSize).toBe(50);
    expect(out.backoff).toEqual({ type: 'fixed', delay: 150, maxDelay: 900 });
    expect(out.dedup).toEqual({ ttl: MAX_JOB_DURATION_MS, extend: true });
    expect(out.repeat).toEqual({ every: MAX_JOB_DURATION_MS });
  });

  test('preserves edge values (-0, 0, NaN, +/-Infinity, maxAttempts <= 1 and > MAX_JOB_ATTEMPTS, numeric backoff)', () => {
    const negZeroDelay: JobInput = { name: 'a', data: {}, delay: -0, priority: -0 };
    const outNegZero = normalizeJobInput(negZeroDelay);
    expect(outNegZero).toBe(negZeroDelay);
    expect(Object.is(outNegZero.delay, -0)).toBe(true);

    const nanInf = {
      name: 'b',
      data: {},
      delay: Number.POSITIVE_INFINITY,
      timeout: Number.NEGATIVE_INFINITY,
      ttl: Number.NaN,
      backoff: ' 250 ',
    } as unknown as JobInput;
    const outNanInf = normalizeJobInput(nanInf);
    expect(outNanInf.delay).toBe(Number.POSITIVE_INFINITY);
    expect(outNanInf.timeout).toBe(Number.NEGATIVE_INFINITY);
    expect(Number.isNaN(outNanInf.ttl as number)).toBe(true);
    expect(outNanInf.backoff).toBe(250);

    expect(normalizeJobInput({ name: 'c', data: {}, maxAttempts: 0 }).maxAttempts).toBe(1);
    expect(normalizeJobInput({ name: 'c', data: {}, maxAttempts: -0 }).maxAttempts).toBe(1);
    expect(normalizeJobInput({ name: 'c', data: {}, maxAttempts: -5 }).maxAttempts).toBe(1);
    expect(normalizeJobInput({ name: 'c', data: {}, maxAttempts: 2.1 }).maxAttempts).toBe(3);
    expect(
      normalizeJobInput({ name: 'c', data: {}, maxAttempts: Number.POSITIVE_INFINITY }).maxAttempts
    ).toBe(MAX_JOB_ATTEMPTS);
    expect(
      normalizeJobInput({ name: 'c', data: {}, maxAttempts: MAX_JOB_ATTEMPTS + 100 }).maxAttempts
    ).toBe(MAX_JOB_ATTEMPTS);
    const nanAtt: JobInput = { name: 'c', data: {}, maxAttempts: Number.NaN };
    expect(normalizeJobInput(nanAtt)).toBe(nanAtt);
  });
});
