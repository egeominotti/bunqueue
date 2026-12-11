/**
 * BullMQ Parity Block 3:
 * `WorkerOptions.settings.backoffStrategy(attemptsMade, type, err, job)` (sync/async, `-1` cancels retry)
 * and `BackoffOptions.jitter` (`0..1`) across Domain, Memory, SQLite, TCP, HTTP, Worker, Queue,
 * and Bunqueue Simple Mode with zero breaking changes.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Bunqueue, UnrecoverableError } from '../src/client';
import { createJob } from '../src/domain/job/create';
import { MAX_JOB_DELAY_MS, validateBackoffField } from '../src/domain/job/options';
import { calculateBackoff, computeRetryRunAt } from '../src/domain/job/state';
import { jobId } from '../src/domain/types/job';
import { createHttpServer } from '../src/infrastructure/server/http';
import {
  type CoreE2eHarness,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
} from './docs-guide-support';

let harness: CoreE2eHarness | null = null;
const tempDirs: string[] = [];

afterEach(async () => {
  await closeHarness(harness);
  harness = null;
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('Domain BackoffOptions.jitter & computeRetryRunAt', () => {
  test('validateBackoffField validates jitter in [0, 1] and allows custom type without delay', () => {
    expect(validateBackoffField({ type: 'fixed', delay: 1000, jitter: 0 })).toBeNull();
    expect(validateBackoffField({ type: 'exponential', delay: 500, jitter: 0.5 })).toBeNull();
    expect(validateBackoffField({ type: 'exponential', delay: 500, jitter: 1 })).toBeNull();
    expect(validateBackoffField({ type: 'my-custom' })).toBeNull();
    expect(validateBackoffField({ type: 'fixed', delay: 100, jitter: '0.25' })).toBeNull();

    expect(validateBackoffField({ type: 'fixed', delay: 100, jitter: -0.1 })).not.toBeNull();
    expect(validateBackoffField({ type: 'fixed', delay: 100, jitter: 1.01 })).not.toBeNull();
    expect(validateBackoffField({ type: 'fixed', delay: 100, jitter: Number.NaN })).not.toBeNull();
    expect(
      validateBackoffField({ type: 'fixed', delay: 100, jitter: Number.POSITIVE_INFINITY })
    ).not.toBeNull();
    expect(validateBackoffField({ type: 'fixed', delay: 100, jitter: 'fast' })).not.toBeNull();
    expect(validateBackoffField([] as never)).not.toBeNull();
    expect(validateBackoffField({ type: '' } as never)).not.toBeNull();
    expect(validateBackoffField({ type: '   ' } as never)).not.toBeNull();
    expect(validateBackoffField({ type: 123 } as never)).not.toBeNull();
    expect(validateBackoffField({ delay: 100 } as never)).not.toBeNull();
  });

  test('jitter: 0 produces deterministic exact delays for fixed and exponential', () => {
    const fixedJob = createJob(
      jobId('j-fixed-0'),
      'q',
      {
        name: 't',
        data: {},
        backoff: { type: 'fixed', delay: 500, jitter: 0 } as never,
      },
      1_000
    );
    for (let i = 0; i < 30; i++) {
      expect(calculateBackoff(fixedJob)).toBe(500);
    }

    const expJob = createJob(
      jobId('j-exp-0'),
      'q',
      {
        name: 't',
        data: {},
        backoff: { type: 'exponential', delay: 200, jitter: 0, maxDelay: 1000 } as never,
      },
      1_000
    );
    expJob.attempts = 0;
    for (let i = 0; i < 20; i++) expect(calculateBackoff(expJob)).toBe(200);
    expJob.attempts = 2;
    for (let i = 0; i < 20; i++) expect(calculateBackoff(expJob)).toBe(800);
    expJob.attempts = 5;
    for (let i = 0; i < 20; i++) expect(calculateBackoff(expJob)).toBe(1000);
  });

  test('0 < jitter <= 1 bounds delays strictly inside BullMQ [d*(1-jitter), d] capped by maxDelay', () => {
    const job = createJob(
      jobId('j-jit-half'),
      'q',
      {
        name: 't',
        data: {},
        backoff: { type: 'fixed', delay: 1000, jitter: 0.5 } as never,
      },
      1_000
    );
    const seen = new Set<number>();
    for (let i = 0; i < 60; i++) {
      const d = calculateBackoff(job);
      expect(d).toBeGreaterThanOrEqual(500);
      expect(d).toBeLessThanOrEqual(1000);
      expect(Number.isInteger(d)).toBe(true);
      seen.add(d);
    }
    expect(seen.size).toBeGreaterThan(5);

    // computeRetryRunAt honors explicit non-negative overrideDelay, clamps huge delays,
    // and preserves earlier ready runAt on overrideDelay: 0 for FIFO head ordering
    const now = 50_000;
    expect(computeRetryRunAt(job, now, 321)).toBe(50_321);
    expect(computeRetryRunAt(job, now, 321.6)).toBe(50_322);
    expect(computeRetryRunAt(job, now, MAX_JOB_DELAY_MS * 10)).toBe(now + MAX_JOB_DELAY_MS);
    expect(computeRetryRunAt(job, now, 0)).toBe(job.runAt);
    expect(computeRetryRunAt(job, now, 0)).toBeLessThanOrEqual(now);
  });
});

for (const mode of MODES) {
  describe(`BullMQ settings.backoffStrategy & jitter [${mode}]`, () => {
    test('async custom backoffStrategy receives (attemptsMade, type, err, job) and schedules exact delay', async () => {
      harness = await startHarness('backoff-custom-async', mode);
      const queue = harness.queue('bf-custom-async');

      const strategyCalls: Array<{
        attemptsMade: number;
        type: string | undefined;
        errMsg: string;
        jobId: string;
      }> = [];
      const failureTimestamps: number[] = [];
      let secondAttemptAt = 0;

      const worker = harness.worker(
        queue.name,
        async (job) => {
          if (job.attemptsMade === 0) {
            failureTimestamps.push(Date.now());
            throw new Error('rate-limited');
          }
          secondAttemptAt = Date.now();
          return { ok: true, attemptsMade: job.attemptsMade };
        },
        {
          concurrency: 1,
          settings: {
            backoffStrategy: async (attemptsMade, type, err, job) => {
              await Bun.sleep(5);
              strategyCalls.push({
                attemptsMade,
                type,
                errMsg: err?.message ?? '',
                jobId: job?.id ?? '',
              });
              return attemptsMade * 180;
            },
          },
        }
      );

      const added = await queue.add(
        'api-call',
        { endpoint: '/v1' },
        { attempts: 3, backoff: { type: 'custom-rate-limit' }, durable: true }
      );
      await waitForState(queue, added.id, 'completed', 10_000);
      await worker.close();

      expect(strategyCalls).toHaveLength(1);
      expect(strategyCalls[0]).toEqual({
        attemptsMade: 1,
        type: 'custom-rate-limit',
        errMsg: 'rate-limited',
        jobId: added.id,
      });
      const elapsed = secondAttemptAt - failureTimestamps[0];
      expect(elapsed).toBeGreaterThanOrEqual(150);
    }, 20_000);

    test('custom backoffStrategy returning -1 cancels retries immediately and returning 0 retries immediately', async () => {
      harness = await startHarness('backoff-abort-zero', mode);
      const queue = harness.queue('bf-abort-zero');
      let abortRuns = 0;
      let zeroRuns = 0;

      const worker = harness.worker(
        queue.name,
        async (job) => {
          if (job.name === 'abort-me') {
            abortRuns++;
            throw new Error('fatal-from-strategy');
          }
          zeroRuns++;
          if (zeroRuns === 1) throw new Error('retry-now');
          return 'recovered';
        },
        {
          concurrency: 1,
          settings: {
            backoffStrategy: (_attempts, type) => {
              if (type === 'abort-custom') return -1;
              if (type === 'zero-custom') return 0;
              return 100;
            },
          },
        }
      );

      const abortJob = await queue.add(
        'abort-me',
        {},
        { attempts: 5, backoff: { type: 'abort-custom' }, durable: true }
      );
      await waitForState(queue, abortJob.id, 'failed', 10_000);
      expect(abortRuns).toBe(1);

      const zeroJob = await queue.add(
        'retry-fast',
        {},
        { attempts: 3, backoff: { type: 'zero-custom' }, durable: true }
      );
      await waitForState(queue, zeroJob.id, 'completed', 10_000);
      expect(zeroRuns).toBe(2);
      await worker.close();
    }, 20_000);

    test('built-in fixed/exponential bypass custom backoffStrategy and throwing strategy falls back safely', async () => {
      harness = await startHarness('backoff-builtin-fallback', mode);
      const queue = harness.queue('bf-builtin-fallback');
      let strategyInvocations = 0;
      const workerErrors: Error[] = [];
      let fixedRuns = 0;
      let brokenRuns = 0;

      const worker = harness.worker(
        queue.name,
        async (job) => {
          if (job.name === 'builtin-fixed') {
            fixedRuns++;
            if (fixedRuns === 1) throw new Error('transient');
            return 'fixed-ok';
          }
          brokenRuns++;
          if (brokenRuns === 1) throw new Error('trigger-broken-strategy');
          return 'fallback-ok';
        },
        {
          concurrency: 1,
          settings: {
            backoffStrategy: (_attempts, type) => {
              strategyInvocations++;
              if (type === 'broken-custom') throw new Error('strategy exploded');
              return 50;
            },
          },
        }
      );
      worker.on('error', (err) => workerErrors.push(err));

      const fixedJob = await queue.add(
        'builtin-fixed',
        {},
        { attempts: 2, backoff: { type: 'fixed', delay: 30, jitter: 0 }, durable: true }
      );
      await waitForState(queue, fixedJob.id, 'completed', 10_000);
      expect(strategyInvocations).toBe(0);
      expect((await queue.getJob(fixedJob.id))?.opts.backoff).toEqual({
        type: 'fixed',
        delay: 30,
        jitter: 0,
      });

      const brokenJob = await queue.add(
        'broken-job',
        {},
        { attempts: 2, backoff: { type: 'broken-custom', delay: 20 }, durable: true }
      );
      await waitForState(queue, brokenJob.id, 'completed', 10_000);
      expect(strategyInvocations).toBe(1);
      expect(workerErrors.some((e) => e.message.includes('strategy exploded'))).toBe(true);
      await worker.close();
    }, 20_000);

    test('validates WorkerOptions.settings.backoffStrategy and forwards settings via Bunqueue', async () => {
      harness = await startHarness('backoff-validation', mode);
      expect(() =>
        harness!.worker('bad-strat-q', async () => 'ok', {
          settings: { backoffStrategy: 'not-a-fn' as never },
        })
      ).toThrow(/backoffStrategy/);

      const wOpts = harness.workerOptions();
      const app = new Bunqueue<{ v: number }, string>(`bq-simple-bf-${mode}-${Date.now()}`, {
        embedded: wOpts.embedded,
        dataPath: wOpts.dataPath,
        connection: wOpts.connection,
        processor: async () => {
          throw new Error('fail-simple');
        },
        settings: {
          backoffStrategy: () => -1,
        },
      });
      try {
        const j = await app.add(
          't',
          { v: 1 },
          { attempts: 4, backoff: { type: 'custom-abort' }, durable: true }
        );
        await waitUntil(
          async () => (await app.queue.getJobState(j.id)) === 'failed',
          'Bunqueue Simple Mode settings.backoffStrategy -1 fails immediately',
          10_000
        );
      } finally {
        await app.close();
      }
    }, 20_000);

    test('job.moveToFailed invokes settings.backoffStrategy; final attempt and UnrecoverableError bypass it', async () => {
      harness = await startHarness('backoff-manual-bypass', mode);
      const queue = harness.queue('bf-manual-bypass');
      const invokedFor: string[] = [];

      const worker = harness.worker(
        queue.name,
        async (job) => {
          if (job.name === 'manual-abort') {
            await job.moveToFailed(new Error('manual-err'), job.token);
            return 'manual';
          }
          if (job.name === 'unrecoverable') {
            throw new UnrecoverableError('stop-now');
          }
          throw new Error('last-attempt');
        },
        {
          concurrency: 1,
          settings: {
            backoffStrategy: (_attempts, type) => {
              invokedFor.push(type ?? '');
              return -1;
            },
          },
        }
      );

      const manualJob = await queue.add(
        'manual-abort',
        {},
        { attempts: 5, backoff: { type: 'manual-custom' }, durable: true }
      );
      await waitForState(queue, manualJob.id, 'failed', 10_000);

      const unrecJob = await queue.add(
        'unrecoverable',
        {},
        { attempts: 5, backoff: { type: 'unrec-custom' }, durable: true }
      );
      await waitForState(queue, unrecJob.id, 'failed', 10_000);

      const finalAttemptJob = await queue.add(
        'final-only',
        {},
        { attempts: 1, backoff: { type: 'final-custom' }, durable: true }
      );
      await waitForState(queue, finalAttemptJob.id, 'failed', 10_000);

      await worker.close();
      expect(invokedFor).toEqual(['manual-custom']);
    }, 20_000);

    test('worker.close(true) racing pending async backoffStrategy abandons cleanly without late error', async () => {
      harness = await startHarness('backoff-close-race', mode);
      const queue = harness.queue('bf-close-race');
      const workerErrors: Error[] = [];
      let releaseStrategy!: () => void;
      const strategyGate = new Promise<void>((resolve) => {
        releaseStrategy = resolve;
      });
      let strategyEntered!: () => void;
      const entered = new Promise<void>((resolve) => {
        strategyEntered = resolve;
      });

      const worker = harness.worker(
        queue.name,
        async () => {
          throw new Error('trigger-slow-strategy');
        },
        {
          concurrency: 1,
          settings: {
            backoffStrategy: async () => {
              strategyEntered();
              await strategyGate;
              return 250;
            },
          },
        }
      );
      worker.on('error', (err) => workerErrors.push(err));

      await queue.add(
        'slow-strategy',
        {},
        { attempts: 3, backoff: { type: 'slow-custom' }, durable: true }
      );
      await entered;
      await worker.close(true);
      releaseStrategy();
      await Bun.sleep(50);
      expect(workerErrors).toEqual([]);
    }, 20_000);
  });
}

describe('Backoff jitter & custom type SQLite persistence and HTTP FAIL retryDelay', () => {
  test('persists backoff.jitter and custom type across SQLite restart with zero schema migration', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-backoff-sqlite-'));
    tempDirs.push(dir);
    const dbPath = join(dir, 'queue.db');

    const qm1 = new QueueManager({ dataPath: dbPath });
    const j1 = await qm1.push('sqlite-bf', {
      name: 'custom-j',
      data: {},
      backoff: { type: 'my-strategy', delay: 250, maxDelay: 5000, jitter: 0.4 } as never,
      durable: true,
    });
    qm1.shutdown();

    const qm2 = new QueueManager({ dataPath: dbPath });
    try {
      const restored = await qm2.getJob(jobId(String(j1.id)));
      expect(restored?.backoffConfig).toEqual({
        type: 'my-strategy',
        delay: 250,
        maxDelay: 5000,
        jitter: 0.4,
      });
    } finally {
      qm2.shutdown();
    }
  });

  test('HTTP PUSH accepts jitter and HTTP FAIL honors retryDelay and rejects invalid values', async () => {
    const qm = new QueueManager();
    const http = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const base = `http://127.0.0.1:${http.server.port}`;
    try {
      const badPush = await fetch(`${base}/queues/http-bf/jobs`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          name: 'bad',
          data: {},
          backoff: { type: 'fixed', delay: 100, jitter: 2 },
        }),
      });
      expect(badPush.status).toBe(400);

      const pushRes = await fetch(`${base}/queues/http-bf/jobs`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          name: 'ok',
          data: {},
          attempts: 3,
          backoff: { type: 'custom-http', delay: 100, jitter: 0.2 },
        }),
      });
      const pushJson = (await pushRes.json()) as { ok: boolean; id: string };
      expect(pushJson.ok).toBe(true);

      await fetch(`${base}/queues/http-bf/jobs`);
      const badFail = await fetch(`${base}/jobs/${pushJson.id}/fail`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ error: 'e', retryDelay: -5 }),
      });
      expect(badFail.status).toBe(400);

      const beforeFail = Date.now();
      const goodFail = await fetch(`${base}/jobs/${pushJson.id}/fail`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ error: 'e', retryDelay: 500 }),
      });
      expect(((await goodFail.json()) as { ok: boolean }).ok).toBe(true);
      const retried = await qm.getJob(jobId(pushJson.id));
      expect(retried!.runAt).toBeGreaterThanOrEqual(beforeFail + 450);
    } finally {
      http.stop();
      qm.shutdown();
    }
  });
});
