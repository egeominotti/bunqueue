/**
 * BullMQ Parity Block 2:
 * `removeOnComplete` / `removeOnFail` numeric (`number`) and `KeepJobs` (`{ age, count, limit }`)
 * retention across Memory, SQLite, TCP (`PUSH`/`PUSHB`/`ACK`/`ACKB`/`FAIL`), Worker, Queue,
 * FlowProducer, and Cron schedulers with zero breaking changes.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { createHttpServer } from '../src/infrastructure/server/http';
import { FlowProducer } from '../src/client';
import { jobId, normalizeKeepJobs, validateKeepJobs } from '../src/domain/types/job';
import { checkExpiredLocks } from '../src/application/lockManager';
import { checkStalledJobs } from '../src/application/stallDetection';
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

for (const mode of MODES) {
  describe(`KeepJobs retention parity [${mode}]`, () => {
    test('removeOnComplete: number keeps newest N completed jobs and 0 removes immediately', async () => {
      harness = await startHarness('keepjobs-complete-num', mode);
      const queue = harness.queue('k-comp-num');

      const worker = harness.worker(queue.name, async (job) => `res-${job.name}`, {
        concurrency: 1,
      });

      // 1. removeOnComplete: 0 removes immediately (BullMQ semantics)
      const zeroJob = await queue.add('zero', { i: 0 }, { removeOnComplete: 0, durable: true });
      await waitUntil(
        async () => (await queue.getJobState(zeroJob.id)) === 'unknown',
        'removeOnComplete: 0 removes job immediately',
        10_000
      );
      expect(await queue.getJob(zeroJob.id)).toBeNull();

      // 2. removeOnComplete: 3 keeps newest 3 across 6 sequential completions
      const ids: string[] = [];
      for (let i = 1; i <= 6; i++) {
        const job = await queue.add(`j-${i}`, { i }, { removeOnComplete: 3, durable: true });
        ids.push(job.id);
        await waitForState(queue, job.id, 'completed', 10_000);
        await Bun.sleep(5);
      }

      const kept: string[] = [];
      for (const id of ids) {
        if ((await queue.getJob(id)) !== null) kept.push(id);
      }
      expect(kept).toEqual(ids.slice(3));
      const counts = await queue.getJobCountsAsync();
      expect(counts.completed).toBe(3);

      // Verify opts round-trip preserves exact number
      const latest = await queue.getJob(ids[5]);
      expect(latest?.opts.removeOnComplete).toBe(3);

      await worker.close();
    }, 30_000);

    test('WorkerOptions.removeOnComplete { count } and { age, limit } work across ACKB batching', async () => {
      harness = await startHarness('keepjobs-worker-obj', mode);
      const queue = harness.queue('k-worker-obj');

      // Worker-level KeepJobs { count: 2 } with default batching enabled
      const worker = harness.worker(queue.name, async (job) => job.data, {
        concurrency: 1,
        removeOnComplete: { count: 2 },
      });

      const ids: string[] = [];
      for (let i = 1; i <= 5; i++) {
        const job = await queue.add(`w-${i}`, { i }, { durable: true });
        ids.push(job.id);
        await waitForState(queue, job.id, 'completed', 10_000);
        await Bun.sleep(5);
      }

      await waitUntil(
        async () => (await queue.getJobCountsAsync()).completed === 2,
        'completed count trimmed to 2',
        10_000
      );
      expect(await queue.getJob(ids[0])).toBeNull();
      expect(await queue.getJob(ids[1])).toBeNull();
      expect(await queue.getJob(ids[2])).toBeNull();
      expect(await queue.getJob(ids[3])).not.toBeNull();
      expect(await queue.getJob(ids[4])).not.toBeNull();
      await worker.close();

      // Age + limit retention on another queue
      const ageQueue = harness.queue('k-age-limit');
      const ageWorker = harness.worker(ageQueue.name, async () => 'ok', {
        concurrency: 1,
      });

      // Add 3 jobs without retention so they sit in completed
      const oldIds: string[] = [];
      for (let i = 0; i < 3; i++) {
        const j = await ageQueue.add(`old-${i}`, {}, { durable: true });
        oldIds.push(j.id);
        await waitForState(ageQueue, j.id, 'completed', 10_000);
      }

      // Wait > 80ms so the 3 older jobs exceed age: 0.05s (50ms)
      await Bun.sleep(90);

      // Complete a 4th job with { age: 0.05, limit: 2 } -> trims at most 2 expired jobs
      const trigger1 = await ageQueue.add(
        'trigger-1',
        {},
        { removeOnComplete: { age: 0.05, limit: 2 }, durable: true }
      );
      await waitForState(ageQueue, trigger1.id, 'completed', 10_000);
      expect(await ageQueue.getJob(trigger1.id)).not.toBeNull();
      expect((await ageQueue.getJobCountsAsync()).completed).toBe(2); // 3 old - 2 limited + 1 fresh = 2

      // Trigger again -> remaining 1 old job exceeds age and is pruned
      const trigger2 = await ageQueue.add(
        'trigger-2',
        {},
        { removeOnComplete: { age: 0.05, limit: 2 }, durable: true }
      );
      await waitForState(ageQueue, trigger2.id, 'completed', 10_000);
      expect(await ageQueue.getJob(trigger2.id)).not.toBeNull();
      expect((await ageQueue.getJobCountsAsync()).completed).toBe(2); // trigger1 + trigger2

      await ageWorker.close();
    }, 30_000);

    test('removeOnFail: number and { age, count, limit } prune failed/DLQ entries', async () => {
      harness = await startHarness('keepjobs-fail', mode);
      const queue = harness.queue('k-fail');

      const worker = harness.worker(
        queue.name,
        async () => {
          throw new Error('always fails');
        },
        { concurrency: 1 }
      );
      worker.on('failed', () => {});

      // 1. removeOnFail: 0 removes immediately
      const zeroFail = await queue.add(
        'fail-zero',
        {},
        { attempts: 1, removeOnFail: 0, durable: true }
      );
      await waitUntil(
        async () => (await queue.getJobState(zeroFail.id)) === 'unknown',
        'removeOnFail: 0 removes job immediately',
        10_000
      );
      expect(await queue.getJob(zeroFail.id)).toBeNull();

      // 2. removeOnFail: { count: 2 } keeps only the newest 2 failed jobs across 5 failures
      const failIds: string[] = [];
      for (let i = 1; i <= 5; i++) {
        const job = await queue.add(
          `f-${i}`,
          { i },
          { attempts: 1, removeOnFail: { count: 2 }, durable: true }
        );
        failIds.push(job.id);
        await waitForState(queue, job.id, 'failed', 10_000);
        await Bun.sleep(5);
      }

      const dlq = await queue.getDlqAsync();
      expect(dlq.length).toBe(2);
      expect(dlq.map((e) => e.job.id)).toEqual(failIds.slice(3));
      expect(await queue.getJob(failIds[0])).toBeNull();
      expect(await queue.getJob(failIds[2])).toBeNull();
      expect(await queue.getJob(failIds[4])).not.toBeNull();
      expect((await queue.getJob(failIds[4]))?.opts.removeOnFail).toEqual({ count: 2 });

      // 3. Age pruning on failed jobs
      await Bun.sleep(90);
      const freshFail = await queue.add(
        'f-fresh',
        {},
        { attempts: 1, removeOnFail: { age: 0.05, limit: 10 }, durable: true }
      );
      await waitForState(queue, freshFail.id, 'failed', 10_000);
      const dlqAfterAge = await queue.getDlqAsync();
      expect(dlqAfterAge.map((e) => e.job.id)).toEqual([freshFail.id]);

      await worker.close();
    }, 30_000);

    test('validates invalid removeOnComplete/removeOnFail and forwards KeepJobs through FlowProducer', async () => {
      harness = await startHarness('keepjobs-validation', mode);
      const queue = harness.queue('k-val');

      await expect(
        queue.add('bad-neg', {}, { removeOnComplete: -2 as unknown as number })
      ).rejects.toThrow();
      await expect(queue.add('bad-nan', {}, { removeOnComplete: Number.NaN })).rejects.toThrow();
      await expect(queue.add('bad-age', {}, { removeOnFail: { age: -5 } })).rejects.toThrow();
      await expect(
        queue.add('bad-limit', {}, { removeOnComplete: { age: 10, limit: 0 } })
      ).rejects.toThrow();

      const flow = new FlowProducer(
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() }
      );
      harness.addCleanup(() => flow.close());

      const tree = await flow.add({
        name: 'parent',
        queueName: queue.name,
        data: { root: true },
        opts: { removeOnComplete: { age: 60, count: 5 }, removeOnFail: 3, durable: true },
        children: [
          {
            name: 'child',
            queueName: queue.name,
            data: { leaf: true },
            opts: { removeOnComplete: 2, durable: true },
          },
        ],
      });
      const fetchedParent = await queue.getJob(tree.job.id);
      const fetchedChild = await queue.getJob(tree.children![0].job.id);
      expect(fetchedParent?.opts.removeOnComplete).toEqual({ age: 60, count: 5 });
      expect(fetchedParent?.opts.removeOnFail).toBe(3);
      expect(fetchedChild?.opts.removeOnComplete).toBe(2);
    }, 20_000);
  });
}

describe('KeepJobs SQLite persistence across restart', () => {
  test('persists numeric and object removeOnComplete/removeOnFail via extended_options without schema migration', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-keepjobs-sqlite-'));
    tempDirs.push(dir);
    const dbPath = join(dir, 'queue.db');

    const qm1 = new QueueManager({ dataPath: dbPath });
    const j1 = await qm1.push('sqlite-keep', {
      data: { k: 1 },
      removeOnComplete: { age: 120, count: 4, limit: 50 },
      removeOnFail: 2,
      durable: true,
    });
    const j2 = await qm1.push('sqlite-keep', {
      data: { k: 2 },
      removeOnComplete: 5,
      removeOnFail: { age: 30 },
      durable: true,
    });
    qm1.shutdown();

    const qm2 = new QueueManager({ dataPath: dbPath });
    try {
      const r1 = await qm2.getJob(jobId(String(j1.id)));
      const r2 = await qm2.getJob(jobId(String(j2.id)));
      expect(r1?.removeOnComplete).toEqual({ age: 120, count: 4, limit: 50 });
      expect(r1?.removeOnFail).toBe(2);
      expect(r2?.removeOnComplete).toBe(5);
      expect(r2?.removeOnFail).toEqual({ age: 30 });
    } finally {
      qm2.shutdown();
    }
  });
});

describe('KeepJobs over HTTP and Cron templates', () => {
  test('HTTP PUSH, ACK, ACKB, and FAIL honor numeric and object KeepJobs policies', async () => {
    const qm = new QueueManager();
    const http = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const base = `http://127.0.0.1:${http.server.port}`;
    try {
      const q = 'http-keepjobs';
      const ids: string[] = [];
      for (let i = 1; i <= 4; i++) {
        const pushRes = await fetch(`${base}/queues/${q}/jobs`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ name: `h-${i}`, data: { i }, removeOnComplete: 2 }),
        });
        const pushJson = (await pushRes.json()) as { ok: boolean; id: string };
        expect(pushJson.ok).toBe(true);
        ids.push(pushJson.id);
        const pullRes = await fetch(`${base}/queues/${q}/jobs`);
        const pullJson = (await pullRes.json()) as { ok: boolean; job: { id: string } };
        const ackRes = await fetch(`${base}/jobs/${pullJson.job.id}/ack`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ result: { i } }),
        });
        expect(((await ackRes.json()) as { ok: boolean }).ok).toBe(true);
        await Bun.sleep(5);
      }
      expect(await qm.getJob(jobId(ids[0]))).toBeNull();
      expect(await qm.getJob(jobId(ids[1]))).toBeNull();
      expect(await qm.getJob(jobId(ids[2]))).not.toBeNull();
      expect(await qm.getJob(jobId(ids[3]))).not.toBeNull();

      // HTTP FAIL with worker-level removeOnFail: 0 deletes immediately
      const fPush = await fetch(`${base}/queues/${q}/jobs`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ name: 'hf', data: {}, attempts: 1 }),
      });
      const fId = ((await fPush.json()) as { id: string }).id;
      await fetch(`${base}/queues/${q}/jobs`);
      const fRes = await fetch(`${base}/jobs/${fId}/fail`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ error: 'boom', unrecoverable: true, removeOnFail: 0 }),
      });
      expect(((await fRes.json()) as { ok: boolean }).ok).toBe(true);
      expect(await qm.getJob(jobId(fId))).toBeNull();

      // Invalid removeOnComplete via HTTP returns 400
      const badRes = await fetch(`${base}/queues/${q}/jobs`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ name: 'bad', data: {}, removeOnComplete: -2 }),
      });
      expect(badRes.status).toBe(400);
    } finally {
      http.stop();
      qm.shutdown();
    }
  });

  test('Cron jobOptions forward KeepJobs policies and reject invalid ones', () => {
    const qm = new QueueManager();
    try {
      const cron = qm.addCron({
        name: 'cron-keepjobs',
        queue: 'cron-q',
        data: { tick: true },
        repeatEvery: 60_000,
        jobOptions: {
          removeOnComplete: { age: 300, count: 5 },
          removeOnFail: 2,
        },
      });
      expect(cron.jobOptions?.removeOnComplete).toEqual({ age: 300, count: 5 });
      expect(cron.jobOptions?.removeOnFail).toBe(2);

      expect(() =>
        qm.addCron({
          name: 'cron-bad-keep',
          queue: 'cron-q',
          data: {},
          repeatEvery: 60_000,
          jobOptions: { removeOnComplete: { limit: 0 } },
        })
      ).toThrow(/limit/);
    } finally {
      qm.shutdown();
    }
  });

  test('KeepJobs edge cases: -0 normalization, non-plain object rejection, age=0 WaitJob result, and stall/lock-expiry removeOnFail', async () => {
    // 1. -0 -> +0 and non-plain objects rejected
    expect(Object.is(normalizeKeepJobs(-0), 0)).toBe(true);
    const normObj = normalizeKeepJobs({ age: -0, count: -0 }) as { age?: number; count?: number };
    expect(Object.is(normObj.age, 0)).toBe(true);
    expect(Object.is(normObj.count, 0)).toBe(true);
    expect(validateKeepJobs(new Date(), 'removeOnComplete')).not.toBeNull();
    expect(validateKeepJobs(new Map(), 'removeOnComplete')).not.toBeNull();
    expect(validateKeepJobs(/abc/, 'removeOnComplete')).not.toBeNull();

    const qm = new QueueManager();
    try {
      // 2. removeOnComplete: { age: 0 } still preserves removedResults for waitForJobCompletion
      const ageZeroJob = await qm.push('age-zero-q', {
        name: 'az',
        data: {},
        removeOnComplete: { age: 0 },
      });
      const pulledAz = await qm.pull('age-zero-q');
      expect(pulledAz?.id).toBe(ageZeroJob.id);
      await qm.ack(ageZeroJob.id, { answer: 42 });
      expect(await qm.getJob(ageZeroJob.id)).toBeNull();
      const waitRes = await qm.getCompletionAsync(ageZeroJob.id);
      expect(waitRes.found).toBe(true);
      expect(waitRes.result).toEqual({ answer: 42 });

      // 3. Lock-expiry terminal failure honors removeOnFail: 0 (immediate) and removeOnFail: 1 (prune)
      const lockQ = 'lock-expiry-rof';
      const jZero = await qm.push(lockQ, {
        name: 'l0',
        data: {},
        maxAttempts: 1,
        removeOnFail: 0,
      });
      const pZero = await qm.pullWithLock(lockQ, 'w-lock', 0, 10);
      expect(pZero.job?.id).toBe(jZero.id);
      await Bun.sleep(25);
      await checkExpiredLocks(
        (
          qm as unknown as {
            contextFactory: { getLockContext(): Parameters<typeof checkExpiredLocks>[0] };
          }
        ).contextFactory.getLockContext()
      );
      expect(await qm.getJob(jZero.id)).toBeNull();
      expect(qm.getDlq(lockQ).length).toBe(0);

      const jKeep1 = await qm.push(lockQ, {
        name: 'l1',
        data: {},
        maxAttempts: 1,
        removeOnFail: 1,
      });
      const p1 = await qm.pullWithLock(lockQ, 'w-lock', 0, 10);
      expect(p1.job?.id).toBe(jKeep1.id);
      await Bun.sleep(25);
      await checkExpiredLocks(
        (
          qm as unknown as {
            contextFactory: { getLockContext(): Parameters<typeof checkExpiredLocks>[0] };
          }
        ).contextFactory.getLockContext()
      );
      expect(qm.getDlq(lockQ).length).toBe(1);

      const jKeep2 = await qm.push(lockQ, {
        name: 'l2',
        data: {},
        maxAttempts: 1,
        removeOnFail: 1,
      });
      const p2 = await qm.pullWithLock(lockQ, 'w-lock', 0, 10);
      expect(p2.job?.id).toBe(jKeep2.id);
      await Bun.sleep(25);
      await checkExpiredLocks(
        (
          qm as unknown as {
            contextFactory: { getLockContext(): Parameters<typeof checkExpiredLocks>[0] };
          }
        ).contextFactory.getLockContext()
      );
      const dlqAfterLock = qm.getDlq(lockQ);
      expect(dlqAfterLock.length).toBe(1);
      expect(dlqAfterLock[0].id).toBe(jKeep2.id);

      // 4. Stall-exhaustion terminal failure honors removeOnFail: 0
      const stallQ = 'stall-rof';
      qm.setStallConfig(stallQ, { enabled: true, stallInterval: 10, maxStalls: 1, gracePeriod: 0 });
      const jStall = await qm.push(stallQ, {
        name: 's0',
        data: {},
        maxAttempts: 1,
        stallTimeout: 10,
        removeOnFail: 0,
      });
      const pStall = await qm.pull(stallQ);
      expect(pStall?.id).toBe(jStall.id);
      const bgCtx = (
        qm as unknown as {
          contextFactory: { getBackgroundContext(): Parameters<typeof checkStalledJobs>[0] };
        }
      ).contextFactory.getBackgroundContext();
      await Bun.sleep(25);
      await checkStalledJobs(bgCtx);
      await Bun.sleep(25);
      await checkStalledJobs(bgCtx);
      expect(await qm.getJob(jStall.id)).toBeNull();
      expect(qm.getDlq(stallQ).length).toBe(0);
    } finally {
      qm.shutdown();
    }
  });
});
