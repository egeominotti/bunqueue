/**
 * BullMQ v7 Native Parity — Task 6:
 * `ConcurrencyPool` shared across multiple `Worker`, `SandboxedWorker`, and `Bunqueue` instances
 * with strict pre-pull slot acquisition, FIFO fairness, dynamic `max`, native batching,
 * manual-mode bypass, and zero-leak cleanup on pause/close/empty/error.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Bunqueue, ConcurrencyPool, SandboxedWorker, Worker } from '../src/client';
import {
  type CoreE2eHarness,
  FAST_STALL_SWEEP,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
} from './docs-guide-support';

const INVALID_MAX_VALUES: readonly unknown[] = [
  0,
  -1,
  1.5,
  Number.NaN,
  Number.POSITIVE_INFINITY,
  Number.NEGATIVE_INFINITY,
  Number.MAX_SAFE_INTEGER + 1,
  '2',
  null,
  undefined,
];

let harness: CoreE2eHarness | null = null;
const scratchDirs: string[] = [];
const directWorkers: Array<{ close(force?: boolean): Promise<void> }> = [];
const sandboxWorkers: SandboxedWorker[] = [];
const bunqueues: Array<{ close(force?: boolean): Promise<void> }> = [];

afterEach(async () => {
  for (const bq of bunqueues.splice(0)) {
    await bq.close(true).catch(() => undefined);
  }
  for (const w of directWorkers.splice(0)) {
    await w.close(true).catch(() => undefined);
  }
  for (const sw of sandboxWorkers.splice(0)) {
    await sw.stop(true).catch(() => undefined);
  }
  await closeHarness(harness);
  harness = null;
  for (const dir of scratchDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function makeScratchDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bunqueue-v7-cpool-${prefix}-`));
  scratchDirs.push(dir);
  return dir;
}

function writeSandboxedProcessor(dir: string): string {
  const filePath = join(dir, 'pool-processor.ts');
  writeFileSync(
    filePath,
    `import { existsSync } from 'node:fs';
export default async (job: {
  id: string;
  data: { label: string; gateFile?: string; holdMs?: number };
  updateProgress: (p: number) => Promise<void>;
}) => {
  const startedAt = Date.now();
  await job.updateProgress(1);
  if (job.data.gateFile) {
    const deadline = Date.now() + 8_000;
    while (!existsSync(job.data.gateFile) && Date.now() < deadline) {
      await Bun.sleep(10);
    }
  }
  if (job.data.holdMs) {
    await Bun.sleep(job.data.holdMs);
  }
  return {
    label: job.data.label,
    startedAt,
    finishedAt: Date.now(),
  };
};
`,
    'utf8'
  );
  return filePath;
}

function writeCrashOnSignalProcessor(dir: string, crashFile: string): string {
  const filePath = join(dir, 'crash-watch-processor.ts');
  writeFileSync(
    filePath,
    `import { existsSync } from 'node:fs';
setInterval(() => {
  if (existsSync(${JSON.stringify(crashFile)})) {
    process.exit(1);
  }
}, 15);
export default async (job: { id: string }) => ({ ok: job.id });
`,
    'utf8'
  );
  return filePath;
}

describe('ConcurrencyPool unit semantics', () => {
  test('validates constructor options and max setter without mutating state', () => {
    expect(() => new ConcurrencyPool(null as unknown as { max: number })).toThrow();
    expect(() => new ConcurrencyPool([] as unknown as { max: number })).toThrow();
    for (const invalid of INVALID_MAX_VALUES) {
      expect(() => new ConcurrencyPool({ max: invalid as number })).toThrow();
    }

    const pool = new ConcurrencyPool({ max: 2 });
    expect(pool.max).toBe(2);
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);

    for (const invalid of INVALID_MAX_VALUES) {
      expect(() => {
        pool.max = invalid as number;
      }).toThrow();
      expect(pool.max).toBe(2);
    }
  });

  test('tryAcquire is one-shot idempotent and never starves queued FIFO waiters', async () => {
    const pool = new ConcurrencyPool({ max: 1 });
    const r1 = pool.tryAcquire();
    expect(r1).not.toBeNull();
    expect(pool.active).toBe(1);
    expect(pool.tryAcquire()).toBeNull();

    const order: string[] = [];
    const w1 = pool.acquire().then((rel) => {
      order.push('w1');
      return rel;
    });
    const w2 = pool.acquire().then((rel) => {
      order.push('w2');
      return rel;
    });
    expect(pool.waiting).toBe(2);
    expect(pool.tryAcquire()).toBeNull();

    // Calling release twice is a safe no-op (only wakes w1, NOT w2)
    r1!();
    r1!();
    const rel1 = await w1;
    expect(pool.active).toBe(1);
    expect(pool.waiting).toBe(1);
    expect(order).toEqual(['w1']);
    expect(pool.tryAcquire()).toBeNull();

    rel1();
    const rel2 = await w2;
    expect(pool.active).toBe(1);
    expect(pool.waiting).toBe(0);
    expect(order).toEqual(['w1', 'w2']);

    rel2();
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
  });

  test('acquire honors pre-aborted and mid-wait AbortSignal without leaking slots', async () => {
    const pool = new ConcurrencyPool({ max: 1 });
    const preAborted = new AbortController();
    preAborted.abort(new Error('already aborted'));
    await expect(pool.acquire(preAborted.signal)).rejects.toThrow('already aborted');
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);

    const holder = pool.tryAcquire()!;
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const p1 = pool.acquire(ac1.signal);
    const p2 = pool.acquire(ac2.signal);
    expect(pool.waiting).toBe(2);

    ac1.abort(new Error('cancelled-1'));
    await expect(p1).rejects.toThrow('cancelled-1');
    expect(pool.waiting).toBe(1);
    expect(pool.active).toBe(1);

    holder();
    const rel2 = await p2;
    expect(pool.active).toBe(1);
    expect(pool.waiting).toBe(0);

    // Aborting after grant has no effect and does not throw
    ac2.abort();
    rel2();
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
  });

  test('raising max wakes waiters in strict FIFO order; lowering max caps new starts only', async () => {
    const pool = new ConcurrencyPool({ max: 1 });
    const h0 = pool.tryAcquire()!;
    const order: number[] = [];
    const p1 = pool.acquire().then((rel) => {
      order.push(1);
      return rel;
    });
    const p2 = pool.acquire().then((rel) => {
      order.push(2);
      return rel;
    });
    const p3 = pool.acquire().then((rel) => {
      order.push(3);
      return rel;
    });
    expect(pool.waiting).toBe(3);

    pool.max = 3;
    const [h1, h2] = await Promise.all([p1, p2]);
    expect(order).toEqual([1, 2]);
    expect(pool.active).toBe(3);
    expect(pool.waiting).toBe(1);

    // Lowering max below active does not revoke running slots and keeps p3 waiting
    pool.max = 1;
    expect(pool.active).toBe(3);
    expect(pool.waiting).toBe(1);

    h0();
    expect(pool.active).toBe(2);
    expect(pool.waiting).toBe(1);

    h1();
    expect(pool.active).toBe(1);
    expect(pool.waiting).toBe(1);

    h2();
    const h3 = await p3;
    expect(order).toEqual([1, 2, 3]);
    expect(pool.active).toBe(1);
    expect(pool.waiting).toBe(0);

    h3();
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
  });
});

for (const mode of MODES) {
  describe(`ConcurrencyPool integration [${mode}]`, () => {
    test('rejects invalid concurrencyPool option in Worker, SandboxedWorker, and Bunqueue', async () => {
      harness = await startHarness('v7-cpool-validate', mode);
      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };
      const dir = makeScratchDir(`invalid-${mode}`);
      const procPath = writeSandboxedProcessor(dir);

      expect(
        () =>
          new Worker('v7-cpool-bad-w', async () => 1, {
            ...transport,
            autorun: false,
            concurrencyPool: { max: 2 } as unknown as ConcurrencyPool,
          })
      ).toThrow(/concurrencyPool/);

      expect(
        () =>
          new SandboxedWorker('v7-cpool-bad-sw', {
            ...transport,
            processor: procPath,
            concurrencyPool: 'bad' as unknown as ConcurrencyPool,
          })
      ).toThrow(/concurrencyPool/);

      expect(
        () =>
          new Bunqueue('v7-cpool-bad-bq', {
            ...transport,
            autorun: false,
            processor: async () => 1,
            concurrencyPool: null as unknown as ConcurrencyPool,
          })
      ).toThrow(/concurrencyPool/);
    });

    test('two Workers on different queues sharing ConcurrencyPool({ max: 2 }) never exceed 2 simultaneous active jobs', async () => {
      harness = await startHarness('v7-cpool-two-workers', mode);
      const qA = harness.queue<{ id: string }>('v7-cpool-two-a');
      const qB = harness.queue<{ id: string }>('v7-cpool-two-b');
      const pool = new ConcurrencyPool({ max: 2 });

      const errors: Error[] = [];
      let inFlight = 0;
      let peakInFlight = 0;
      let peakPoolActive = 0;

      const makeProcessor = () => async (job: { data: { id: string } }) => {
        inFlight++;
        peakInFlight = Math.max(peakInFlight, inFlight);
        peakPoolActive = Math.max(peakPoolActive, pool.active);
        expect(pool.active).toBeLessThanOrEqual(2);
        await Bun.sleep(60);
        inFlight--;
        return job.data.id;
      };

      const wA = harness.worker<{ id: string }, string>(qA.name, makeProcessor(), {
        concurrency: 4,
        drainDelay: 20,
        concurrencyPool: pool,
      });
      const wB = harness.worker<{ id: string }, string>(qB.name, makeProcessor(), {
        concurrency: 4,
        drainDelay: 20,
        concurrencyPool: pool,
      });
      wA.on('error', (err) => errors.push(err));
      wB.on('error', (err) => errors.push(err));
      await Promise.all([wA.waitUntilReady(), wB.waitUntilReady()]);

      const jobsA = await Promise.all([1, 2, 3, 4].map((i) => qA.add('a', { id: `a-${i}` })));
      const jobsB = await Promise.all([1, 2, 3, 4].map((i) => qB.add('b', { id: `b-${i}` })));

      for (const j of jobsA) await waitForState(qA, j.id, 'completed', 10_000);
      for (const j of jobsB) await waitForState(qB, j.id, 'completed', 10_000);

      await waitUntil(() => pool.active === 0 && pool.waiting === 0, 'pool idle', 5_000);
      expect(peakInFlight).toBe(2);
      expect(peakPoolActive).toBeLessThanOrEqual(2);
      expect(errors).toEqual([]);
    }, 20_000);

    test('pre-pull broker invariant: jobs stay waiting in broker while pool is full so independent worker can pull them', async () => {
      harness = await startHarness('v7-cpool-prepull', mode);
      const qA = harness.queue<{ seq: number }>('v7-cpool-prepull-a');
      const qB = harness.queue<{ seq: number }>('v7-cpool-prepull-b');
      const pool = new ConcurrencyPool({ max: 1 });

      const gateA = Promise.withResolvers<void>();
      let aActive = false;
      const bProcessedByPooled: number[] = [];
      const bProcessedByIndependent: number[] = [];
      const errors: Error[] = [];

      const wA = harness.worker<{ seq: number }, number>(
        qA.name,
        async (job) => {
          aActive = true;
          await gateA.promise;
          return job.data.seq;
        },
        { concurrency: 1, drainDelay: 20, concurrencyPool: pool }
      );
      const wB = harness.worker<{ seq: number }, number>(
        qB.name,
        async (job) => {
          bProcessedByPooled.push(job.data.seq);
          return job.data.seq;
        },
        { concurrency: 1, drainDelay: 20, autorun: false, concurrencyPool: pool }
      );
      wA.on('error', (err) => errors.push(err));
      wB.on('error', (err) => errors.push(err));
      await wA.waitUntilReady();

      const jobA = await qA.add('a1', { seq: 1 });
      await waitUntil(() => aActive && pool.active === 1, 'Worker A holding sole pool slot', 5_000);

      // Enqueue jobs in Queue B and start pooled Worker B while pool is full
      const jobB1 = await qB.add('b1', { seq: 1 });
      const jobB2 = await qB.add('b2', { seq: 2 });
      wB.run();
      await waitUntil(() => pool.waiting === 1, 'Worker B waiting on pool', 5_000);
      await Bun.sleep(100);

      // CRITICAL INVARIANT: Queue B jobs MUST still be waiting in broker (NOT pulled/active!)
      const countsB = await qB.getJobCountsAsync();
      expect(countsB.waiting).toBe(2);
      expect(countsB.active).toBe(0);
      expect(await qB.getJobState(jobB1.id)).toBe('waiting');
      expect(await qB.getJobState(jobB2.id)).toBe('waiting');
      expect(bProcessedByPooled).toEqual([]);

      // Independent Worker C (no concurrencyPool) immediately pulls and completes Queue B jobs
      const wC = harness.worker<{ seq: number }, number>(
        qB.name,
        async (job) => {
          bProcessedByIndependent.push(job.data.seq);
          return job.data.seq;
        },
        { concurrency: 2, drainDelay: 20 }
      );
      wC.on('error', (err) => errors.push(err));
      await wC.waitUntilReady();

      await waitForState(qB, jobB1.id, 'completed', 5_000);
      await waitForState(qB, jobB2.id, 'completed', 5_000);
      expect(bProcessedByIndependent.sort()).toEqual([1, 2]);
      expect(bProcessedByPooled).toEqual([]);
      expect(pool.active).toBe(1);
      expect(pool.waiting).toBe(1);

      // Release Worker A -> Worker B wakes, sees empty Queue B, releases slot cleanly
      gateA.resolve();
      await waitForState(qA, jobA.id, 'completed', 5_000);
      await waitUntil(() => pool.active === 0 && pool.waiting === 0, 'pool returns to idle', 5_000);
      expect(errors).toEqual([]);
    }, 20_000);

    test('FIFO fairness across 3 contending queues with accurate pool.waiting counts', async () => {
      harness = await startHarness('v7-cpool-fifo', mode);
      const q0 = harness.queue<{ id: string }>('v7-cpool-fifo-0');
      const q1 = harness.queue<{ id: string }>('v7-cpool-fifo-1');
      const q2 = harness.queue<{ id: string }>('v7-cpool-fifo-2');
      const q3 = harness.queue<{ id: string }>('v7-cpool-fifo-3');
      const pool = new ConcurrencyPool({ max: 1 });

      const gates = [
        Promise.withResolvers<void>(),
        Promise.withResolvers<void>(),
        Promise.withResolvers<void>(),
        Promise.withResolvers<void>(),
      ];
      const startOrder: number[] = [];
      const errors: Error[] = [];

      const makeWorker = (queueName: string, idx: number, autorun: boolean) => {
        const w = harness!.worker<{ id: string }, number>(
          queueName,
          async () => {
            startOrder.push(idx);
            await gates[idx].promise;
            return idx;
          },
          { concurrency: 1, drainDelay: 20, autorun, concurrencyPool: pool }
        );
        w.on('error', (err) => errors.push(err));
        return w;
      };

      const w0 = makeWorker(q0.name, 0, true);
      const w1 = makeWorker(q1.name, 1, false);
      const w2 = makeWorker(q2.name, 2, false);
      const w3 = makeWorker(q3.name, 3, false);
      await w0.waitUntilReady();

      const j0 = await q0.add('j0', { id: '0' });
      const j0Second = await q0.add('j0-second', { id: '0b' });
      const j1 = await q1.add('j1', { id: '1' });
      const j2 = await q2.add('j2', { id: '2' });
      const j3 = await q3.add('j3', { id: '3' });

      await waitUntil(() => startOrder.length === 1 && pool.active === 1, 'w0 active', 5_000);

      // Register contending workers strictly in order 1 -> 2 -> 3
      w1.run();
      await waitUntil(() => pool.waiting === 1, 'pool.waiting === 1', 5_000);
      w2.run();
      await waitUntil(() => pool.waiting === 2, 'pool.waiting === 2', 5_000);
      w3.run();
      await waitUntil(() => pool.waiting === 3, 'pool.waiting === 3', 5_000);

      // Releasing w0 wakes w1 first; w0 itself re-queues at the tail (behind w2, w3) for j0Second!
      gates[0].resolve();
      await waitUntil(() => startOrder.length === 2, 'w1 started next', 5_000);
      expect(startOrder).toEqual([0, 1]);
      await waitUntil(() => pool.waiting === 3, 'w0 re-queued behind w2 and w3', 5_000);

      // Pause each worker once it finishes its single job to observe pool.waiting stepping down
      w1.pause();
      gates[1].resolve();
      await waitUntil(() => startOrder.length === 3, 'w2 started next', 5_000);
      expect(startOrder).toEqual([0, 1, 2]);
      expect(pool.waiting).toBe(2);

      w2.pause();
      gates[2].resolve();
      await waitUntil(() => startOrder.length === 4, 'w3 started next', 5_000);
      expect(startOrder).toEqual([0, 1, 2, 3]);
      expect(pool.waiting).toBe(1);

      // Now w3 finishes -> w0 (which re-queued at tail) runs j0Second last!
      w3.pause();
      gates[3].resolve();
      await waitUntil(
        () => startOrder.length === 5,
        'w0 second job ran strictly after w1,w2,w3',
        5_000
      );
      expect(startOrder).toEqual([0, 1, 2, 3, 0]);
      expect(pool.waiting).toBe(0);

      await Promise.all([
        waitForState(q0, j0.id, 'completed', 5_000),
        waitForState(q0, j0Second.id, 'completed', 5_000),
        waitForState(q1, j1.id, 'completed', 5_000),
        waitForState(q2, j2.id, 'completed', 5_000),
        waitForState(q3, j3.id, 'completed', 5_000),
      ]);
      await waitUntil(() => pool.active === 0 && pool.waiting === 0, 'pool idle after FIFO', 5_000);
      expect(errors).toEqual([]);
    }, 20_000);

    test('dynamic pool.max raise wakes waiters immediately and lowering does not abort running jobs', async () => {
      harness = await startHarness('v7-cpool-dynamic', mode);
      const queues = [0, 1, 2, 3].map((i) => harness!.queue<{ wave: number }>(`v7-cpool-dyn-${i}`));
      const pool = new ConcurrencyPool({ max: 1 });

      const wave1Gate = Promise.withResolvers<void>();
      let wave1Active = 0;
      let wave2Active = 0;
      let wave2Peak = 0;
      const errors: Error[] = [];

      const workers = queues.map((q, idx) => {
        const w = harness!.worker<{ wave: number }, number>(
          q.name,
          async (job) => {
            if (job.data.wave === 1) {
              wave1Active++;
              await wave1Gate.promise;
              wave1Active--;
              return idx;
            }
            wave2Active++;
            wave2Peak = Math.max(wave2Peak, wave2Active);
            await Bun.sleep(60);
            wave2Active--;
            return idx;
          },
          { concurrency: 1, drainDelay: 3_000, autorun: idx === 0, concurrencyPool: pool }
        );
        w.on('error', (err) => errors.push(err));
        return w;
      });
      await workers[0].waitUntilReady();

      const wave1Jobs = await Promise.all(queues.map((q) => q.add('w1', { wave: 1 })));
      await waitUntil(() => wave1Active === 1 && pool.active === 1, 'w0 holding slot', 5_000);

      for (let i = 1; i < workers.length; i++) {
        workers[i].run();
        await waitUntil(() => pool.waiting === i, `waiting=${i}`, 5_000);
      }

      // Raise pool.max = 4 -> immediately wakes all 3 waiting workers (<1s despite 3s drainDelay)
      const raisedAt = performance.now();
      pool.max = 4;
      await waitUntil(
        () => wave1Active === 4 && pool.active === 4 && pool.waiting === 0,
        'all 4 active after pool.max = 4',
        5_000
      );
      expect(performance.now() - raisedAt).toBeLessThan(1_000);

      // Lower pool.max = 1 while 4 jobs are active -> does NOT abort running jobs
      pool.max = 1;
      expect(pool.max).toBe(1);
      expect(wave1Active).toBe(4);
      expect(pool.active).toBe(4);

      wave1Gate.resolve();
      await Promise.all(wave1Jobs.map((j, i) => waitForState(queues[i], j.id, 'completed', 5_000)));
      await waitUntil(() => pool.active === 0 && pool.waiting === 0, 'wave1 drained', 5_000);

      // Close and recreate workers with fast drainDelay for wave 2 at pool.max = 1
      await Promise.all(workers.map((w) => w.close()));
      const wave2Workers = queues.map((q, idx) => {
        const w = harness!.worker<{ wave: number }, number>(
          q.name,
          async () => {
            wave2Active++;
            wave2Peak = Math.max(wave2Peak, wave2Active);
            await Bun.sleep(50);
            wave2Active--;
            return idx;
          },
          { concurrency: 1, drainDelay: 15, concurrencyPool: pool }
        );
        w.on('error', (err) => errors.push(err));
        return w;
      });
      await Promise.all(wave2Workers.map((w) => w.waitUntilReady()));

      const wave2Jobs = await Promise.all(queues.map((q) => q.add('w2', { wave: 2 })));
      await Promise.all(
        wave2Jobs.map((j, i) => waitForState(queues[i], j.id, 'completed', 10_000))
      );
      expect(wave2Peak).toBe(1);
      await waitUntil(() => pool.active === 0 && pool.waiting === 0, 'wave2 idle', 5_000);
      expect(errors).toEqual([]);
    }, 25_000);

    test('native batch: { size: 4 } consumes exactly 1 pool slot', async () => {
      harness = await startHarness('v7-cpool-batch', mode);
      const qBatch = harness.queue<{ n: number }>('v7-cpool-batch-q');
      const qScalar = harness.queue<{ n: number }>('v7-cpool-scalar-q');
      const pool = new ConcurrencyPool({ max: 2 });

      const batchGate = Promise.withResolvers<void>();
      const scalarGate = Promise.withResolvers<void>();
      let batchStarted = false;
      let batchSizeObserved = 0;
      let poolActiveAtBatchStart = -1;
      let scalarStarted = false;
      const errors: Error[] = [];

      const batchWorker = harness.worker<{ n: number }, number>(
        qBatch.name,
        async (job) => {
          const members = job.getBatch();
          batchSizeObserved = members.length;
          if (!batchStarted) {
            batchStarted = true;
            poolActiveAtBatchStart = pool.active;
          }
          await batchGate.promise;
          return job.data.n;
        },
        {
          concurrency: 1,
          drainDelay: 20,
          batch: { size: 4, minSize: 4, timeout: 2_000 },
          concurrencyPool: pool,
        }
      );
      batchWorker.on('error', (err) => errors.push(err));
      await batchWorker.waitUntilReady();

      const batchJobs = await Promise.all([1, 2, 3, 4].map((n) => qBatch.add('b', { n })));
      await waitUntil(() => batchSizeObserved === 4, '4-job native batch active', 5_000);
      expect(poolActiveAtBatchStart).toBe(1);
      expect(pool.active).toBe(1);

      // Second worker sharing the same pool(max: 2) acquires the remaining 1 slot simultaneously
      const scalarWorker = harness.worker<{ n: number }, number>(
        qScalar.name,
        async (job) => {
          scalarStarted = true;
          await scalarGate.promise;
          return job.data.n;
        },
        { concurrency: 1, drainDelay: 20, concurrencyPool: pool }
      );
      scalarWorker.on('error', (err) => errors.push(err));
      await scalarWorker.waitUntilReady();

      const scalarJob = await qScalar.add('s', { n: 99 });
      await waitUntil(
        () => scalarStarted && pool.active === 2,
        'batch + scalar both active',
        5_000
      );

      batchGate.resolve();
      scalarGate.resolve();
      await Promise.all([
        ...batchJobs.map((j) => waitForState(qBatch, j.id, 'completed', 5_000)),
        waitForState(qScalar, scalarJob.id, 'completed', 5_000),
      ]);
      await waitUntil(
        () => pool.active === 0 && pool.waiting === 0,
        'pool idle after batch',
        5_000
      );
      expect(errors).toEqual([]);
    }, 20_000);

    test('manual mode (processor == null) ignores concurrencyPool', async () => {
      harness = await startHarness('v7-cpool-manual', mode);
      const q = harness.queue<{ val: string }>('v7-cpool-manual-q');
      const pool = new ConcurrencyPool({ max: 1 });
      const hold = pool.tryAcquire()!;
      expect(pool.active).toBe(1);

      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };
      const manualWorker = new Worker<{ val: string }, string>(q.name, null, {
        ...transport,
        concurrencyPool: pool,
      });
      directWorkers.push(manualWorker as Worker<unknown, unknown>);

      await q.add('m1', { val: 'ok' });
      const pulled = await manualWorker.getNextJob();
      expect(pulled).toBeDefined();
      expect(pulled?.data.val).toBe('ok');
      expect(pool.active).toBe(1);
      expect(pool.waiting).toBe(0);

      await manualWorker.close();
      hold();
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);
    }, 15_000);

    test('SandboxedWorker honors concurrencyPool, pre-pull invariant, pause(), stop(), and empty pulls', async () => {
      harness = await startHarness('v7-cpool-sandboxed', mode);
      const qA = harness.queue<{ label: string; gateFile?: string; holdMs?: number }>(
        'v7-cpool-sw-a'
      );
      const qB = harness.queue<{ label: string; gateFile?: string; holdMs?: number }>(
        'v7-cpool-sw-b'
      );
      const dir = makeScratchDir(`sw-${mode}`);
      const procPath = writeSandboxedProcessor(dir);
      const gateA = join(dir, 'gate-a.open');
      const pool = new ConcurrencyPool({ max: 1 });
      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      const errors: Error[] = [];
      let aEntered = false;
      let bEntered = false;

      const swA = new SandboxedWorker(qA.name, {
        ...transport,
        processor: procPath,
        concurrency: 1,
        pollInterval: 15,
        concurrencyPool: pool,
      });
      const swB = new SandboxedWorker(qB.name, {
        ...transport,
        processor: procPath,
        concurrency: 2,
        pollInterval: 15,
        concurrencyPool: pool,
      });
      sandboxWorkers.push(swA, swB);
      swA.on('error', (err) => errors.push(err));
      swB.on('error', (err) => errors.push(err));
      swA.on('progress', () => {
        aEntered = true;
      });
      swB.on('progress', () => {
        bEntered = true;
      });

      await swA.start();
      const jobA = await qA.add('a1', { label: 'a1', gateFile: gateA });
      await waitUntil(() => aEntered && pool.active === 1, 'SandboxedWorker A active', 10_000);

      const jobB = await qB.add('b1', { label: 'b1', holdMs: 20 });
      await swB.start();
      await waitUntil(() => pool.waiting === 1, 'SandboxedWorker B waiting on pool', 10_000);
      await Bun.sleep(100);
      expect(bEntered).toBe(false);
      // Pre-pull invariant: Queue B job stays waiting in broker while pool is full
      expect(await qB.getJobState(jobB.id)).toBe('waiting');

      // Pause SandboxedWorker B -> aborts pool wait cleanly
      swB.pause();
      await waitUntil(() => pool.waiting === 0, 'swB wait cleared on pause', 5_000);
      expect(pool.active).toBe(1);

      // Resume SandboxedWorker B and release gate A -> B runs and completes
      swB.resume();
      await waitUntil(() => pool.waiting === 1, 'swB re-entered pool wait after resume', 5_000);
      writeFileSync(gateA, 'open', 'utf8');
      await waitForState(qA, jobA.id, 'completed', 10_000);
      await waitForState(qB, jobB.id, 'completed', 10_000);
      expect(bEntered).toBe(true);

      // Multi-concurrency SandboxedWorker cap test: 2 workers (concurrency 2 each) sharing pool(max: 2)
      const sharedPool = new ConcurrencyPool({ max: 2 });
      let swActiveCount = 0;
      let swPeakActive = 0;
      const qC = harness.queue<{ label: string; holdMs?: number }>('v7-cpool-sw-c');
      const qD = harness.queue<{ label: string; holdMs?: number }>('v7-cpool-sw-d');
      const swC = new SandboxedWorker(qC.name, {
        ...transport,
        processor: procPath,
        concurrency: 2,
        pollInterval: 15,
        concurrencyPool: sharedPool,
      });
      const swD = new SandboxedWorker(qD.name, {
        ...transport,
        processor: procPath,
        concurrency: 2,
        pollInterval: 15,
        concurrencyPool: sharedPool,
      });
      sandboxWorkers.push(swC, swD);
      for (const sw of [swC, swD]) {
        sw.on('error', (err) => errors.push(err));
        sw.on('active', () => {
          swActiveCount++;
          swPeakActive = Math.max(swPeakActive, swActiveCount);
          expect(sharedPool.active).toBeLessThanOrEqual(2);
        });
        sw.on('completed', () => {
          swActiveCount--;
        });
      }
      await Promise.all([swC.start(), swD.start()]);
      const jobsC = await Promise.all(
        [1, 2, 3].map((i) => qC.add('c', { label: `c${i}`, holdMs: 50 }))
      );
      const jobsD = await Promise.all(
        [1, 2, 3].map((i) => qD.add('d', { label: `d${i}`, holdMs: 50 }))
      );
      await Promise.all([
        ...jobsC.map((j) => waitForState(qC, j.id, 'completed', 10_000)),
        ...jobsD.map((j) => waitForState(qD, j.id, 'completed', 10_000)),
      ]);
      expect(swPeakActive).toBeLessThanOrEqual(2);
      await Promise.all([swC.stop(), swD.stop()]);
      expect(sharedPool.active).toBe(0);
      expect(sharedPool.waiting).toBe(0);

      // Empty pulls leave pool clean; stop returns active=0, waiting=0
      await swA.stop();
      await swB.stop();
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);
      expect(errors).toEqual([]);
    }, 30_000);

    test('Bunqueue honors concurrencyPool across two instances', async () => {
      harness = await startHarness('v7-cpool-bunqueue', mode);
      const pool = new ConcurrencyPool({ max: 1 });
      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      let inFlight = 0;
      let peakInFlight = 0;
      const done: string[] = [];

      const bqA = new Bunqueue<{ id: string }, string>(`v7-cpool-bq-a-${mode}`, {
        ...transport,
        concurrency: 2,
        concurrencyPool: pool,
        processor: async (job) => {
          inFlight++;
          peakInFlight = Math.max(peakInFlight, inFlight);
          await Bun.sleep(50);
          inFlight--;
          done.push(job.data.id);
          return job.data.id;
        },
      });
      const bqB = new Bunqueue<{ id: string }, string>(`v7-cpool-bq-b-${mode}`, {
        ...transport,
        concurrency: 2,
        concurrencyPool: pool,
        processor: async (job) => {
          inFlight++;
          peakInFlight = Math.max(peakInFlight, inFlight);
          await Bun.sleep(50);
          inFlight--;
          done.push(job.data.id);
          return job.data.id;
        },
      });
      bunqueues.push(bqA, bqB);
      await Promise.all([bqA.worker.waitUntilReady(), bqB.worker.waitUntilReady()]);

      await Promise.all([
        bqA.add('a1', { id: 'a1' }),
        bqA.add('a2', { id: 'a2' }),
        bqB.add('b1', { id: 'b1' }),
        bqB.add('b2', { id: 'b2' }),
      ]);

      await waitUntil(() => done.length === 4, 'all 4 Bunqueue jobs completed', 10_000);
      expect(peakInFlight).toBe(1);

      await Promise.all([bqA.close(), bqB.close()]);
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);
    }, 20_000);

    test('pause(), close(), close(true), and empty pulls return pool.active === 0 and pool.waiting === 0 with zero error events', async () => {
      harness = await startHarness('v7-cpool-cleanup', mode);
      const qA = harness.queue<{ n: number }>('v7-cpool-cl-a');
      const qB = harness.queue<{ n: number }>('v7-cpool-cl-b');
      const qEmpty = harness.queue<{ n: number }>('v7-cpool-cl-empty');
      const pool = new ConcurrencyPool({ max: 1 });
      const errors: Error[] = [];

      // Empty queue pulls must never leak pool slots
      const wEmpty = harness.worker<{ n: number }, number>(qEmpty.name, async (j) => j.data.n, {
        concurrency: 2,
        drainDelay: 15,
        concurrencyPool: pool,
      });
      wEmpty.on('error', (err) => errors.push(err));
      await wEmpty.waitUntilReady();
      await Bun.sleep(80);
      await wEmpty.close();
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);

      // Waiting worker paused -> pool.waiting returns to 0 immediately; resumed -> completes
      const gate = Promise.withResolvers<void>();
      let aRunning = false;
      const wA = harness.worker<{ n: number }, number>(
        qA.name,
        async (j) => {
          aRunning = true;
          await gate.promise;
          return j.data.n;
        },
        { concurrency: 1, drainDelay: 15, concurrencyPool: pool }
      );
      const wB = harness.worker<{ n: number }, number>(qB.name, async (j) => j.data.n, {
        concurrency: 1,
        drainDelay: 15,
        autorun: false,
        concurrencyPool: pool,
      });
      wA.on('error', (err) => errors.push(err));
      wB.on('error', (err) => errors.push(err));
      await wA.waitUntilReady();

      const jobA = await qA.add('a', { n: 1 });
      await waitUntil(() => aRunning && pool.active === 1, 'wA active', 5_000);

      const jobB = await qB.add('b', { n: 2 });
      wB.run();
      await waitUntil(() => pool.waiting === 1, 'wB waiting', 5_000);

      wB.pause();
      expect(pool.waiting).toBe(0);
      expect(pool.active).toBe(1);

      wB.resume();
      await waitUntil(() => pool.waiting === 1, 'wB waiting again after resume', 5_000);

      // Force close active wA + close waiting wB -> both leave active=0 and waiting=0
      await wB.close();
      expect(pool.waiting).toBe(0);
      await wA.close(true);
      gate.resolve();
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);
      expect(errors).toEqual([]);
      // Ensure queued jobB is still cleanly waiting in broker
      expect(await qB.getJobState(jobB.id)).toBe('waiting');
      expect(jobA.id).toBeDefined();
    }, 20_000);

    test('native batch with groupAffinity: true resets affinity and deadline on pause() so resume() processes a different group', async () => {
      harness = await startHarness('v7-cpool-batch-affinity-pause', mode);
      const q = harness.queue<{ label: string }>('v7-cpool-aff-q');
      const pool = new ConcurrencyPool({ max: 1 });
      const errors: Error[] = [];
      const processedBatches: string[][] = [];

      const worker = harness.worker<{ label: string }, string[]>(
        q.name,
        async (job) => {
          const labels = job.getBatch().map((member) => member.data.label);
          processedBatches.push(labels);
          return labels;
        },
        {
          concurrency: 1,
          drainDelay: 20,
          batch: { size: 3, minSize: 3, timeout: 500, groupAffinity: true },
          concurrencyPool: pool,
        }
      );
      worker.on('error', (err) => errors.push(err));
      await worker.waitUntilReady();

      // Pull a single ungrouped job into an incomplete client-side affinity batch (batchAffinity = null, 1 < minSize: 3)
      const jobPlain = await q.add('u1', { label: 'u1' });
      await waitUntil(
        async () => pool.active === 1 && (await q.getJobState(jobPlain.id)) === 'active',
        'partial ungrouped affinity batch holding pool lease',
        5_000
      );
      expect(processedBatches).toEqual([]);

      // Pause mid-partial-batch -> must release lease, return jobPlain, and clear batchAffinity/deadline
      worker.pause();
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);
      await waitForState(q, jobPlain.id, 'waiting', 5_000);
      await q.remove(jobPlain.id);

      // Enqueue a full batch of a grouped lane and resume -> must not livelock on stale affinity=null
      const jobsB = await Promise.all(
        ['b1', 'b2', 'b3'].map((label) => q.add(label, { label }, { group: { id: 'group-b' } }))
      );
      worker.resume();
      for (const j of jobsB) {
        await waitForState(q, j.id, 'completed', 5_000);
      }
      await waitUntil(
        () => pool.active === 0 && pool.waiting === 0,
        'pool idle after resume',
        5_000
      );
      expect(processedBatches).toHaveLength(1);
      expect(processedBatches[0].sort()).toEqual(['b1', 'b2', 'b3']);
      expect(errors).toEqual([]);
    }, 20_000);

    test('superseded redelivered job ID releases all leases synchronously on close(true)', async () => {
      harness = await startHarness('v7-cpool-redeliver', mode, FAST_STALL_SWEEP);
      const q = harness.queue<{ n: number }>('v7-cpool-redeliver-q');
      const pool = new ConcurrencyPool({ max: 2 });
      const gate1 = Promise.withResolvers<void>();
      const gate2 = Promise.withResolvers<void>();
      let calls = 0;

      const worker = harness.worker<{ n: number }, number>(
        q.name,
        async (job) => {
          const attempt = ++calls;
          if (attempt === 1) await gate1.promise;
          else await gate2.promise;
          return job.data.n;
        },
        {
          concurrency: 2,
          lockDuration: 80,
          skipLockRenewal: true,
          drainDelay: 15,
          maxStalledCount: 3,
          concurrencyPool: pool,
        }
      );
      await worker.waitUntilReady();

      await q.add('stall-me', { n: 1 });
      // Wait for delivery 1 to stall and the same job ID to be redelivered (overwriting currentDeliveries)
      await waitUntil(
        () => calls === 2 && pool.active === 2,
        'same job redelivered while first attempt still active',
        8_000
      );

      // Force close MUST release both the superseded delivery 1 lease and delivery 2 lease synchronously
      await worker.close(true);
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);

      // Settling abandoned attempts afterward must not corrupt pool counters
      gate1.resolve();
      gate2.resolve();
      await Bun.sleep(50);
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);
    }, 20_000);

    test('pooled Worker with pollTimeout > 0 validates drainDelay and uses drainDelay instead of 10ms spin', async () => {
      harness = await startHarness('v7-cpool-polltimeout', mode);
      const q = harness.queue<{ n: number }>('v7-cpool-pt-q');
      const pool = new ConcurrencyPool({ max: 1 });
      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      expect(
        () =>
          new Worker(q.name, async () => 1, {
            ...transport,
            autorun: false,
            pollTimeout: 5_000,
            drainDelay: 0,
            concurrencyPool: pool,
          })
      ).toThrow(/drainDelay/);

      let drainedOnce = false;
      let startedAt = 0;
      const worker = harness.worker<{ n: number }, number>(
        q.name,
        async (job) => {
          startedAt = performance.now();
          return job.data.n;
        },
        {
          concurrency: 1,
          pollTimeout: 5_000,
          drainDelay: 280,
          concurrencyPool: pool,
        }
      );
      worker.on('drained', () => {
        drainedOnce = true;
      });
      await worker.waitUntilReady();
      await waitUntil(() => drainedOnce, 'initial empty pull drained', 5_000);
      await Bun.sleep(20);

      // Worker is now parked on drainDelay (280ms), NOT a 10ms spin loop
      const enqueuedAt = performance.now();
      const job = await q.add('delayed-pick', { n: 42 });
      await waitForState(q, job.id, 'completed', 5_000);
      const pickupLatency = startedAt - enqueuedAt;
      expect(pickupLatency).toBeGreaterThanOrEqual(120);
      await waitUntil(
        () => pool.active === 0 && pool.waiting === 0,
        'pool idle after pickup',
        5_000
      );
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);
    }, 15_000);

    test('SandboxedWorker crash/retire while waiting on full pool and job timeout both leave pool clean', async () => {
      harness = await startHarness('v7-cpool-sw-crash-timeout', mode);
      const qHold = harness.queue<{ label: string; gateFile?: string; holdMs?: number }>(
        'v7-cpool-sw-hold'
      );
      const qCrash = harness.queue<{ label: string }>('v7-cpool-sw-crash');
      const qTimeout = harness.queue<{ label: string; holdMs?: number }>('v7-cpool-sw-timeout');
      const dir = makeScratchDir(`crash-timeout-${mode}`);
      const procPath = writeSandboxedProcessor(dir);
      const crashFile = join(dir, 'trigger-crash.flag');
      const crashProcPath = writeCrashOnSignalProcessor(dir, crashFile);
      const gateHold = join(dir, 'gate-hold.open');
      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      // 1. Thread/process crash + retire (autoRestart: false) while waiting on a full pool
      const pool = new ConcurrencyPool({ max: 1 });
      let holdEntered = false;
      const crashErrors: Error[] = [];
      const swHold = new SandboxedWorker(qHold.name, {
        ...transport,
        processor: procPath,
        concurrency: 1,
        pollInterval: 15,
        concurrencyPool: pool,
      });
      const swCrash = new SandboxedWorker(qCrash.name, {
        ...transport,
        processor: crashProcPath,
        isolation: 'process',
        concurrency: 1,
        autoRestart: false,
        pollInterval: 15,
        concurrencyPool: pool,
      });
      sandboxWorkers.push(swHold, swCrash);
      swHold.on('progress', () => {
        holdEntered = true;
      });
      swCrash.on('error', (err) => crashErrors.push(err));

      await swHold.start();
      const holdJob = await qHold.add('hold', { label: 'hold', gateFile: gateHold });
      await waitUntil(() => holdEntered && pool.active === 1, 'swHold active', 10_000);

      await swCrash.start();
      await waitUntil(() => pool.waiting === 1, 'swCrash waiting on full pool', 10_000);

      // Crash the idle child process -> slot retires -> pool wait MUST abort immediately!
      writeFileSync(crashFile, 'boom', 'utf8');
      await waitUntil(
        () => pool.waiting === 0 && !swCrash.isRunning(),
        'swCrash retired and released wait',
        10_000
      );
      expect(pool.active).toBe(1);
      expect(crashErrors.length).toBeGreaterThanOrEqual(1);

      writeFileSync(gateHold, 'open', 'utf8');
      await waitForState(qHold, holdJob.id, 'completed', 10_000);
      await swHold.stop();
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);

      // 2. SandboxedWorker job timeout with autoRestart: false releases lease and retires cleanly
      const timeoutPool = new ConcurrencyPool({ max: 1 });
      const swTimeout = new SandboxedWorker(qTimeout.name, {
        ...transport,
        processor: procPath,
        concurrency: 1,
        timeout: 150,
        autoRestart: false,
        pollInterval: 15,
        concurrencyPool: timeoutPool,
      });
      sandboxWorkers.push(swTimeout);
      const timeoutFailed: string[] = [];
      swTimeout.on('error', () => undefined);
      swTimeout.on('failed', (_job, err) => timeoutFailed.push(err.message));
      await swTimeout.start();

      const timedOutJob = await qTimeout.add(
        'slow',
        { label: 'slow', holdMs: 5_000 },
        { attempts: 1 }
      );
      await waitForState(qTimeout, timedOutJob.id, 'failed', 10_000);
      await waitUntil(
        () => timeoutPool.active === 0 && timeoutPool.waiting === 0 && !swTimeout.isRunning(),
        'swTimeout released pool lease after timeout retirement',
        10_000
      );
      expect(timeoutFailed).toHaveLength(1);
      expect(timeoutFailed[0]).toMatch(/timed out/);
      expect(timeoutPool.active).toBe(0);
      expect(timeoutPool.waiting).toBe(0);
    }, 30_000);

    if (mode === 'tcp') {
      test('TCP Worker.close() and close(true) mid-pull return pool.active === 0 and pool.waiting === 0 synchronously', async () => {
        // Silent TCP blackhole listener accepts the connection and never replies,
        // holding pullTcp genuinely in-flight past _doClose()'s 100ms sleep.
        const blackhole = Bun.listen({
          hostname: '127.0.0.1',
          port: 0,
          socket: { data() {} },
        });
        try {
          for (const force of [true, false]) {
            const pool = new ConcurrencyPool({ max: 4 });
            const w = new Worker<{ n: number }, number>(
              'v7-cpool-tcp-midpull',
              async (j) => j.data.n,
              {
                embedded: false,
                connection: {
                  host: '127.0.0.1',
                  port: blackhole.port,
                  connectTimeout: 5_000,
                  commandTimeout: 10_000,
                  autoReconnect: false,
                  maxReconnectAttempts: 0,
                },
                concurrency: 4,
                drainDelay: 20,
                skipStalledCheck: true,
                concurrencyPool: pool,
              }
            );
            directWorkers.push(w);
            w.on('error', () => undefined);

            await waitUntil(
              () => pool.active === 4,
              `force=${force} pullTcp holding 4 leases`,
              5_000
            );
            // Prove pullTcp stays genuinely in-flight past _doClose()'s 100ms window
            await Bun.sleep(150);
            expect(pool.active).toBe(4);

            await w.close(force);
            // Must be 0 synchronously right after close() resolves (no waitUntil!)
            expect(pool.active).toBe(0);
            expect(pool.waiting).toBe(0);
          }
        } finally {
          blackhole.stop(true);
        }
      }, 20_000);

      test('TCP pull errors release pool leases immediately with pool.active === 0 and pool.waiting === 0', async () => {
        // Real TCP worker pointed at an ephemeral closed port so real pullTcp fails
        const probe = Bun.listen({
          hostname: '127.0.0.1',
          port: 0,
          socket: { data() {} },
        });
        const closedPort = probe.port;
        probe.stop(true);

        const pool = new ConcurrencyPool({ max: 1 });
        const pullErrors: Error[] = [];
        const w = new Worker('v7-cpool-pull-err', async () => 1, {
          embedded: false,
          connection: {
            host: '127.0.0.1',
            port: closedPort,
            connectTimeout: 250,
            commandTimeout: 300,
            maxReconnectAttempts: 0,
            autoReconnect: false,
          },
          concurrency: 1,
          drainDelay: 20,
          skipStalledCheck: true,
          concurrencyPool: pool,
        });
        directWorkers.push(w as Worker<unknown, unknown>);
        w.on('error', (err) => pullErrors.push(err));

        await waitUntil(() => pullErrors.length >= 1, 'real TCP pull error observed', 5_000);
        await waitUntil(
          () => pool.active === 0 && pool.waiting === 0,
          'pool clean after pull error',
          5_000
        );

        await w.close(true);
        expect(pool.active).toBe(0);
        expect(pool.waiting).toBe(0);
      }, 15_000);
    }
  });
}
