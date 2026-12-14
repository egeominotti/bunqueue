/**
 * BullMQ v7 Native Parity — Task 4:
 * - `Worker.groupConcurrency` getter & setter (Embedded + TCP)
 * - `SandboxedWorker.groupConcurrency` getter & setter (Embedded + TCP)
 * - Input validation, caller option immutability, live scale-up wake-up, and live scale-down capping
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SandboxedWorker, Worker } from '../src/client';
import {
  type CoreE2eHarness,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
} from './docs-guide-support';

interface SandboxedJobData {
  wave: number;
  seq: number;
  gateFile?: string;
  holdMs?: number;
}

interface SandboxedJobResult {
  wave: number;
  seq: number;
  startedAt: number;
  finishedAt: number;
}

const INVALID_VALUES: readonly unknown[] = [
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
const sandboxWorkers: SandboxedWorker[] = [];
const directWorkers: Worker<unknown, unknown>[] = [];

afterEach(async () => {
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
  const dir = mkdtempSync(join(tmpdir(), `bunqueue-v7-gc-${prefix}-`));
  scratchDirs.push(dir);
  return dir;
}

function writeSandboxedProcessor(dir: string): string {
  const filePath = join(dir, 'group-concurrency-processor.ts');
  writeFileSync(
    filePath,
    `import { existsSync } from 'node:fs';
export default async (job: {
  id: string;
  data: { wave: number; seq: number; gateFile?: string; holdMs?: number };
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
  const finishedAt = Date.now();
  return {
    wave: job.data.wave,
    seq: job.data.seq,
    startedAt,
    finishedAt,
  };
};
`,
    'utf8'
  );
  return filePath;
}

for (const mode of MODES) {
  describe(`Worker.groupConcurrency [${mode}]`, () => {
    test('returns undefined and rejects mutation when constructed without group.concurrency', async () => {
      harness = await startHarness('v7-worker-gc-unset', mode);
      const queue = harness.queue<{ n: number }>('v7-worker-gc-unset-q');
      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      const noGroupWorker = new Worker<{ n: number }, number>(queue.name, async (j) => j.data.n, {
        ...transport,
        autorun: false,
      });
      directWorkers.push(noGroupWorker as Worker<unknown, unknown>);

      expect(noGroupWorker.groupConcurrency).toBeUndefined();
      expect(() => {
        noGroupWorker.groupConcurrency = 2;
      }).toThrow(/group\.concurrency/);
      expect(noGroupWorker.groupConcurrency).toBeUndefined();

      const limitOnlyGroup = { limit: { max: 5, duration: 1_000 } };
      const limitOnlyWorker = new Worker<{ n: number }, number>(queue.name, async (j) => j.data.n, {
        ...transport,
        autorun: false,
        group: limitOnlyGroup,
      });
      directWorkers.push(limitOnlyWorker as Worker<unknown, unknown>);

      expect(limitOnlyWorker.groupConcurrency).toBeUndefined();
      expect(() => {
        limitOnlyWorker.groupConcurrency = 2;
      }).toThrow(/group\.concurrency/);
      expect(limitOnlyWorker.groupConcurrency).toBeUndefined();
      expect(limitOnlyWorker.opts.group?.limit).toEqual({ max: 5, duration: 1_000 });
    });

    test('validates inputs without mutating state or caller options', async () => {
      harness = await startHarness('v7-worker-gc-validate', mode);
      const queue = harness.queue<{ n: number }>('v7-worker-gc-validate-q');
      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      const callerGroup = { concurrency: 1, limit: { max: 50, duration: 1_000 } };
      const worker = new Worker<{ n: number }, number>(queue.name, async (j) => j.data.n, {
        ...transport,
        autorun: false,
        group: callerGroup,
      });
      directWorkers.push(worker as Worker<unknown, unknown>);

      expect(worker.groupConcurrency).toBe(1);

      for (const invalid of INVALID_VALUES) {
        expect(() => {
          worker.groupConcurrency = invalid as number;
        }).toThrow(/groupConcurrency/);
        expect(worker.groupConcurrency).toBe(1);
      }

      worker.groupConcurrency = 3;
      expect(worker.groupConcurrency).toBe(3);
      expect(worker.opts.group?.limit).toEqual({ max: 50, duration: 1_000 });

      // Caller's input object is untouched and external mutations do not leak in
      expect(callerGroup.concurrency).toBe(1);
      callerGroup.concurrency = 99;
      expect(worker.groupConcurrency).toBe(3);
    });

    test('live-scales group concurrency up immediately and caps subsequent waves when lowered', async () => {
      harness = await startHarness('v7-worker-gc-live', mode);
      const queue = harness.queue<{ wave: number; seq: number }>('v7-worker-gc-live-q');

      const wave1Gate = Promise.withResolvers<void>();
      const errors: Error[] = [];
      let watchDrained = false;
      let drainedDuringScaleUp = 0;
      let wave1Active = 0;
      let wave1Max = 0;
      let wave2Active = 0;
      let wave2Max = 0;

      const worker = harness.worker<{ wave: number; seq: number }, number>(
        queue.name,
        async (job) => {
          if (job.data.wave === 1) {
            wave1Active++;
            wave1Max = Math.max(wave1Max, wave1Active);
            await wave1Gate.promise;
            wave1Active--;
            return job.data.seq;
          }
          wave2Active++;
          wave2Max = Math.max(wave2Max, wave2Active);
          await Bun.sleep(60);
          wave2Active--;
          return job.data.seq;
        },
        {
          concurrency: 4,
          batchSize: 4,
          drainDelay: 3_000,
          group: { concurrency: 1 },
        }
      );
      worker.on('error', (err) => errors.push(err));
      worker.on('drained', () => {
        if (watchDrained) drainedDuringScaleUp++;
      });
      await worker.waitUntilReady();

      // Wave 1: 4 jobs in the same group with initial groupConcurrency = 1
      const wave1Jobs = await Promise.all(
        [1, 2, 3, 4].map((seq) => queue.add('w1', { wave: 1, seq }, { group: { id: 'tenant-a' } }))
      );

      await waitUntil(() => wave1Active === 1, 'initial single active job', 5_000);
      await Bun.sleep(100);
      expect(wave1Active).toBe(1);
      expect(wave1Max).toBe(1);

      // Raise groupConcurrency to 3 while parked on 3,000ms drainDelay -> wakes immediately (<1,000ms)
      watchDrained = true;
      const raisedAt = performance.now();
      worker.groupConcurrency = 3;
      expect(worker.groupConcurrency).toBe(3);
      await waitUntil(() => wave1Active === 3, '3 concurrent jobs in group', 5_000);
      const wakeMs = performance.now() - raisedAt;
      watchDrained = false;
      expect(wakeMs).toBeLessThan(1_000);
      expect(drainedDuringScaleUp).toBe(0);

      await Bun.sleep(100);
      expect(wave1Active).toBe(3);
      expect(wave1Max).toBe(3);

      // Release wave 1 gate so all 4 jobs finish
      wave1Gate.resolve();
      for (const j of wave1Jobs) {
        await waitForState(queue, j.id, 'completed', 10_000);
      }

      // Lower groupConcurrency back to 1 -> wave 2 never exceeds 1 concurrent job
      worker.groupConcurrency = 1;
      expect(worker.groupConcurrency).toBe(1);

      const wave2Jobs = await Promise.all(
        [1, 2, 3].map((seq) => queue.add('w2', { wave: 2, seq }, { group: { id: 'tenant-a' } }))
      );
      for (const j of wave2Jobs) {
        await waitForState(queue, j.id, 'completed', 10_000);
      }
      expect(wave2Max).toBe(1);
      expect(errors).toEqual([]);
      const finalCounts = await queue.getJobCountsAsync();
      expect(finalCounts.active).toBe(0);
      expect(finalCounts.waiting).toBe(0);
    }, 20_000);

    if (mode === 'tcp') {
      test('raising groupConcurrency during TCP pollTimeout > 0 emits zero spurious drained or error events', async () => {
        harness = await startHarness('v7-worker-gc-tcp-longpoll', 'tcp');
        const queue = harness.queue<{ seq: number }>('v7-worker-gc-tcp-lp-q');

        const gate = Promise.withResolvers<void>();
        const errors: Error[] = [];
        let drainedCount = 0;
        let active = 0;
        let maxActive = 0;

        const worker = harness.worker<{ seq: number }, number>(
          queue.name,
          async (job) => {
            active++;
            maxActive = Math.max(maxActive, active);
            await gate.promise;
            active--;
            return job.data.seq;
          },
          {
            concurrency: 4,
            batchSize: 4,
            pollTimeout: 400,
            group: { concurrency: 1 },
          }
        );
        worker.on('error', (err) => errors.push(err));
        worker.on('drained', () => drainedCount++);
        await worker.waitUntilReady();

        const jobs = await Promise.all(
          [1, 2, 3, 4].map((seq) => queue.add('lp', { seq }, { group: { id: 'tenant-lp' } }))
        );

        await waitUntil(() => active === 1, 'initial active job under TCP long-poll', 5_000);
        // Allow the saturated PULLB(count: 3, timeout: 400) to enter in-flight state
        await Bun.sleep(60);
        expect(drainedCount).toBe(0);

        worker.groupConcurrency = 3;
        expect(worker.groupConcurrency).toBe(3);

        // Must NOT emit spurious drained while the saturated PULLB is in flight or when it refreshes
        await waitUntil(() => active === 3, 'scaled up to 3 after TCP long-poll refresh', 5_000);
        expect(drainedCount).toBe(0);
        expect(maxActive).toBe(3);

        gate.resolve();
        for (const j of jobs) {
          await waitForState(queue, j.id, 'completed', 10_000);
        }
        expect(errors).toEqual([]);
        const finalCounts = await queue.getJobCountsAsync();
        expect(finalCounts.active).toBe(0);
        expect(finalCounts.waiting).toBe(0);
      }, 20_000);
    }
  });

  describe(`SandboxedWorker.groupConcurrency [${mode}]`, () => {
    test('returns undefined and rejects mutation when constructed without group.concurrency', async () => {
      harness = await startHarness('v7-sw-gc-unset', mode);
      const queue = harness.queue<SandboxedJobData>('v7-sw-gc-unset-q');
      const dir = makeScratchDir(`unset-${mode}`);
      const procPath = writeSandboxedProcessor(dir);
      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      const noGroupWorker = new SandboxedWorker(queue.name, {
        processor: procPath,
        ...transport,
      });
      sandboxWorkers.push(noGroupWorker);

      expect(noGroupWorker.groupConcurrency).toBeUndefined();
      expect(() => {
        noGroupWorker.groupConcurrency = 2;
      }).toThrow(/group\.concurrency/);
      expect(noGroupWorker.groupConcurrency).toBeUndefined();

      const limitOnlyWorker = new SandboxedWorker(queue.name, {
        processor: procPath,
        group: { limit: { max: 5, duration: 1_000 } },
        ...transport,
      });
      sandboxWorkers.push(limitOnlyWorker);

      expect(limitOnlyWorker.groupConcurrency).toBeUndefined();
      expect(() => {
        limitOnlyWorker.groupConcurrency = 2;
      }).toThrow(/group\.concurrency/);
      expect(limitOnlyWorker.groupConcurrency).toBeUndefined();
    });

    test('validates inputs without mutating state or caller options', async () => {
      harness = await startHarness('v7-sw-gc-validate', mode);
      const queue = harness.queue<SandboxedJobData>('v7-sw-gc-validate-q');
      const dir = makeScratchDir(`validate-${mode}`);
      const procPath = writeSandboxedProcessor(dir);
      const transport =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      const callerGroup = { concurrency: 1, limit: { max: 50, duration: 1_000 } };
      const sw = new SandboxedWorker(queue.name, {
        processor: procPath,
        group: callerGroup,
        ...transport,
      });
      sandboxWorkers.push(sw);

      expect(sw.groupConcurrency).toBe(1);

      for (const invalid of INVALID_VALUES) {
        expect(() => {
          sw.groupConcurrency = invalid as number;
        }).toThrow(/groupConcurrency/);
        expect(sw.groupConcurrency).toBe(1);
      }

      sw.groupConcurrency = 3;
      expect(sw.groupConcurrency).toBe(3);

      // Caller's input object is untouched and external mutations do not leak in
      expect(callerGroup.concurrency).toBe(1);
      callerGroup.concurrency = 99;
      expect(sw.groupConcurrency).toBe(3);
    });

    test('live-scales group concurrency up immediately and caps subsequent waves when lowered', async () => {
      harness = await startHarness('v7-sw-gc-live', mode);
      const queue = harness.queue<SandboxedJobData>('v7-sw-gc-live-q');
      const dir = makeScratchDir(`live-${mode}`);
      const procPath = writeSandboxedProcessor(dir);
      const gate1 = join(dir, 'gate-wave1.open');

      const sw = new SandboxedWorker<SandboxedJobData>(queue.name, {
        processor: procPath,
        concurrency: 4,
        pollInterval: 20,
        group: { concurrency: 1 },
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() }),
      });
      sandboxWorkers.push(sw);

      const errors: Error[] = [];
      let drainedDuringWave1 = 0;
      let wave1Open = true;
      const wave1Active = new Set<string>();
      const wave1Entered = new Set<string>();
      const wave1Completed = new Set<string>();
      const wave2Results: SandboxedJobResult[] = [];
      sw.on('error', (err) => errors.push(err));
      sw.on('drained', () => {
        if (wave1Open) drainedDuringWave1++;
      });
      sw.on('active', (job) => {
        if (job.data.wave === 1) wave1Active.add(job.id);
      });
      sw.on('progress', (job) => {
        if (job.data.wave === 1) wave1Entered.add(job.id);
      });
      sw.on('completed', (job, result) => {
        const res = result as SandboxedJobResult;
        if (res.wave === 1) wave1Completed.add(job.id);
        if (res.wave === 2) wave2Results.push(res);
      });

      await sw.start();

      // Wave 1: 4 jobs in the same group with initial groupConcurrency = 1
      const wave1Jobs = await Promise.all(
        [1, 2, 3, 4].map((seq) =>
          queue.add('sw-w1', { wave: 1, seq, gateFile: gate1 }, { group: { id: 'tenant-sb' } })
        )
      );

      await waitUntil(() => wave1Entered.size === 1, 'sandboxed wave1 initial job active', 10_000);
      await Bun.sleep(150);
      expect(wave1Entered.size).toBe(1);

      // Raise groupConcurrency to 3 -> interrupts the 1,000ms long-poll promptly without drained/error
      const raisedAt = performance.now();
      sw.groupConcurrency = 3;
      expect(sw.groupConcurrency).toBe(3);
      await waitUntil(
        () => wave1Active.size === 3,
        'sandboxed wave1 dispatched 3 concurrent jobs',
        10_000
      );
      const wakeMs = performance.now() - raisedAt;
      expect(wakeMs).toBeLessThan(800);
      expect(drainedDuringWave1).toBe(0);
      await waitUntil(
        () => wave1Entered.size === 3,
        'sandboxed wave1 scaled up to 3 concurrent jobs',
        10_000
      );

      await Bun.sleep(150);
      expect(wave1Entered.size).toBe(3);

      // Open wave 1 gate so all 4 jobs finish
      wave1Open = false;
      writeFileSync(gate1, 'open', 'utf8');
      for (const j of wave1Jobs) {
        await waitForState(queue, j.id, 'completed', 10_000);
      }
      await waitUntil(() => wave1Completed.size === 4, 'sandboxed wave1 all completed', 10_000);

      // Lower groupConcurrency back to 1 -> wave 2 executes strictly sequentially (no interval overlap)
      sw.groupConcurrency = 1;
      expect(sw.groupConcurrency).toBe(1);

      const wave2Jobs = await Promise.all(
        [1, 2, 3].map((seq) =>
          queue.add('sw-w2', { wave: 2, seq, holdMs: 80 }, { group: { id: 'tenant-sb' } })
        )
      );
      for (const j of wave2Jobs) {
        await waitForState(queue, j.id, 'completed', 10_000);
      }
      await waitUntil(() => wave2Results.length === 3, 'sandboxed wave2 all completed', 10_000);

      const sorted = [...wave2Results].sort((a, b) => a.startedAt - b.startedAt);
      expect(sorted[1].startedAt).toBeGreaterThanOrEqual(sorted[0].finishedAt);
      expect(sorted[2].startedAt).toBeGreaterThanOrEqual(sorted[1].finishedAt);
      expect(errors).toEqual([]);
      const finalCounts = await queue.getJobCountsAsync();
      expect(finalCounts.active).toBe(0);
      expect(finalCounts.waiting).toBe(0);
    }, 30_000);
  });
}
