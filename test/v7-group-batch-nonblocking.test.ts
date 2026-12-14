/**
 * BullMQ v7 Native Parity — Task 7:
 * Broker-side non-blocking per-group `minSize` + `timeout` batching (`groupAffinity: true`)
 * across unit validation, direct QueueManager.pullBatch, Embedded Worker, and TCP Worker.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { ConcurrencyPool } from '../src/client';
import { type GroupPullOptions, validateGroupPullOptions } from '../src/domain/types/group';
import {
  type CoreE2eHarness,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
} from './docs-guide-support';

let harness: CoreE2eHarness | null = null;
const managers: QueueManager[] = [];

afterEach(async () => {
  await closeHarness(harness);
  harness = null;
  for (const manager of managers.splice(0)) {
    manager.shutdown();
  }
});

describe('GroupBatchPullOptions validation', () => {
  test('accepts valid group.batch options and rejects invalid minSize/timeoutMs', () => {
    expect(validateGroupPullOptions({ batch: { minSize: 1, timeoutMs: 0 } })).toBeNull();
    expect(validateGroupPullOptions({ batch: { minSize: 4, timeoutMs: 500 } })).toBeNull();
    expect(
      validateGroupPullOptions({
        concurrency: 2,
        limit: { max: 10, duration: 1000 },
        batch: { minSize: 3, timeoutMs: 250 },
      })
    ).toBeNull();

    expect(validateGroupPullOptions({ batch: null })).toBe('group.batch must be an object');
    expect(validateGroupPullOptions({ batch: [] })).toBe('group.batch must be an object');
    expect(validateGroupPullOptions({ batch: 'bad' })).toBe('group.batch must be an object');

    for (const badMin of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, '4', undefined]) {
      expect(validateGroupPullOptions({ batch: { minSize: badMin, timeoutMs: 100 } })).toContain(
        'group.batch.minSize'
      );
    }

    for (const badTimeout of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, '100', undefined]) {
      expect(validateGroupPullOptions({ batch: { minSize: 2, timeoutMs: badTimeout } })).toContain(
        'group.batch.timeoutMs'
      );
    }
  });
});

describe('Broker-side GroupBatchPullOptions (direct QueueManager)', () => {
  test('skips below-minSize Group A to return Group B immediately, then wakes for Group A timeout', async () => {
    const qm = new QueueManager();
    managers.push(qm);
    const queue = `v7-gbatch-qm-${Bun.randomUUIDv7()}`;

    const aPushStart = performance.now();
    await qm.push(queue, { data: { label: 'a1' }, groupId: 'A' });
    await qm.push(queue, { data: { label: 'a2' }, groupId: 'A' });
    for (let i = 1; i <= 4; i++) {
      await qm.push(queue, { data: { label: `b${i}` }, groupId: 'B' });
    }

    const opts: GroupPullOptions = { batch: { minSize: 4, timeoutMs: 350 } };

    // First pull: Group A is at cursor (< 4) so broker skips A and returns all 4 jobs of Group B!
    const batchB = await qm.pullBatch(queue, 4, 0, undefined, opts);
    expect(batchB).toHaveLength(4);
    expect(batchB.every((j) => j.groupId === 'B')).toBe(true);
    expect(batchB.map((j) => (j.data as { label: string }).label)).toEqual([
      'b1',
      'b2',
      'b3',
      'b4',
    ]);

    // Immediate non-blocking pull: Group A still below minSize and timeout has not elapsed -> []
    const empty = await qm.pullBatch(queue, 4, 0, undefined, opts);
    expect(empty).toEqual([]);

    // Long-polling pull wakes right when Group A's 350ms timeout elapses
    const batchA = await qm.pullBatch(queue, 4, 2_000, undefined, opts);
    const elapsed = performance.now() - aPushStart;
    expect(batchA).toHaveLength(2);
    expect(batchA.every((j) => j.groupId === 'A')).toBe(true);
    expect(batchA.map((j) => (j.data as { label: string }).label)).toEqual(['a1', 'a2']);
    expect(elapsed).toBeGreaterThanOrEqual(280);
    expect(elapsed).toBeLessThan(1_500);
  });

  test('drains ungrouped jobs ahead of grouped jobs and never mixes ungrouped with grouped', async () => {
    const qm = new QueueManager();
    managers.push(qm);
    const queue = `v7-gbatch-plain-${Bun.randomUUIDv7()}`;

    for (let i = 1; i <= 4; i++) {
      await qm.push(queue, { data: { label: `b${i}` }, groupId: 'B' });
    }
    await qm.push(queue, { data: { label: 'u1' } });
    await qm.push(queue, { data: { label: 'u2' } });

    const opts: GroupPullOptions = { batch: { minSize: 4, timeoutMs: 500 } };

    // Request 4 jobs: only 2 ungrouped exist -> broker MUST return ONLY the 2 ungrouped jobs
    const plainBatch = await qm.pullBatch(queue, 4, 0, undefined, opts);
    expect(plainBatch).toHaveLength(2);
    expect(plainBatch.every((j) => j.groupId === null)).toBe(true);
    expect(plainBatch.map((j) => (j.data as { label: string }).label)).toEqual(['u1', 'u2']);

    // Next pull returns the 4 Group B jobs
    const groupBatch = await qm.pullBatch(queue, 4, 0, undefined, opts);
    expect(groupBatch).toHaveLength(4);
    expect(groupBatch.every((j) => j.groupId === 'B')).toBe(true);
  });

  test('does not count expired non-head jobs in a lane toward minSize', async () => {
    const qm = new QueueManager();
    managers.push(qm);
    const queue = `v7-gbatch-ttl-${Bun.randomUUIDv7()}`;

    await qm.push(queue, { data: { label: 'a-valid' }, groupId: 'A' });
    await qm.push(queue, { data: { label: 'a-exp1' }, groupId: 'A', ttl: 40 });
    await qm.push(queue, { data: { label: 'a-exp2' }, groupId: 'A', ttl: 40 });
    await qm.push(queue, { data: { label: 'a-exp3' }, groupId: 'A', ttl: 40 });
    for (let i = 1; i <= 4; i++) {
      await qm.push(queue, { data: { label: `b${i}` }, groupId: 'B' });
    }

    await Bun.sleep(70);

    const opts: GroupPullOptions = { batch: { minSize: 4, timeoutMs: 500 } };
    const first = await qm.pullBatch(queue, 4, 0, undefined, opts);
    expect(first).toHaveLength(4);
    expect(first.every((j) => j.groupId === 'B')).toBe(true);
  });

  test('alternates round-robin between multiple eligible groups without starving either while skipping partial Group A', async () => {
    const qm = new QueueManager();
    managers.push(qm);
    const queue = `v7-gbatch-rr-${Bun.randomUUIDv7()}`;

    await qm.push(queue, { data: { label: 'a1' }, groupId: 'A' });
    await qm.push(queue, { data: { label: 'a2' }, groupId: 'A' });
    for (let i = 1; i <= 8; i++) {
      await qm.push(queue, { data: { label: `b${i}` }, groupId: 'B' });
    }
    for (let i = 1; i <= 8; i++) {
      await qm.push(queue, { data: { label: `c${i}` }, groupId: 'C' });
    }

    const opts: GroupPullOptions = { batch: { minSize: 4, timeoutMs: 500 } };
    const groupsOrder: string[] = [];
    for (let round = 0; round < 4; round++) {
      const batch = await qm.pullBatch(queue, 4, 0, undefined, opts);
      expect(batch).toHaveLength(4);
      const uniqueGroups = new Set(batch.map((j) => j.groupId));
      expect(uniqueGroups.size).toBe(1);
      groupsOrder.push(batch[0].groupId!);
    }
    expect(groupsOrder).toEqual(['B', 'C', 'B', 'C']);
  });
});

for (const mode of MODES) {
  describe(`Worker non-blocking per-group batching (${mode})`, () => {
    test('processes ready Group B (>= minSize) immediately without head-of-line blocking by Group A (< minSize), then flushes Group A on timeout', async () => {
      harness = await startHarness('v7-gbatch-hol', mode);
      const q = harness.queue<{ label: string }>('v7-gbatch-hol-q');

      const observed: Array<{
        labels: string[];
        groups: Array<string | undefined>;
        processedAt: number;
      }> = [];

      const worker = harness.worker<{ label: string }, string[]>(
        q.name,
        async (job) => {
          const members = job.getBatch();
          const labels = members.map((m) => m.data.label);
          const groups = members.map((m) => m.gid);
          observed.push({ labels, groups, processedAt: performance.now() });
          return labels;
        },
        {
          autorun: false,
          concurrency: 1,
          drainDelay: 20,
          pollTimeout: mode === 'tcp' ? 2_000 : 0,
          batch: { size: 4, minSize: 4, timeout: 900, groupAffinity: true },
        }
      );
      await worker.waitUntilReady();

      // Push Group A (2 jobs < minSize: 4) FIRST so A sits at the head of the group rotation!
      const tA = performance.now();
      await q.add('a1', { label: 'a1' }, { group: { id: 'A' } });
      await q.add('a2', { label: 'a2' }, { group: { id: 'A' } });
      // Push Group B (4 jobs >= minSize: 4) AFTER Group A
      const bJobs = await q.addBulk(
        ['b1', 'b2', 'b3', 'b4'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'B' } },
        }))
      );
      const tRun = performance.now();
      worker.run();

      // Group B MUST complete promptly without waiting for Group A's 900ms timeout!
      for (const j of bJobs) {
        await waitForState(q, j.id, 'completed', 5_000);
      }
      expect(observed).toHaveLength(1);
      expect(observed[0].labels).toEqual(['b1', 'b2', 'b3', 'b4']);
      expect(observed[0].groups).toEqual(['B', 'B', 'B', 'B']);
      expect(observed[0].processedAt - tRun).toBeLessThan(550);
      expect(observed[0].processedAt - tA).toBeLessThan(700);

      // Group A MUST flush as a partial batch of 2 once its ~900ms timeout elapses!
      await waitUntil(() => observed.length === 2, 'Group A timeout flush', 5_000);
      expect(observed[1].labels).toEqual(['a1', 'a2']);
      expect(observed[1].groups).toEqual(['A', 'A']);
      expect(observed[1].processedAt - tA).toBeGreaterThanOrEqual(800);
      expect(observed[1].processedAt - tA).toBeLessThan(2_200);
    }, 15_000);

    test('ungrouped jobs drain ahead of grouped jobs and never mix with grouped jobs', async () => {
      harness = await startHarness('v7-gbatch-plain-worker', mode);
      const q = harness.queue<{ label: string }>('v7-gbatch-plain-q');

      const observed: Array<{ labels: string[]; groups: Array<string | undefined> }> = [];

      // Enqueue grouped jobs first, then ungrouped jobs (2 ungrouped + 4 Group B)
      const groupedJobs = await q.addBulk(
        ['b1', 'b2', 'b3', 'b4'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'B' } },
        }))
      );
      const plainJobs = await q.addBulk(
        ['u1', 'u2'].map((label) => ({ name: label, data: { label } }))
      );

      const worker = harness.worker<{ label: string }, string[]>(
        q.name,
        async (job) => {
          const members = job.getBatch();
          const labels = members.map((m) => m.data.label);
          const groups = members.map((m) => m.gid);
          observed.push({ labels, groups });
          return labels;
        },
        {
          concurrency: 1,
          drainDelay: 20,
          pollTimeout: mode === 'tcp' ? 2_000 : 0,
          batch: { size: 4, minSize: 4, timeout: 200, groupAffinity: true },
        }
      );
      await worker.waitUntilReady();

      for (const j of [...plainJobs, ...groupedJobs]) {
        await waitForState(q, j.id, 'completed', 5_000);
      }

      expect(observed).toHaveLength(2);
      // Batch 0 MUST be ungrouped-only (drained ahead of Group B, never mixed!)
      expect(observed[0].labels).toEqual(['u1', 'u2']);
      expect(observed[0].groups).toEqual([undefined, undefined]);
      // Batch 1 MUST be Group B only
      expect(observed[1].labels).toEqual(['b1', 'b2', 'b3', 'b4']);
      expect(observed[1].groups).toEqual(['B', 'B', 'B', 'B']);
    }, 15_000);

    test('delayed job in Group A starts its batch timeout at runAt (not at push time)', async () => {
      harness = await startHarness('v7-gbatch-delayed', mode);
      const q = harness.queue<{ label: string }>('v7-gbatch-delayed-q');

      const observed: Array<{ labels: string[]; elapsedMs: number }> = [];
      const pushTime = performance.now();
      const delayedJob = await q.add('da1', { label: 'da1' }, { group: { id: 'A' }, delay: 300 });

      const worker = harness.worker<{ label: string }, string[]>(
        q.name,
        async (job) => {
          const labels = job.getBatch().map((m) => m.data.label);
          observed.push({ labels, elapsedMs: performance.now() - pushTime });
          return labels;
        },
        {
          concurrency: 1,
          drainDelay: 20,
          pollTimeout: mode === 'tcp' ? 2_000 : 0,
          batch: { size: 4, minSize: 4, timeout: 350, groupAffinity: true },
        }
      );
      await worker.waitUntilReady();

      await waitForState(q, delayedJob.id, 'completed', 5_000);
      expect(observed).toHaveLength(1);
      expect(observed[0].labels).toEqual(['da1']);
      // Must wait for delay (300ms) + batch timeout (350ms) = ~650ms, NOT ~350ms from createdAt!
      expect(observed[0].elapsedMs).toBeGreaterThanOrEqual(580);
      expect(observed[0].elapsedMs).toBeLessThan(1_800);
    }, 15_000);

    test('integrates cleanly with ConcurrencyPool (1 batch = 1 slot, zero slot pinning during Group A wait, pool.active === 0 after drain)', async () => {
      harness = await startHarness('v7-gbatch-cpool', mode);
      const qMain = harness.queue<{ label: string }>('v7-gbatch-cpool-main');
      const qOther = harness.queue<{ label: string }>('v7-gbatch-cpool-other');
      const pool = new ConcurrencyPool({ max: 1 });
      const errors: Error[] = [];

      const observedMain: Array<{ labels: string[]; poolActive: number; processedAt: number }> = [];
      const observedOther: Array<{ label: string; processedAt: number }> = [];

      const batchWorker = harness.worker<{ label: string }, string[]>(
        qMain.name,
        async (job) => {
          const labels = job.getBatch().map((m) => m.data.label);
          observedMain.push({
            labels,
            poolActive: pool.active,
            processedAt: performance.now(),
          });
          return labels;
        },
        {
          autorun: false,
          concurrency: 1,
          drainDelay: 20,
          batch: { size: 4, minSize: 4, timeout: 1_000, groupAffinity: true },
          concurrencyPool: pool,
        }
      );
      batchWorker.on('error', (err) => errors.push(err));

      const otherWorker = harness.worker<{ label: string }, string>(
        qOther.name,
        async (job) => {
          observedOther.push({ label: job.data.label, processedAt: performance.now() });
          return job.data.label;
        },
        {
          autorun: false,
          concurrency: 1,
          drainDelay: 20,
          concurrencyPool: pool,
        }
      );
      otherWorker.on('error', (err) => errors.push(err));

      await Promise.all([batchWorker.waitUntilReady(), otherWorker.waitUntilReady()]);

      const tA = performance.now();
      const aJobs = await qMain.addBulk(
        ['a1', 'a2'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'A' } },
        }))
      );
      const bJobs = await qMain.addBulk(
        ['b1', 'b2', 'b3', 'b4'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'B' } },
        }))
      );
      const tRun = performance.now();
      batchWorker.run();
      otherWorker.run();

      // Group B completes promptly using 1 pool slot (without waiting for Group A's 1,000ms timeout)
      for (const j of bJobs) {
        await waitForState(qMain, j.id, 'completed', 5_000);
      }
      expect(observedMain).toHaveLength(1);
      expect(observedMain[0].labels).toEqual(['b1', 'b2', 'b3', 'b4']);
      expect(observedMain[0].poolActive).toBe(1);
      expect(observedMain[0].processedAt - tRun).toBeLessThan(550);

      // While Group A waits for its 1,000ms timeout on the broker, pool slot MUST be free for qOther!
      const tOther = performance.now();
      const otherJob = await qOther.add('o1', { label: 'o1' });
      await waitForState(qOther, otherJob.id, 'completed', 2_000);
      expect(observedOther).toHaveLength(1);
      expect(observedOther[0].processedAt - tOther).toBeLessThan(450);
      expect(observedOther[0].processedAt - tA).toBeLessThan(850);

      // Group A flushes after ~1,000ms
      for (const j of aJobs) {
        await waitForState(qMain, j.id, 'completed', 5_000);
      }
      await waitUntil(
        () => pool.active === 0 && pool.waiting === 0,
        'pool idle after all batches drain',
        5_000
      );
      expect(observedMain).toHaveLength(2);
      expect(observedMain[1].labels).toEqual(['a1', 'a2']);
      expect(observedMain[1].poolActive).toBe(1);
      expect(observedMain[1].processedAt - tA).toBeGreaterThanOrEqual(880);
      expect(pool.active).toBe(0);
      expect(pool.waiting).toBe(0);
      expect(errors).toEqual([]);
    }, 15_000);

    test('works together with tags routing and group.concurrency without head-of-line blocking or deadlock', async () => {
      harness = await startHarness('v7-gbatch-tags-conc', mode);
      const q = harness.queue<{ label: string }>('v7-gbatch-tags-q');

      const observed: Array<{
        labels: string[];
        groups: Array<string | undefined>;
        processedAt: number;
      }> = [];

      const worker = harness.worker<{ label: string }, string[]>(
        q.name,
        async (job) => {
          const members = job.getBatch();
          observed.push({
            labels: members.map((m) => m.data.label),
            groups: members.map((m) => m.gid),
            processedAt: performance.now(),
          });
          return members.map((m) => m.data.label);
        },
        {
          autorun: false,
          concurrency: 1,
          drainDelay: 20,
          pollTimeout: mode === 'tcp' ? 2_000 : 0,
          tags: ['gpu'],
          group: { concurrency: 2 },
          batch: { size: 4, minSize: 4, timeout: 900, groupAffinity: true },
        }
      );
      await worker.waitUntilReady();

      // Group A FIFO prefix for tag 'gpu' is length 1 (a2 has tag 'cpu', blocking a3 & a4!)
      const tA = performance.now();
      const a1 = await q.add('a1', { label: 'a1' }, { group: { id: 'A' }, tags: ['gpu'] });
      const a2 = await q.add('a2', { label: 'a2' }, { group: { id: 'A' }, tags: ['cpu'] });
      await q.add('a3', { label: 'a3' }, { group: { id: 'A' }, tags: ['gpu'] });
      await q.add('a4', { label: 'a4' }, { group: { id: 'A' }, tags: ['gpu'] });

      // Group B has 4 'gpu' jobs (>= minSize: 4), capped to chunks of 2 by group.concurrency: 2
      const bJobs = await q.addBulk(
        ['b1', 'b2', 'b3', 'b4'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'B' }, tags: ['gpu'] },
        }))
      );
      const tRun = performance.now();
      worker.run();

      // Group B's first 2 jobs (capped by group.concurrency: 2) run promptly without waiting for Group A!
      await waitForState(q, bJobs[0].id, 'completed', 5_000);
      await waitForState(q, bJobs[1].id, 'completed', 5_000);
      expect(observed[0].labels).toEqual(['b1', 'b2']);
      expect(observed[0].groups).toEqual(['B', 'B']);
      expect(observed[0].processedAt - tRun).toBeLessThan(550);
      expect(observed[0].processedAt - tA).toBeLessThan(700);

      // After timeout (~900ms), Group A's 1-job gpu prefix flushes and Group B's remaining 2 jobs flush
      await waitForState(q, a1.id, 'completed', 5_000);
      await waitForState(q, bJobs[2].id, 'completed', 5_000);
      await waitForState(q, bJobs[3].id, 'completed', 5_000);

      // Every single batch must be strictly single-group (zero mixing!)
      for (const batch of observed) {
        expect(new Set(batch.groups).size).toBe(1);
      }
      // The 'cpu' job in Group A was NEVER claimed by the 'gpu' worker
      expect(await q.getJobState(a2.id)).toBe('waiting');
    }, 15_000);

    test('limiter partial rateSlots < minSize with group.concurrency and timeout: 0 does not deadlock', async () => {
      harness = await startHarness('v7-gbatch-lim-zero', mode);
      const q = harness.queue<{ label: string }>('v7-gbatch-lim-zero-q');

      const observed: Array<{ labels: string[]; groups: Array<string | undefined> }> = [];
      const bJobs = await q.addBulk(
        ['b1', 'b2', 'b3', 'b4', 'b5', 'b6'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'B' } },
        }))
      );
      const cJobs = await q.addBulk(
        ['c1', 'c2', 'c3', 'c4'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'C' } },
        }))
      );

      const worker = harness.worker<{ label: string }, string[]>(
        q.name,
        async (job) => {
          const members = job.getBatch();
          const labels = members.map((m) => m.data.label);
          observed.push({ labels, groups: members.map((m) => m.gid) });
          return labels;
        },
        {
          concurrency: 1,
          drainDelay: 20,
          limiter: { max: 4, duration: 220 },
          group: { concurrency: 2 },
          batch: { size: 4, minSize: 4, timeout: 0, groupAffinity: true },
        }
      );
      await worker.waitUntilReady();

      // Batch 1 consumes 2 limiter slots (rateSlots = 2 < minSize: 4).
      // Subsequent batches for Group C (c1,c2) and Group B (b3,b4) must wait for limiter
      // and pull with count >= minSize instead of deadlocking on client-side refill!
      await waitForState(q, bJobs[0].id, 'completed', 4_000);
      await waitForState(q, bJobs[1].id, 'completed', 4_000);
      await waitForState(q, cJobs[0].id, 'completed', 4_000);
      await waitForState(q, cJobs[1].id, 'completed', 4_000);
      await waitForState(q, bJobs[2].id, 'completed', 4_000);
      await waitForState(q, bJobs[3].id, 'completed', 4_000);

      expect(observed.length).toBeGreaterThanOrEqual(3);
      for (const batch of observed) {
        expect(batch.labels).toHaveLength(2);
        expect(new Set(batch.groups).size).toBe(1);
      }
    }, 15_000);

    test('limiter partial rateSlots < minSize avoids double-timeout and HOL blocking with timed-out Group A and ready Group B', async () => {
      harness = await startHarness('v7-gbatch-lim-hol', mode);
      const q = harness.queue<{ label: string }>('v7-gbatch-lim-hol-q');

      const observed: Array<{
        labels: string[];
        groups: Array<string | undefined>;
        processedAt: number;
      }> = [];

      const worker = harness.worker<{ label: string }, string[]>(
        q.name,
        async (job) => {
          const members = job.getBatch();
          const labels = members.map((m) => m.data.label);
          observed.push({
            labels,
            groups: members.map((m) => m.gid),
            processedAt: performance.now(),
          });
          return labels;
        },
        {
          autorun: false,
          concurrency: 1,
          drainDelay: 20,
          limiter: { max: 4, duration: 180 },
          group: { concurrency: 2 },
          batch: { size: 4, minSize: 4, timeout: 900, groupAffinity: true },
        }
      );
      await worker.waitUntilReady();

      const tA = performance.now();
      const aJobs = await q.addBulk(
        ['a1', 'a2'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'A' } },
        }))
      );
      const bJobs = await q.addBulk(
        ['b1', 'b2', 'b3', 'b4', 'b5', 'b6'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'B' } },
        }))
      );
      const tRun = performance.now();
      worker.run();

      // Batch 1 (b1,b2) runs promptly; Batch 2 (b3,b4) runs right after the
      // 180ms rate window, BEFORE Group A's 900ms timeout and without double-timeout!
      for (const j of [...bJobs.slice(0, 4)]) {
        await waitForState(q, j.id, 'completed', 5_000);
      }
      expect(observed[0].labels).toEqual(['b1', 'b2']);
      expect(observed[0].processedAt - tRun).toBeLessThan(400);
      expect(observed[1].labels).toEqual(['b3', 'b4']);
      expect(observed[1].processedAt - tRun).toBeLessThan(700);
      expect(observed[1].processedAt - tA).toBeLessThan(820);

      for (const j of [...aJobs, ...bJobs.slice(4)]) {
        await waitForState(q, j.id, 'completed', 5_000);
      }
      for (const batch of observed) {
        expect(new Set(batch.groups).size).toBe(1);
      }
      const aBatch = observed.find((b) => b.groups[0] === 'A');
      expect(aBatch?.labels).toEqual(['a1', 'a2']);
      expect(aBatch!.processedAt - tA).toBeGreaterThanOrEqual(800);
      expect(aBatch!.processedAt - tA).toBeLessThan(1_650);
    }, 15_000);

    test('batch.timeout: 0 holds below-minSize Group A indefinitely while Group B runs immediately, then flushes Group A once minSize is reached', async () => {
      harness = await startHarness('v7-gbatch-t0', mode);
      const q = harness.queue<{ label: string }>('v7-gbatch-t0-q');

      const observed: Array<{ labels: string[]; groups: Array<string | undefined> }> = [];
      const a1 = await q.add('a1', { label: 'a1' }, { group: { id: 'A' } });
      const a2 = await q.add('a2', { label: 'a2' }, { group: { id: 'A' } });
      const bJobs = await q.addBulk(
        ['b1', 'b2', 'b3', 'b4'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'B' } },
        }))
      );

      const worker = harness.worker<{ label: string }, string[]>(
        q.name,
        async (job) => {
          const members = job.getBatch();
          const labels = members.map((m) => m.data.label);
          observed.push({ labels, groups: members.map((m) => m.gid) });
          return labels;
        },
        {
          concurrency: 1,
          drainDelay: 20,
          pollTimeout: mode === 'tcp' ? 1_000 : 0,
          batch: { size: 4, minSize: 4, timeout: 0, groupAffinity: true },
        }
      );
      await worker.waitUntilReady();

      // Group B completes immediately while Group A stays waiting (2 < 4, timeout: 0)
      for (const j of bJobs) await waitForState(q, j.id, 'completed', 5_000);
      await Bun.sleep(150);
      expect(observed).toHaveLength(1);
      expect(observed[0].labels).toEqual(['b1', 'b2', 'b3', 'b4']);
      expect(await q.getJobState(a1.id)).toBe('waiting');
      expect(await q.getJobState(a2.id)).toBe('waiting');

      // Adding 2 more jobs lifts Group A to minSize: 4 -> dispatches all 4 immediately!
      const a3 = await q.add('a3', { label: 'a3' }, { group: { id: 'A' } });
      const a4 = await q.add('a4', { label: 'a4' }, { group: { id: 'A' } });
      for (const j of [a1, a2, a3, a4]) await waitForState(q, j.id, 'completed', 5_000);
      expect(observed).toHaveLength(2);
      expect(observed[1].labels).toEqual(['a1', 'a2', 'a3', 'a4']);
      expect(observed[1].groups).toEqual(['A', 'A', 'A', 'A']);
    }, 15_000);

    test('minWaitMs > 0 composes cleanly with broker-side group.batch', async () => {
      harness = await startHarness('v7-gbatch-minwait', mode);
      const q = harness.queue<{ label: string }>('v7-gbatch-minwait-q');

      const observed: Array<{
        labels: string[];
        groups: Array<string | undefined>;
        processedAt: number;
      }> = [];

      const worker = harness.worker<{ label: string }, string[]>(
        q.name,
        async (job) => {
          const members = job.getBatch();
          const labels = members.map((m) => m.data.label);
          observed.push({
            labels,
            groups: members.map((m) => m.gid),
            processedAt: performance.now(),
          });
          return labels;
        },
        {
          autorun: false,
          concurrency: 1,
          drainDelay: 20,
          pollTimeout: mode === 'tcp' ? 2_000 : 0,
          minWaitMs: 220,
          batch: { size: 4, minSize: 4, timeout: 900, groupAffinity: true },
        }
      );
      await worker.waitUntilReady();

      const tPush = performance.now();
      const aJobs = await q.addBulk(
        ['a1', 'a2'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'A' } },
        }))
      );
      const bJobs = await q.addBulk(
        ['b1', 'b2', 'b3', 'b4'].map((label) => ({
          name: label,
          data: { label },
          opts: { group: { id: 'B' } },
        }))
      );
      worker.run();

      // Group B waits for minWaitMs (~220ms) then runs promptly (before Group A's 900ms timeout!)
      for (const j of bJobs) await waitForState(q, j.id, 'completed', 5_000);
      expect(observed).toHaveLength(1);
      expect(observed[0].labels).toEqual(['b1', 'b2', 'b3', 'b4']);
      expect(observed[0].processedAt - tPush).toBeGreaterThanOrEqual(190);
      expect(observed[0].processedAt - tPush).toBeLessThan(750);

      // Group A flushes after its 900ms batch timeout
      for (const j of aJobs) await waitForState(q, j.id, 'completed', 5_000);
      expect(observed).toHaveLength(2);
      expect(observed[1].labels).toEqual(['a1', 'a2']);
      expect(observed[1].processedAt - tPush).toBeGreaterThanOrEqual(800);
      expect(observed[1].processedAt - tPush).toBeLessThan(2_200);
    }, 15_000);
  });
}

describe('Worker non-blocking per-group batching TCP concurrency >= 2 long-poll guard', () => {
  test('concurrency: 2 + group.concurrency: 2 + timeout: 0 under TCP pollTimeout: 1000 never issues stunted < minSize pull or deadlocks', async () => {
    harness = await startHarness('v7-gbatch-c2-tcp', 'tcp');
    const q = harness.queue<{ label: string }>('v7-gbatch-c2-tcp-q');

    const observed: Array<{ labels: string[]; groups: Array<string | undefined> }> = [];
    const gateB = Promise.withResolvers<void>();
    const bStarted = Promise.withResolvers<void>();

    const bJobs = await q.addBulk(
      ['b1', 'b2', 'b3', 'b4'].map((label) => ({
        name: label,
        data: { label },
        opts: { group: { id: 'B' } },
      }))
    );

    const worker = harness.worker<{ label: string }, string[]>(
      q.name,
      async (job) => {
        const members = job.getBatch();
        const labels = members.map((m) => m.data.label);
        observed.push({ labels, groups: members.map((m) => m.gid) });
        if (members[0].gid === 'B') {
          bStarted.resolve();
          await gateB.promise;
        }
        return labels;
      },
      {
        concurrency: 2,
        drainDelay: 20,
        pollTimeout: 1_000,
        group: { concurrency: 2 },
        batch: { size: 4, minSize: 4, timeout: 0, groupAffinity: true },
      }
    );
    await worker.waitUntilReady();

    // Batch 1 ([b1, b2]) is active (leased = 2, activeJobs = 1 < concurrency = 2);
    // Pull #2 (pendingPull = 4) parks in TCP long-poll because Group B is maxed at concurrency 2.
    await bStarted.promise;
    await Bun.sleep(60);

    // Trigger a concurrent poll via pause()+resume() while Batch 1 (leased=2) is active and
    // Pull #2 (pendingPull=4) is parked in TCP long-poll (capacity 8 - leased 2 - pendingPull 4 = slots 2 < minSize 4!).
    // Without the guard, a stunted PULLB(count: 2) parks behind Pull #2; when Groups C and D
    // arrive, Pull #2 claims C and the stunted Pull #3 claims [d1, d2] with markBroker=false -> deadlock!
    worker.pause();
    worker.resume();
    await Bun.sleep(40);

    const cJobs = await q.addBulk(
      ['c1', 'c2', 'c3', 'c4'].map((label) => ({
        name: label,
        data: { label },
        opts: { group: { id: 'C' } },
      }))
    );
    const dJobs = await q.addBulk(
      ['d1', 'd2', 'd3', 'd4'].map((label) => ({
        name: label,
        data: { label },
        opts: { group: { id: 'D' } },
      }))
    );

    // Both Group C and Group D must complete without deadlocking on a stunted count=2 pull!
    await waitForState(q, cJobs[0].id, 'completed', 4_000);
    await waitForState(q, cJobs[1].id, 'completed', 4_000);
    await waitForState(q, dJobs[0].id, 'completed', 4_000);
    await waitForState(q, dJobs[1].id, 'completed', 4_000);
    gateB.resolve();
    await waitForState(q, bJobs[0].id, 'completed', 4_000);
    await waitForState(q, bJobs[1].id, 'completed', 4_000);

    expect(observed).toHaveLength(3);
    for (const batch of observed) {
      expect(batch.labels).toHaveLength(2);
      expect(new Set(batch.groups).size).toBe(1);
    }
  }, 15_000);
});
