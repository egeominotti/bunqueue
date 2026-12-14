/**
 * BullMQ v7 Native Parity — Task 7 (PostgreSQL 19):
 * Broker-side non-blocking per-group `minSize` + `timeout` batching (`groupAffinity: true`)
 * across PostgresQueueManager.pullBatch, long-polling onWakeDelay, TCP Worker, tags, and group.concurrency.
 */
import { afterAll, afterEach, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { ConcurrencyPool, Queue, Worker } from '../src/client';
import type { GroupPullOptions } from '../src/domain/types/group';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { waitForState, waitUntil } from './docs-guide-support';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];
const activeManagers: PostgresQueueManager[] = [];
const activeServers: TcpServer[] = [];
const activeWorkers: Array<{ close(force?: boolean): Promise<void> }> = [];
const activeQueues: Queue<unknown>[] = [];

function nextNamespace(label: string): string {
  const ns = `v7-gbatch-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

async function startPgManager(
  label: string,
  pollIntervalMs = 5_000
): Promise<PostgresQueueManager> {
  const ns = nextNamespace(label);
  const manager = new PostgresQueueManager({
    postgres: {
      url: postgresUrl!,
      namespace: ns,
      brokerId: `broker-${label}`,
      pollIntervalMs,
    },
  });
  activeManagers.push(manager);
  await manager.waitUntilReady();
  return manager;
}

async function startPgTcpHarness(label: string, pollIntervalMs = 5_000) {
  const manager = await startPgManager(label, pollIntervalMs);
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  activeServers.push(server);
  const connection = { host: '127.0.0.1', port: server.server.port };
  return { manager, server, connection };
}

afterEach(async () => {
  for (const w of activeWorkers.splice(0)) {
    await w.close(true).catch(() => undefined);
  }
  for (const q of activeQueues.splice(0)) {
    q.close();
  }
  for (const s of activeServers.splice(0)) {
    await s.stop();
  }
  for (const m of activeManagers.splice(0)) {
    await m.shutdownPostgres();
  }
});

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)('PostgreSQL non-blocking per-group batching (Task 7)', () => {
  test('skips below-minSize Group A to claim Group B immediately and wakes via onWakeDelay on Group A timeout despite pollIntervalMs: 5000', async () => {
    const manager = await startPgManager('direct', 5_000);
    const queue = 'pg-gbatch-direct';

    const aPushStart = performance.now();
    await manager.push(queue, { data: { label: 'a1' }, groupId: 'A' });
    await manager.push(queue, { data: { label: 'a2' }, groupId: 'A' });
    for (let i = 1; i <= 4; i++) {
      await manager.push(queue, { data: { label: `b${i}` }, groupId: 'B' });
    }

    const opts: GroupPullOptions = { batch: { minSize: 4, timeoutMs: 600 } };

    // Immediate claim skips Group A (< 4) and returns all 4 Group B jobs in 1 call
    const batchB = await manager.pullBatch(queue, 4, 0, undefined, opts);
    expect(batchB).toHaveLength(4);
    expect(batchB.every((j) => j.groupId === 'B')).toBe(true);
    expect(batchB.map((j) => (j.data as { label: string }).label)).toEqual([
      'b1',
      'b2',
      'b3',
      'b4',
    ]);

    // Immediate pull returns [] because Group A has only 2 jobs and timeout has not elapsed
    expect(await manager.pullBatch(queue, 4, 0, undefined, opts)).toEqual([]);

    // Long-polling pull MUST wake right when Group A's 600ms timeout elapses (NOT after 5000ms!)
    const batchA = await manager.pullBatch(queue, 4, 3_000, undefined, opts);
    const elapsed = performance.now() - aPushStart;
    expect(batchA).toHaveLength(2);
    expect(batchA.every((j) => j.groupId === 'A')).toBe(true);
    expect(batchA.map((j) => (j.data as { label: string }).label)).toEqual(['a1', 'a2']);
    expect(elapsed).toBeGreaterThanOrEqual(520);
    expect(elapsed).toBeLessThan(2_500);
  }, 20_000);

  test('ungrouped jobs drain ahead of grouped jobs and never mix with grouped jobs', async () => {
    const manager = await startPgManager('plain', 5_000);
    const queue = 'pg-gbatch-plain';

    for (let i = 1; i <= 4; i++) {
      await manager.push(queue, { data: { label: `b${i}` }, groupId: 'B' });
    }
    await manager.push(queue, { data: { label: 'u1' } });
    await manager.push(queue, { data: { label: 'u2' } });

    const opts: GroupPullOptions = { batch: { minSize: 4, timeoutMs: 500 } };

    const plain = await manager.pullBatch(queue, 4, 0, undefined, opts);
    expect(plain).toHaveLength(2);
    expect(plain.every((j) => j.groupId === null)).toBe(true);
    expect(plain.map((j) => (j.data as { label: string }).label)).toEqual(['u1', 'u2']);

    const grouped = await manager.pullBatch(queue, 4, 0, undefined, opts);
    expect(grouped).toHaveLength(4);
    expect(grouped.every((j) => j.groupId === 'B')).toBe(true);
  }, 20_000);

  test('delayed job in Group A starts batch timeout at runAt and wakes via onWakeDelay', async () => {
    const manager = await startPgManager('delayed', 5_000);
    const queue = 'pg-gbatch-delayed';

    const pushTime = performance.now();
    await manager.push(queue, { data: { label: 'da1' }, groupId: 'A', delay: 300 });

    const opts: GroupPullOptions = { batch: { minSize: 4, timeoutMs: 350 } };
    const batch = await manager.pullBatch(queue, 4, 2_500, undefined, opts);
    const elapsed = performance.now() - pushTime;

    expect(batch).toHaveLength(1);
    expect(batch[0].groupId).toBe('A');
    expect((batch[0].data as { label: string }).label).toBe('da1');
    // Must wait for delay (300ms) + timeout (350ms) = ~650ms (and well below pollIntervalMs: 5000)
    expect(elapsed).toBeGreaterThanOrEqual(550);
    expect(elapsed).toBeLessThan(1_800);
  }, 20_000);

  test('tags routing + group.concurrency parity in SQL', async () => {
    const manager = await startPgManager('tags-conc', 5_000);
    const queue = 'pg-gbatch-tags';

    // Group A prefix for ['gpu'] has only 1 matching job before a2 ('cpu') blocks a3 & a4
    const aPushStart = performance.now();
    await manager.push(queue, { data: { label: 'a1' }, groupId: 'A', tags: ['gpu'] });
    await manager.push(queue, { data: { label: 'a2' }, groupId: 'A', tags: ['cpu'] });
    await manager.push(queue, { data: { label: 'a3' }, groupId: 'A', tags: ['gpu'] });
    await manager.push(queue, { data: { label: 'a4' }, groupId: 'A', tags: ['gpu'] });

    // Group B has 4 matching ['gpu'] jobs, capped by group.concurrency: 2
    for (let i = 1; i <= 4; i++) {
      await manager.push(queue, { data: { label: `b${i}` }, groupId: 'B', tags: ['gpu'] });
    }

    const opts: GroupPullOptions = {
      concurrency: 2,
      batch: { minSize: 4, timeoutMs: 600 },
    };
    const filter = { tags: ['gpu'] as const };

    // Immediate pull skips Group A (eligible prefix 1 < 4) and returns 2 jobs of Group B (capped by concurrency: 2)
    const first = await manager.pullBatch(queue, 4, 0, undefined, opts, filter);
    expect(first).toHaveLength(2);
    expect(first.every((j) => j.groupId === 'B')).toBe(true);
    expect(first.map((j) => (j.data as { label: string }).label)).toEqual(['b1', 'b2']);

    // While Group B has 2 active jobs (maxed at concurrency: 2), immediate pull returns [] (Group A < 4 and < timeout)
    expect(await manager.pullBatch(queue, 4, 0, undefined, opts, filter)).toEqual([]);

    // Long-polling pull wakes right at Group A's 600ms timeout and returns ONLY [a1] (not a2/a3/a4!)
    const flushedA = await manager.pullBatch(queue, 4, 3_000, undefined, opts, filter);
    const elapsed = performance.now() - aPushStart;
    expect(flushedA).toHaveLength(1);
    expect(flushedA[0].groupId).toBe('A');
    expect((flushedA[0].data as { label: string }).label).toBe('a1');
    expect(elapsed).toBeGreaterThanOrEqual(520);
    expect(elapsed).toBeLessThan(2_500);
  }, 20_000);

  test('end-to-end TCP Worker + ConcurrencyPool against PostgreSQL broker', async () => {
    const { connection } = await startPgTcpHarness('tcp-worker', 5_000);
    const qName = 'pg-gbatch-e2e';
    const q = new Queue<{ label: string }>(qName, { connection, embedded: false });
    activeQueues.push(q as Queue<unknown>);
    const pool = new ConcurrencyPool({ max: 1 });
    const errors: Error[] = [];

    const observed: Array<{
      labels: string[];
      groups: Array<string | undefined>;
      processedAt: number;
    }> = [];

    const worker = new Worker<{ label: string }, string[]>(
      qName,
      async (job) => {
        const members = job.getBatch();
        const labels = members.map((m) => m.data.label);
        const groups = members.map((m) => m.gid);
        observed.push({ labels, groups, processedAt: performance.now() });
        return labels;
      },
      {
        connection,
        embedded: false,
        autorun: false,
        concurrency: 1,
        drainDelay: 25,
        batch: { size: 4, minSize: 4, timeout: 1_200, groupAffinity: true },
        concurrencyPool: pool,
      }
    );
    activeWorkers.push(worker);
    worker.on('error', (err) => errors.push(err));
    await worker.waitUntilReady();

    const tA = performance.now();
    const aJobs = await q.addBulk(
      ['a1', 'a2'].map((label) => ({ name: label, data: { label }, opts: { group: { id: 'A' } } }))
    );
    const bJobs = await q.addBulk(
      ['b1', 'b2', 'b3', 'b4'].map((label) => ({
        name: label,
        data: { label },
        opts: { group: { id: 'B' } },
      }))
    );
    const tRun = performance.now();
    worker.run();

    for (const j of bJobs) {
      await waitForState(q, j.id, 'completed', 5_000);
    }
    expect(observed).toHaveLength(1);
    expect(observed[0].labels).toEqual(['b1', 'b2', 'b3', 'b4']);
    expect(observed[0].groups).toEqual(['B', 'B', 'B', 'B']);
    expect(observed[0].processedAt - tRun).toBeLessThan(750);
    expect(observed[0].processedAt - tA).toBeLessThan(950);

    for (const j of aJobs) {
      await waitForState(q, j.id, 'completed', 5_000);
    }
    await waitUntil(
      () => pool.active === 0 && pool.waiting === 0,
      'pool idle after PG batches drain',
      5_000
    );
    expect(observed).toHaveLength(2);
    expect(observed[1].labels).toEqual(['a1', 'a2']);
    expect(observed[1].groups).toEqual(['A', 'A']);
    expect(observed[1].processedAt - tA).toBeGreaterThanOrEqual(1_050);
    expect(observed[1].processedAt - tA).toBeLessThan(3_000);
    expect(errors).toEqual([]);
  }, 20_000);

  test('minWaitMs > 0 composes with group.batch and wakes via onWakeDelay despite pollIntervalMs: 5000', async () => {
    const manager = await startPgManager('minwait', 5_000);
    const queue = 'pg-gbatch-minwait';

    const pushTime = performance.now();
    await manager.push(queue, { data: { label: 'a1' }, groupId: 'A' });
    await manager.push(queue, { data: { label: 'a2' }, groupId: 'A' });
    for (let i = 1; i <= 4; i++) {
      await manager.push(queue, { data: { label: `b${i}` }, groupId: 'B' });
    }

    const opts: GroupPullOptions = { batch: { minSize: 4, timeoutMs: 550 } };
    const filter = { minWaitMs: 250 };

    // Immediate non-blocking pull before minWaitMs elapses returns []
    expect(await manager.pullBatch(queue, 4, 0, undefined, opts, filter)).toEqual([]);

    // Long-poll wakes at minWaitMs (~250ms, well below pollIntervalMs: 5000) and claims Group B
    const batchB = await manager.pullBatch(queue, 4, 2_500, undefined, opts, filter);
    const bElapsed = performance.now() - pushTime;
    expect(batchB).toHaveLength(4);
    expect(batchB.every((j) => j.groupId === 'B')).toBe(true);
    expect(bElapsed).toBeGreaterThanOrEqual(210);
    expect(bElapsed).toBeLessThan(1_200);

    // Next long-poll wakes at Group A's 550ms batch timeout and flushes [a1, a2]
    const batchA = await manager.pullBatch(queue, 4, 2_500, undefined, opts, filter);
    const aElapsed = performance.now() - pushTime;
    expect(batchA).toHaveLength(2);
    expect(batchA.every((j) => j.groupId === 'A')).toBe(true);
    expect(aElapsed).toBeGreaterThanOrEqual(480);
    expect(aElapsed).toBeLessThan(1_800);
  }, 20_000);
});
