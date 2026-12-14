import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { GroupStatus, Queue, shutdownManager } from '../src/client';
import { getSharedManager } from '../src/client/manager';
import { jobId, type JobId, type JobLock } from '../src/domain/types/job';
import type { JobLocation } from '../src/domain/types/queue';
import type { Shard } from '../src/domain/queue/shard';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { shardIndex } from '../src/shared/hash';
import { VERSION } from '../src/shared/version';
import { waitUntil } from './docs-guide-support';

interface TcpHarness {
  manager: QueueManager;
  server: TcpServer;
  port: number;
  queues: Queue<unknown>[];
}

let tcpHarness: TcpHarness | null = null;
const tempDirs: string[] = [];

function uniqueQueue(prefix: string): string {
  return `v7-groups-${prefix}-${Bun.randomUUIDv7()}`;
}

function startTcp(dataPath?: string): TcpHarness {
  const manager = new QueueManager(dataPath ? { dataPath } : undefined);
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  tcpHarness = { manager, server, port: server.server.port, queues: [] };
  return tcpHarness;
}

function makeTcpQueue<T = Record<string, unknown>>(harness: TcpHarness, name: string): Queue<T> {
  const q = new Queue<T>(name, {
    autoBatch: { enabled: false },
    connection: { host: '127.0.0.1', port: harness.port, pingInterval: 0, poolSize: 1 },
    embedded: false,
  });
  harness.queues.push(q as Queue<unknown>);
  return q;
}

function makeEmbeddedQueue<T = Record<string, unknown>>(name: string, dataPath?: string): Queue<T> {
  return new Queue<T>(name, {
    autoBatch: { enabled: false },
    dataPath,
    embedded: true,
  });
}

function makeTempDb(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bunqueue-${prefix}-`));
  tempDirs.push(dir);
  return join(dir, 'queue.db');
}

interface ManagerInternals {
  shards: Shard[];
  jobIndex: Map<JobId, JobLocation>;
  jobLocks: Map<JobId, JobLock>;
  stalledCandidates: Set<JobId>;
}

function internalsOf(manager: QueueManager): ManagerInternals {
  return manager as unknown as ManagerInternals;
}

afterEach(() => {
  if (tcpHarness) {
    for (const q of tcpHarness.queues) q.close();
    tcpHarness.server.stop();
    tcpHarness.manager.shutdown();
    tcpHarness = null;
  }
  shutdownManager();
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`v7 QueueGroups API (${mode})`, () => {
    function setup<T = { label: string }>(label: string, dataPath?: string) {
      const name = uniqueQueue(`${mode}-${label}`);
      if (mode === 'embedded') {
        const queue = makeEmbeddedQueue<T>(name, dataPath);
        const manager = getSharedManager(dataPath);
        return { name, queue, manager };
      }
      const harness = startTcp(dataPath);
      const queue = makeTcpQueue<T>(harness, name);
      return { name, queue, manager: harness.manager };
    }

    test('classifies group status with precedence paused > limited > maxed > waiting and null when absent', async () => {
      const { name, queue, manager } = setup('status-precedence');

      expect(await queue.getGroupStatus('missing')).toBeNull();
      expect(await queue.getGroupStatus(404)).toBeNull();

      await queue.add('job', { label: 'w1' }, { group: { id: 'g-wait' } });
      await queue.add('job', { label: 'w2' }, { group: { id: 42 } });
      expect(await queue.getGroupStatus('g-wait')).toBe(GroupStatus.Waiting);
      expect(await queue.getGroupStatus(42)).toBe(GroupStatus.Waiting);

      // Worker group.concurrency observed on pull makes the group maxed without an explicit override
      await queue.add('job', { label: 'm1' }, { group: { id: 'g-worker-max' } });
      await queue.add('job', { label: 'm2' }, { group: { id: 'g-worker-max' } });
      const [pulledMax] = await manager.pullBatch(name, 1, 0, undefined, {
        affinity: 'g-worker-max',
        concurrency: 1,
      });
      expect(pulledMax).toBeDefined();
      expect(await queue.getGroupStatus('g-worker-max')).toBe(GroupStatus.Maxed);

      // Explicit concurrency override also makes activeCount >= override maxed
      await queue.add('job', { label: 'o1' }, { group: { id: 'g-override-max' } });
      await queue.add('job', { label: 'o2' }, { group: { id: 'g-override-max' } });
      await queue.setGroupConcurrency('g-override-max', 1);
      const [pulledOverride] = await manager.pullBatch(name, 1, 0, undefined, {
        affinity: 'g-override-max',
      });
      expect(pulledOverride).toBeDefined();
      expect(await queue.getGroupStatus('g-override-max')).toBe(GroupStatus.Maxed);

      // Manual rate limit outranks maxed
      await manager.rateLimitGroup(name, 'g-override-max', 60_000);
      expect(await queue.getGroupStatus('g-override-max')).toBe(GroupStatus.Limited);

      // Paused outranks limited and maxed
      expect(await queue.pauseGroup('g-override-max')).toBe(true);
      expect(await queue.getGroupStatus('g-override-max')).toBe(GroupStatus.Paused);

      // Exhausted rate window classifies as limited
      await queue.add('job', { label: 'r1' }, { group: { id: 'g-window-limit' } });
      await queue.add('job', { label: 'r2' }, { group: { id: 'g-window-limit' } });
      await queue.setGroupRateLimit('g-window-limit', 1, 60_000);
      const [pulledRate] = await manager.pullBatch(name, 1, 0, undefined, {
        affinity: 'g-window-limit',
        limit: { max: 5, duration: 60_000 },
      });
      expect(pulledRate).toBeDefined();
      await manager.ack(pulledRate.id, {});
      expect(await queue.getGroupStatus('g-window-limit')).toBe(GroupStatus.Limited);

      // Completing maxed job restores waiting
      await manager.ack(pulledMax.id, {});
      expect(await queue.getGroupStatus('g-worker-max')).toBe(GroupStatus.Waiting);
    });

    test('discovers pending groups, filters by status, counts, and paginates inclusively', async () => {
      const { name, queue, manager } = setup('discovery');

      // g1: paused (2 pending)
      await queue.add('job', { label: 'g1-a' }, { group: { id: 'g1' } });
      await queue.add('job', { label: 'g1-b' }, { group: { id: 'g1' } });
      await queue.pauseGroup('g1');

      // g2: limited (1 pending)
      await queue.add('job', { label: 'g2-a' }, { group: { id: 'g2' } });
      await manager.rateLimitGroup(name, 'g2', 60_000);

      // g3: maxed (1 active, 2 pending)
      await queue.add('job', { label: 'g3-a' }, { group: { id: 'g3' } });
      await queue.add('job', { label: 'g3-b' }, { group: { id: 'g3' } });
      await queue.add('job', { label: 'g3-c' }, { group: { id: 'g3' } });
      await manager.pullBatch(name, 1, 0, undefined, { affinity: 'g3', concurrency: 1 });

      // g4: waiting (3 pending)
      await queue.add('job', { label: 'g4-a' }, { group: { id: 'g4' } });
      await queue.add('job', { label: 'g4-b' }, { group: { id: 'g4' } });
      await queue.add('job', { label: 'g4-c' }, { group: { id: 'g4' } });

      // g5: active only (0 pending) — excluded from pending group discovery, still has status
      await queue.add('job', { label: 'g5-a' }, { group: { id: 'g5' } });
      await manager.pullBatch(name, 1, 0, undefined, { affinity: 'g5', concurrency: 1 });
      expect(await queue.getGroupStatus('g5')).toBe(GroupStatus.Maxed);

      expect(await queue.getGroupsCount()).toBe(4);
      expect(await queue.getGroupsCountByStatus()).toEqual({
        limited: 1,
        maxed: 1,
        paused: 1,
        waiting: 1,
      });

      expect(await queue.getGroups()).toEqual([
        { id: 'g1', status: GroupStatus.Paused },
        { id: 'g2', status: GroupStatus.Limited },
        { id: 'g3', status: GroupStatus.Maxed },
        { id: 'g4', status: GroupStatus.Waiting },
      ]);
      expect(await queue.getGroups(0, 0)).toEqual([{ id: 'g1', status: GroupStatus.Paused }]);
      expect(await queue.getGroups(1, 2)).toEqual([
        { id: 'g2', status: GroupStatus.Limited },
        { id: 'g3', status: GroupStatus.Maxed },
      ]);
      expect(await queue.getGroups(0, -2)).toEqual([
        { id: 'g1', status: GroupStatus.Paused },
        { id: 'g2', status: GroupStatus.Limited },
        { id: 'g3', status: GroupStatus.Maxed },
      ]);
      expect(await queue.getGroups(3, 1)).toEqual([]);

      expect(await queue.getGroupsByStatus(GroupStatus.Paused)).toEqual([{ id: 'g1', count: 2 }]);
      expect(await queue.getGroupsByStatus(GroupStatus.Limited)).toEqual([{ id: 'g2', count: 1 }]);
      expect(await queue.getGroupsByStatus(GroupStatus.Maxed)).toEqual([{ id: 'g3', count: 2 }]);
      expect(await queue.getGroupsByStatus(GroupStatus.Waiting)).toEqual([{ id: 'g4', count: 3 }]);
      expect(await queue.getGroupsByStatus(GroupStatus.Waiting, 1, 2)).toEqual([]);
    });

    test('returns broker-authoritative getGroupJobs in group order and priority counts with optional filter', async () => {
      const { queue } = setup('jobs-and-priorities');

      await queue.add('job', { label: 'p9-first' }, { group: { id: 7, priority: 9 } });
      await queue.add('job', { label: 'p1-first' }, { group: { id: 7, priority: 1 } });
      await queue.add('job', { label: 'p1-second' }, { group: { id: 7, priority: 1 } });
      await queue.add('job', { label: 'p0-delayed' }, { delay: 60_000, group: { id: 7 } });
      await queue.add('job', { label: 'other' }, { group: { id: 'other' } });

      const all = await queue.getGroupJobs(7);
      expect(all.map((job) => job.data.label)).toEqual([
        'p0-delayed',
        'p1-first',
        'p1-second',
        'p9-first',
      ]);
      expect(all.every((job) => job.gid === '7')).toBe(true);

      const page = await queue.getGroupJobs('7', 1, 2);
      expect(page.map((job) => job.data.label)).toEqual(['p1-first', 'p1-second']);
      expect((await queue.getGroupJobs(7, 0, 0)).map((job) => job.data.label)).toEqual([
        'p0-delayed',
      ]);

      expect(await queue.getCountsPerPriorityForGroup(7)).toEqual({
        0: 1,
        1: 2,
        9: 1,
      });
      expect(await queue.getCountsPerPriorityForGroup('7', [0, 1, 5, 9])).toEqual({
        '0': 1,
        '1': 2,
        '5': 0,
        '9': 1,
      });
    });

    test('deleteGroup and deleteGroups remove pending grouped jobs cleanly while preserving active and ungrouped jobs', async () => {
      const { name, queue, manager } = setup('delete-groups');

      await queue.add('plain', { label: 'ungrouped' });
      const activeA = await queue.add(
        'job',
        { label: 'A-active' },
        { group: { id: 'A' }, jobId: 'a-active', deduplication: { id: 'dedup-a-active' } }
      );
      const parkedA = await queue.add('job', { label: 'A-parked' }, { group: { id: 'A' } });
      await queue.add(
        'job',
        { label: 'A-wait' },
        { group: { id: 'A' }, jobId: 'a-wait', deduplication: { id: 'dedup-a-wait' } }
      );
      await queue.add('job', { label: 'A-delayed' }, { delay: 60_000, group: { id: 'A' } });
      await queue.add('job', { label: 'B-wait' }, { group: { id: 'B' } });
      await queue.add('job', { label: 'C-wait' }, { group: { id: 'C' } });
      await queue.setGroupConcurrency('B', 2);

      // Pull activeA and parkedA (FIFO), then park parkedA in waiting-children
      const [pulled] = await manager.pullBatch(name, 1, 0, undefined, { affinity: 'A' });
      expect(String(pulled.id)).toBe(activeA.id);
      const [pulledParked] = await manager.pullBatch(name, 1, 0, undefined, { affinity: 'A' });
      expect(String(pulledParked.id)).toBe(parkedA.id);
      expect(await manager.moveToWaitingChildren(pulledParked.id)).toBe(true);

      const removedEvents: string[] = [];
      const unsubscribe = manager.subscribe((event) => {
        if (event.queue === name && event.eventType === 'removed') {
          removedEvents.push(String(event.jobId));
        }
      });

      // deleteGroup('A') removes A's pending jobs (waiting, delayed, waiting-children), keeps active job and B/C/ungrouped
      await queue.deleteGroup('A');
      unsubscribe();
      expect(removedEvents).toContain('a-wait');
      expect(removedEvents).toContain(parkedA.id);
      expect(await queue.getGroupJobsCount('A')).toBe(0);
      expect(await queue.getGroupActiveCount('A')).toBe(1);
      expect(await queue.getJob('a-wait')).toBeNull();
      expect(await queue.getJob(parkedA.id)).toBeNull();
      expect(await queue.getGroupJobsCount('B')).toBe(1);
      expect(await queue.getGroupJobsCount('C')).toBe(1);

      // Unique key & custom jobId from deleted pending job in A can be reused immediately
      const readded = await queue.add(
        'job',
        { label: 'A-readded' },
        { group: { id: 'A' }, jobId: 'a-wait', deduplication: { id: 'dedup-a-wait' } }
      );
      expect(readded.id).toBe('a-wait');
      await queue.deleteGroup('A');

      // deleteGroups() wipes all pending grouped jobs across B & C while preserving ungrouped & active A
      await queue.deleteGroups();
      expect(await queue.getGroupsJobsCount()).toBe(0);
      expect(await queue.getGroupsCount()).toBe(0);
      expect(await queue.getGroupActiveCount('A')).toBe(1);
      expect(await queue.getGroupConcurrency('B')).toBeNull();
      expect(await queue.getWaitingCount()).toBe(1);
      const remaining = await queue.getWaitingAsync();
      expect(remaining.map((job) => job.data.label)).toEqual(['ungrouped']);
    });

    test('manages group metadata with getGroupMeta, removeGroupMeta, and deleteGroupConcurrency', async () => {
      const { queue } = setup('meta');

      expect(await queue.getGroupMeta('alpha')).toEqual({});
      expect(await queue.removeGroupMeta('alpha')).toBe(0);
      expect(await queue.deleteGroupConcurrency('alpha')).toBe(0);

      await queue.setGroupConcurrency('alpha', 3);
      await queue.setGroupRateLimit('alpha', 10, 5_000);
      expect(await queue.getGroupMeta('alpha')).toEqual({
        concurrency: 3,
        limit: { max: 10, duration: 5_000 },
      });

      expect(await queue.deleteGroupConcurrency('alpha')).toBe(1);
      expect(await queue.deleteGroupConcurrency('alpha')).toBe(0);
      expect(await queue.getGroupMeta('alpha')).toEqual({
        limit: { max: 10, duration: 5_000 },
      });

      expect(await queue.removeGroupMeta('alpha')).toBe(1);
      expect(await queue.removeGroupMeta('alpha')).toBe(0);
      expect(await queue.getGroupMeta('alpha')).toEqual({});

      // Concurrency TTL expiration is honored by getGroupMeta
      await queue.setGroupConcurrency(99, 2, { ttlSeconds: 0.3 });
      expect(await queue.getGroupMeta(99)).toEqual({ concurrency: 2 });
      await waitUntil(
        async () => Object.keys(await queue.getGroupMeta(99)).length === 0,
        'group 99 concurrency TTL expiry in getGroupMeta',
        3_000
      );
      expect(await queue.getGroupMeta(99)).toEqual({});
    });

    test('removeOrphanedJobs returns 0 on healthy queue and removes real injected orphans', async () => {
      const dbPath = makeTempDb(`orphans-${mode}`);
      const { name, queue, manager } = setup('orphans', dbPath);

      await queue.add('job', { label: 'healthy' }, { durable: true, group: { id: 'G' } });
      expect(await queue.removeOrphanedJobs()).toBe(0);

      // Inject a real orphaned jobIndex entry pointing to a nonexistent job
      const idx = shardIndex(name);
      internalsOf(manager).jobIndex.set(jobId('orphan-idx-1'), {
        type: 'queue',
        shardIdx: idx,
        queueName: name,
      });

      // Inject a real orphaned job_results row directly into SQLite WAL
      const rawDb = new Database(dbPath);
      try {
        rawDb
          .prepare('INSERT INTO job_results (job_id, result, completed_at) VALUES (?, ?, ?)')
          .run('orphan-sqlite-res-1', new Uint8Array([0]), Date.now());
      } finally {
        rawDb.close();
      }

      const removed = await queue.removeOrphanedJobs(10);
      expect(removed).toBe(2);
      expect(internalsOf(manager).jobIndex.has(jobId('orphan-idx-1'))).toBe(false);
      expect(await queue.removeOrphanedJobs()).toBe(0);
      expect(await queue.getGroupJobsCount('G')).toBe(1);

      // Must NOT drop a transitioning loc.type === 'processing' entry on a single observation
      // (ackJob removes from processingShards under processingLocks before acquiring shardLocks).
      const transitioningId = jobId('in-flight-ack-transition');
      internalsOf(manager).jobIndex.set(transitioningId, {
        type: 'processing',
        shardIdx: 0,
        queueName: name,
      });
      expect(await queue.removeOrphanedJobs(10)).toBe(0);
      expect(internalsOf(manager).jobIndex.get(transitioningId)?.type).toBe('processing');
      internalsOf(manager).jobIndex.delete(transitioningId);
    });

    test('repairMaxedGroup reconciles phantom holders, updates concurrency, and wakes waiting pulls', async () => {
      const { name, queue, manager } = setup('repair-maxed');

      await queue.add('job', { label: 'blocked-1' }, { group: { id: 'stuck' } });
      await queue.setGroupConcurrency('stuck', 1);

      // Inject a phantom active holder not present in processingShards
      const shard = internalsOf(manager).shards[shardIndex(name)];
      shard.activateGroup(name, 'stuck', jobId('phantom-holder-1'));
      expect(await queue.getGroupActiveCount('stuck')).toBe(1);
      expect(await queue.getGroupStatus('stuck')).toBe(GroupStatus.Maxed);

      // Start a waiting puller that cannot pull while phantom holder holds the slot
      const waitingPull = manager.pullBatch(name, 1, 3_000, undefined, { concurrency: 1 });
      await Bun.sleep(30);

      await queue.repairMaxedGroup('stuck', 2);
      const pulled = await waitingPull;
      expect(pulled).toHaveLength(1);
      expect((pulled[0].data as { label: string }).label).toBe('blocked-1');
      expect(await queue.getGroupConcurrency('stuck')).toBe(2);
      expect(await queue.getGroupActiveCount('stuck')).toBe(1);
    });

    test('repairStalledKey reconciles orphaned stalled candidates and locks idempotently', async () => {
      const { name, queue, manager } = setup('repair-stalled');

      const orphanId = jobId('stale-lock-job');
      const internal = internalsOf(manager);
      internal.jobIndex.set(orphanId, {
        type: 'processing',
        shardIdx: 0,
        queueName: name,
      });
      internal.stalledCandidates.add(orphanId);
      internal.jobLocks.set(orphanId, {
        jobId: orphanId,
        token: 'orphan-token' as JobLock['token'],
        owner: 'dead-worker',
        createdAt: Date.now() - 60_000,
        expiresAt: Date.now() - 30_000,
        lastRenewalAt: Date.now() - 60_000,
        renewalCount: 0,
        ttl: 30_000,
      });

      await queue.repairStalledKey();
      expect(internal.stalledCandidates.has(orphanId)).toBe(false);
      expect(internal.jobLocks.has(orphanId)).toBe(false);

      // Idempotent second call
      await queue.repairStalledKey();

      // Reclaims an expired active lock on `queue`, wakes a waiting pull, and preserves
      // stale-worker fencing on the stall-retried queued job.
      const added = await queue.add('job', { label: 'lease-expired' }, { attempts: 3 });
      const { job: activeJob, token } = await manager.pullWithLock(name, 'worker-1', 0, 5_000);
      expect(activeJob).not.toBeNull();
      expect(token).not.toBeNull();
      expect(String(activeJob!.id)).toBe(added.id);

      // Expire the active lock and run repairStalledKey() while another worker waits.
      const activeLock = internal.jobLocks.get(activeJob!.id)!;
      activeLock.expiresAt = Date.now() - 10_000;

      // Case A: verify fencing stays intact after repairStalledKey() reclaims the expired job
      await queue.repairStalledKey();
      expect(await queue.getActiveCount()).toBe(0);
      expect(await queue.getWaitingCount()).toBe(1);

      // Second repairStalledKey() must NOT wipe stall-retry fencing on the queued retry job:
      // both a tokenless ACK and a wrong-token ACK must remain rejected/ignored.
      await queue.repairStalledKey();
      const tokenlessAckRejected = await manager
        .ack(activeJob!.id, { bad: true })
        .then(() => false)
        .catch(() => true);
      expect(tokenlessAckRejected).toBe(true);
      expect(await queue.getWaitingCount()).toBe(1);
      const staleAckRejected = await manager
        .ack(activeJob!.id, { bad: true }, 'wrong-stale-token')
        .then(() => false)
        .catch(() => true);
      expect(staleAckRejected).toBe(true);
      expect(await queue.getWaitingCount()).toBe(1);

      // Case B: verify repairStalledKey() wakes a sleeping puller immediately on reclaim.
      const { job: secondPull } = await manager.pullWithLock(name, 'worker-2', 0, 5_000);
      expect(secondPull).not.toBeNull();
      internal.jobLocks.get(secondPull!.id)!.expiresAt = Date.now() - 10_000;
      const waitingPull = manager.pullBatch(name, 1, 3_000);
      await Bun.sleep(30);
      await queue.repairStalledKey();
      const reclaimed = await waitingPull;
      expect(reclaimed).toHaveLength(1);
      expect(String(reclaimed[0].id)).toBe(added.id);
    });

    test('getVersion returns bunqueue:<VERSION> and obliterate enforces force: false when active jobs exist', async () => {
      const { name, queue, manager } = setup('version-obliterate');

      expect(await queue.getVersion()).toBe(`bunqueue:${VERSION}`);

      await queue.add('job', { label: 'running' });
      const active = await manager.pull(name, 0);
      expect(active).not.toBeNull();

      await expect(queue.obliterateAsync({ force: false })).rejects.toThrow(
        'Cannot obliterate queue with active jobs'
      );
      if (mode === 'embedded') {
        expect(() => queue.obliterate({ force: false })).toThrow(
          'Cannot obliterate queue with active jobs'
        );
      }
      expect(await queue.getActiveCount()).toBe(1);

      await queue.obliterateAsync({ force: true });
      expect(await queue.getActiveCount()).toBe(0);
      expect(await queue.countAsync()).toBe(0);
    });
  });
}

describe('v7 QueueGroups SQLite durability', () => {
  test('deleteGroup deletes SQLite row before RAM mutation and still emits Removed for prior removals on mid-loop failure', async () => {
    const manager = new QueueManager({ dataPath: ':memory:' });
    const name = uniqueQueue('sqlite-delete-failure');
    try {
      const j1 = await manager.push(name, {
        data: { label: 'first' },
        durable: true,
        groupId: 'G',
      });
      const j2 = await manager.push(name, {
        data: { label: 'second' },
        durable: true,
        groupId: 'G',
      });

      const removedEvents: string[] = [];
      const unsubscribe = manager.subscribe((event) => {
        if (event.queue === name && event.eventType === 'removed') {
          removedEvents.push(String(event.jobId));
        }
      });

      const db = (manager as unknown as { storage: { db: { exec(sql: string): void } } }).storage
        .db;
      const safeId = String(j2.id).replaceAll("'", "''");
      db.exec(`
        CREATE TEMP TRIGGER fail_second_group_job_delete
        BEFORE DELETE ON jobs
        WHEN OLD.id = '${safeId}'
        BEGIN
          SELECT RAISE(ABORT, 'injected job delete failure');
        END
      `);

      await expect(manager.deleteGroup(name, 'G')).rejects.toThrow('injected job delete failure');
      // Already-removed j1 must have broadcast EventType.Removed via finally;
      // j2 whose SQLite DELETE threw must remain intact in RAM.
      expect(removedEvents).toContain(String(j1.id));
      expect(removedEvents).not.toContain(String(j2.id));
      expect(await manager.getGroupJobsCount(name, 'G')).toBe(1);
      expect(await manager.getJobState(j2.id)).toBe('waiting');

      db.exec('DROP TRIGGER IF EXISTS temp.fail_second_group_job_delete');
      await manager.deleteGroup(name, 'G');
      unsubscribe();
      expect(removedEvents).toContain(String(j2.id));
      expect(await manager.getGroupJobsCount(name, 'G')).toBe(0);
    } finally {
      manager.shutdown();
    }
  });
});
