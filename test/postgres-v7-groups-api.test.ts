import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { GroupStatus, Queue } from '../src/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { VERSION } from '../src/shared/version';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const value = `test-v7-groups-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function cleanupNamespace(url: string, value: string): Promise<void> {
  const sql = new SQL(url, { max: 2 });
  try {
    for (const table of [
      'bunqueue_job_logs',
      'bunqueue_job_streams',
      'bunqueue_repeat_links',
      'bunqueue_flow_failures',
      'bunqueue_dependencies',
      'bunqueue_completions',
      'bunqueue_jobs',
      'bunqueue_group_state',
      'bunqueue_queue_state',
      'bunqueue_event_prune_watermarks',
      'bunqueue_events',
      'bunqueue_event_commits',
      'bunqueue_brokers',
    ]) {
      await sql.unsafe(`DELETE FROM ${table} WHERE namespace = $1`, [value]);
    }
  } finally {
    await sql.close({ timeout: 5 });
  }
}

async function startPostgresTcp(label: string) {
  const ns = nextNamespace(label);
  const manager = new PostgresQueueManager({
    postgres: { url: postgresUrl!, namespace: ns, brokerId: `broker-${label}` },
  });
  await manager.waitUntilReady();
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  const queues: Queue<unknown>[] = [];
  const makeQueue = <T = { label: string }>(name: string): Queue<T> => {
    const q = new Queue<T>(name, {
      autoBatch: { enabled: false },
      connection: { host: '127.0.0.1', port: server.server.port, pingInterval: 0, poolSize: 1 },
      embedded: false,
    });
    queues.push(q as Queue<unknown>);
    return q;
  };
  const close = async () => {
    for (const q of queues) q.close();
    server.stop();
    await manager.shutdownPostgres();
  };
  return { ns, manager, server, makeQueue, close };
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) await cleanupNamespace(postgresUrl, ns);
});

describe('PostgreSQL v7 QueueGroups API', () => {
  test.skipIf(!postgresUrl)(
    'enforces status precedence, worker last_worker_concurrency tracking, discovery, and pagination',
    async () => {
      const ctx = await startPostgresTcp('status-discovery');
      try {
        const name = 'pg-groups-status';
        const queue = ctx.makeQueue<{ label: string }>(name);

        expect(await queue.getGroupStatus('absent')).toBeNull();

        // g1: paused (2 pending)
        await queue.add('job', { label: 'g1-1' }, { group: { id: 'g1' } });
        await queue.add('job', { label: 'g1-2' }, { group: { id: 'g1' } });
        await queue.pauseGroup('g1');

        // g2: limited via manual rate limit (1 pending)
        await queue.add('job', { label: 'g2-1' }, { group: { id: 'g2' } });
        await ctx.manager.rateLimitGroup(name, 'g2', 60_000);

        // g3: maxed via worker group.concurrency persisted to last_worker_concurrency (1 active, 2 pending)
        await queue.add('job', { label: 'g3-1' }, { group: { id: 'g3' } });
        await queue.add('job', { label: 'g3-2' }, { group: { id: 'g3' } });
        await queue.add('job', { label: 'g3-3' }, { group: { id: 'g3' } });
        const [activeG3] = await ctx.manager.pullBatch(name, 1, 0, undefined, {
          affinity: 'g3',
          concurrency: 1,
        });
        expect(activeG3).toBeDefined();

        // g4: waiting (3 pending)
        await queue.add('job', { label: 'g4-1' }, { group: { id: 'g4' } });
        await queue.add('job', { label: 'g4-2' }, { group: { id: 'g4' } });
        await queue.add('job', { label: 'g4-3' }, { group: { id: 'g4' } });

        // g5: exhausted rate window -> limited (1 pending remaining)
        await queue.setGroupRateLimit('g5', 1, 60_000);
        await queue.add('job', { label: 'g5-1' }, { group: { id: 'g5' } });
        await queue.add('job', { label: 'g5-2' }, { group: { id: 'g5' } });
        const [activeG5] = await ctx.manager.pullBatch(name, 1, 0, undefined, {
          affinity: 'g5',
          limit: { max: 5, duration: 60_000 },
        });
        expect(activeG5).toBeDefined();
        await ctx.manager.ack(activeG5.id, {});

        expect(await queue.getGroupStatus('g1')).toBe(GroupStatus.Paused);
        expect(await queue.getGroupStatus('g2')).toBe(GroupStatus.Limited);
        expect(await queue.getGroupStatus('g3')).toBe(GroupStatus.Maxed);
        expect(await queue.getGroupStatus('g4')).toBe(GroupStatus.Waiting);
        expect(await queue.getGroupStatus('g5')).toBe(GroupStatus.Limited);

        // Precedence check on g3: maxed -> limited -> paused
        await ctx.manager.rateLimitGroup(name, 'g3', 60_000);
        expect(await queue.getGroupStatus('g3')).toBe(GroupStatus.Limited);
        await queue.pauseGroup('g3');
        expect(await queue.getGroupStatus('g3')).toBe(GroupStatus.Paused);
        await queue.resumeGroup('g3');

        expect(await queue.getGroupsCount()).toBe(5);
        expect(await queue.getGroupsCountByStatus()).toEqual({
          limited: 3,
          maxed: 0,
          paused: 1,
          waiting: 1,
        });
        expect(await queue.getGroups(0, 1)).toEqual([
          { id: 'g1', status: GroupStatus.Paused },
          { id: 'g2', status: GroupStatus.Limited },
        ]);
        expect(await queue.getGroups(2, 4)).toEqual([
          { id: 'g3', status: GroupStatus.Limited },
          { id: 'g4', status: GroupStatus.Waiting },
          { id: 'g5', status: GroupStatus.Limited },
        ]);
        expect(await queue.getGroupsByStatus(GroupStatus.Limited, 0, 1)).toEqual([
          { id: 'g2', count: 1 },
          { id: 'g3', count: 2 },
        ]);
      } finally {
        await ctx.close();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'supports getGroupJobs ordering, priority counts, meta, and group deletion',
    async () => {
      const ctx = await startPostgresTcp('jobs-meta-delete');
      try {
        const name = 'pg-groups-ops';
        const queue = ctx.makeQueue<{ label: string }>(name);

        await queue.add('plain', { label: 'ungrouped' });
        await queue.add('job', { label: 'low' }, { group: { id: 12, priority: 9 } });
        await queue.add('job', { label: 'high-1' }, { group: { id: 12, priority: 1 } });
        await queue.add('job', { label: 'high-2' }, { group: { id: 12, priority: 1 } });
        await queue.add('job', { label: 'other' }, { group: { id: 'other' } });

        const jobs = await queue.getGroupJobs(12);
        expect(jobs.map((job) => job.data.label)).toEqual(['high-1', 'high-2', 'low']);
        expect(jobs.every((job) => job.gid === '12')).toBe(true);
        expect((await queue.getGroupJobs('12', 1, 2)).map((job) => job.data.label)).toEqual([
          'high-2',
          'low',
        ]);

        expect(await queue.getCountsPerPriorityForGroup(12)).toEqual({ '1': 2, '9': 1 });
        expect(await queue.getCountsPerPriorityForGroup('12', [0, 1, 5, 9])).toEqual({
          '0': 0,
          '1': 2,
          '5': 0,
          '9': 1,
        });

        // Meta & concurrency delete
        expect(await queue.getGroupMeta(12)).toEqual({});
        expect(await queue.removeGroupMeta(12)).toBe(0);
        await queue.setGroupConcurrency(12, 3);
        await queue.setGroupRateLimit(12, 5, 10_000);
        expect(await queue.getGroupMeta(12)).toEqual({
          concurrency: 3,
          limit: { max: 5, duration: 10_000 },
        });
        expect(await queue.deleteGroupConcurrency(12)).toBe(1);
        expect(await queue.getGroupMeta(12)).toEqual({ limit: { max: 5, duration: 10_000 } });
        expect(await queue.removeGroupMeta(12)).toBe(1);
        expect(await queue.removeGroupMeta(12)).toBe(0);
        expect(await queue.getGroupMeta(12)).toEqual({});

        // Pull one job from group 12, then deleteGroup(12) keeps active job and deletes pending jobs
        const [active] = await ctx.manager.pullBatch(name, 1, 0, undefined, { affinity: '12' });
        expect((active.data as { label: string }).label).toBe('high-1');
        await queue.deleteGroup(12);
        expect(await queue.getGroupJobsCount(12)).toBe(0);
        expect(await queue.getGroupActiveCount(12)).toBe(1);
        expect(await queue.getGroupJobsCount('other')).toBe(1);

        // deleteGroups() wipes pending grouped jobs while preserving ungrouped & active jobs
        await queue.deleteGroups();
        expect(await queue.getGroupsJobsCount()).toBe(0);
        expect(await queue.getGroupActiveCount(12)).toBe(1);
        expect(await queue.getWaitingCount()).toBe(1);
      } finally {
        await ctx.close();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'supports removeOrphanedJobs, repairMaxedGroup, repairStalledKey, getVersion, and obliterate force: false',
    async () => {
      const ctx = await startPostgresTcp('maintenance');
      const sql = new SQL(postgresUrl!, { max: 2 });
      try {
        const name = 'pg-groups-maint';
        const queue = ctx.makeQueue<{ label: string }>(name);

        expect(await queue.getVersion()).toBe(`bunqueue:${VERSION}`);
        expect(await queue.removeOrphanedJobs()).toBe(0);

        // Inject real orphaned rows in bunqueue_dependencies, bunqueue_repeat_links, bunqueue_job_logs
        await sql`
          INSERT INTO bunqueue_dependencies (namespace, job_id, dependency_id)
          VALUES (${ctx.ns}, 'orphan-dep-job', 'missing-dep')
        `;
        await sql`
          INSERT INTO bunqueue_repeat_links (namespace, original_id, successor_id)
          VALUES (${ctx.ns}, 'orphan-orig', 'orphan-succ')
        `;
        await sql`
          INSERT INTO bunqueue_job_logs (namespace, job_id, timestamp, level, message)
          VALUES (${ctx.ns}, 'orphan-log-job', ${Date.now()}, 'info', 'stale')
        `;
        expect(await queue.removeOrphanedJobs(10)).toBe(3);
        expect(await queue.removeOrphanedJobs(10)).toBe(0);

        // repairMaxedGroup updates concurrency and clears expired flags + wakes waiting pulls
        await queue.add('job', { label: 'm1' }, { group: { id: 'repair-g' } });
        await queue.add('job', { label: 'm2' }, { group: { id: 'repair-g' } });
        await queue.setGroupConcurrency('repair-g', 1);
        const [first] = await ctx.manager.pullBatch(name, 1, 0, undefined, {
          affinity: 'repair-g',
          concurrency: 1,
        });
        expect(first).toBeDefined();
        expect(await queue.getGroupStatus('repair-g')).toBe(GroupStatus.Maxed);

        const waitingPull = ctx.manager.pullBatch(name, 1, 3_000, undefined, {
          affinity: 'repair-g',
          concurrency: 1,
        });
        await Bun.sleep(50);
        await queue.repairMaxedGroup('repair-g', 2);
        const [second] = await waitingPull;
        expect(second).toBeDefined();
        expect((second.data as { label: string }).label).toBe('m2');
        expect(await queue.getGroupConcurrency('repair-g')).toBe(2);

        // obliterateAsync({ force: false }) rejects while active jobs exist AND preserves
        // active concurrency TTL wakeups for the queue.
        await queue.add('job', { label: 'ttl-1' }, { group: { id: 'ttl-keep' } });
        await queue.add('job', { label: 'ttl-2' }, { group: { id: 'ttl-keep' } });
        await queue.setGroupConcurrency('ttl-keep', 1, { ttlSeconds: 0.35 });
        const [ttlActive] = await ctx.manager.pullBatch(name, 1, 0, undefined, {
          affinity: 'ttl-keep',
          concurrency: 2,
        });
        expect(ttlActive).toBeDefined();

        const ttlWaitingPull = ctx.manager.pullBatch(name, 1, 3_000, undefined, {
          affinity: 'ttl-keep',
          concurrency: 2,
        });
        await Bun.sleep(40);
        await expect(queue.obliterateAsync({ force: false })).rejects.toThrow(
          'Cannot obliterate queue with active jobs'
        );
        // The failed obliterate must NOT have cancelled the TTL expiry wake timer.
        const [ttlReleased] = await ttlWaitingPull;
        expect(ttlReleased).toBeDefined();
        expect((ttlReleased.data as { label: string }).label).toBe('ttl-2');

        // Force lease expiry in PostgreSQL and call repairStalledKey()
        await sql`
          UPDATE bunqueue_jobs
          SET lease_until = ${Date.now() - 10_000}
          WHERE namespace = ${ctx.ns} AND queue = ${name} AND state = 'active'
        `;
        await queue.repairStalledKey();
        // Idempotent second call
        await queue.repairStalledKey();
        expect(await queue.getActiveCount()).toBe(0);

        // Now obliterateAsync({ force: false }) succeeds
        await queue.obliterateAsync({ force: false });
        expect(await queue.countAsync()).toBe(0);
      } finally {
        await Promise.allSettled([ctx.close(), sql.close({ timeout: 5 })]);
      }
    },
    30_000
  );
});
