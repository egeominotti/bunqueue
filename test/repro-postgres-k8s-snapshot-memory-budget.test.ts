import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { PostgresQueueSnapshot } from '../src/application/postgres-queue-manager/snapshot';
import { BoundedResultCache } from '../src/application/postgres-queue-manager/snapshotBytes';
import { createJob, jobId } from '../src/domain/types/job';
import type { PostgresStoredJob } from '../src/infrastructure/persistence/postgres';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-k8s-mem-budget-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanupPostgresNamespace(postgresUrl, value);
});

describe('PostgreSQL broker bounded completed-payload memory budget (K8s OOMKill regression)', () => {
  test.skipIf(!postgresUrl)(
    'boots and refreshes cleanly under maxSnapshotPayloadBytes with large completed history while preserving exact counts',
    async () => {
      const ns = namespace('oom-budget');
      const queue = 'large-payloads';
      const payload = 'x'.repeat(32 * 1024); // 32 KiB payload per job
      const totalCompleted = 20; // ~640 KiB raw > 512 KiB maxSnapshotPayloadBytes!

      const writer = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'budget-writer',
          pollIntervalMs: 25,
          maxSnapshotPayloadBytes: 512 * 1024,
        },
      });
      let reader: PostgresQueueManager | null = null;

      try {
        await writer.waitUntilReady();

        // Complete 20 large jobs (~640 KiB total completed payloads) + leave 2 small waiting jobs.
        for (let i = 0; i < totalCompleted; i++) {
          const job = await writer.push(queue, { data: { i, payload } });
          const claimed = await writer.pullWithLock(queue, 'worker-large', 0, 30_000);
          expect(claimed.job?.id).toBe(job.id);
          await writer.ack(job.id, { ok: true, i }, claimed.token!);
        }
        await writer.push(queue, { data: { small: 1 } });
        await writer.push(queue, { data: { small: 2 } });

        // Live broker must have evicted older large completed jobs from its RAM cache while keeping exact counts.
        expect(writer.getCompletedJobs().size).toBeLessThan(totalCompleted);
        expect(writer.getQueueJobCounts(queue)).toMatchObject({
          waiting: 2,
          completed: totalCompleted,
        });

        await writer.shutdownPostgres();

        // Cold-boot a fresh broker with the same tight 512 KiB snapshot payload budget.
        // Without byte-bounded completed retention, this throws maxSnapshotPayloadBytes (or OOMKills in K8s!).
        reader = new PostgresQueueManager({
          postgres: {
            url: postgresUrl!,
            namespace: ns,
            brokerId: 'budget-reader',
            pollIntervalMs: 25,
            maxSnapshotPayloadBytes: 512 * 1024,
          },
        });
        await reader.waitUntilReady();

        // Completed rows retained in RAM must be strictly bounded by byte budget (< 20).
        expect(reader.getCompletedJobs().size).toBeLessThan(totalCompleted);
        // Both sync snapshot counts and durable DB counts MUST be exact (20 completed, 2 waiting).
        expect(reader.getQueueJobCounts(queue)).toMatchObject({
          waiting: 2,
          completed: totalCompleted,
        });
        expect(await reader.getQueueJobCountsDurable(queue)).toMatchObject({
          waiting: 2,
          completed: totalCompleted,
        });

        // Queue-level read-model refresh (triggered by pause/resume/clean/invalidation) MUST also
        // respect the completed byte budget and preserve exact counts!
        await reader.pauseDurable(queue, true);
        expect(reader.getCompletedJobs().size).toBeLessThan(totalCompleted);
        expect(reader.getQueueJobCounts(queue)).toMatchObject({
          waiting: 2,
          completed: totalCompleted,
        });
        await reader.pauseDurable(queue, false);
        expect(reader.getStorageStatus().error).toBeNull();
      } finally {
        await Promise.allSettled([
          writer.shutdownPostgres(),
          ...(reader ? [reader.shutdownPostgres()] : []),
        ]);
      }
    },
    30_000
  );

  test('BoundedResultCache.deleteQueue removes all matching entries while preserving kept and other-queue entries', () => {
    const cache = new BoundedResultCache(10, 10_000);
    const a1 = jobId('a1');
    const a2 = jobId('a2');
    const a3 = jobId('a3');
    const aKeep = jobId('a-keep');
    const b1 = jobId('b1');
    cache.set(a1, 'q1', 'x'.repeat(100));
    cache.set(a2, 'q1', 'x'.repeat(100));
    cache.set(a3, 'q1', 'x'.repeat(100));
    cache.set(aKeep, 'q1', 'x'.repeat(100));
    cache.set(b1, 'q2', 'x'.repeat(100));

    cache.deleteQueue('q1', (id) => id === aKeep);

    expect(cache.has(a1)).toBe(false);
    expect(cache.has(a2)).toBe(false);
    expect(cache.has(a3)).toBe(false);
    expect(cache.has(aKeep)).toBe(true);
    expect(cache.has(b1)).toBe(true);
    expect([...cache.keys()].sort()).toEqual([aKeep, b1]);
  });

  test('BoundedResultCache reclaims bytes on LRU count eviction so cache never collapses to zero', () => {
    const cache = new BoundedResultCache(3, 500);
    for (let i = 0; i < 12; i++) {
      cache.set(jobId(`item-${i}`), 'q', 'x'.repeat(100));
    }
    expect([...cache.keys()].length).toBe(3);

    // After 12x100B inserts (only 3 retained = 300B), a 300B entry must fit (evicting 1 old 100B -> 500B total).
    const big = jobId('big-300');
    cache.set(big, 'q', 'y'.repeat(300));
    expect(cache.has(big)).toBe(true);
    expect([...cache.keys()].length).toBeGreaterThanOrEqual(2);

    // Non-positive maxItems must be a safe no-op.
    const disabled = new BoundedResultCache(-1, 500);
    disabled.set(jobId('ignored'), 'q', 'ok');
    expect(disabled.has(jobId('ignored'))).toBe(false);
  });

  test('PostgresQueueSnapshot preserves healthy completed cache on oversized row and avoids double-counting evicted rows', () => {
    const completedRow = (id: string, data: unknown, completedAt: number): PostgresStoredJob => ({
      job: { ...createJob(jobId(id), 'q', { data }, completedAt - 10), completedAt },
      state: 'completed',
      result: null,
      error: null,
      dlqEntry: null,
      dlqRetryState: null,
      token: null,
      leaseOwner: null,
      leaseBrokerId: null,
      leaseUntil: null,
      leaseRenewals: 0,
      version: 1,
    });

    // 1. Oversized single row must NOT wipe healthy small cached completed rows or double-count on duplicate put.
    const snap = new PostgresQueueSnapshot(10, 10, 1_000);
    const s1 = completedRow('s1', 'a', 100);
    const s2 = completedRow('s2', 'b', 200);
    const s3 = completedRow('s3', 'c', 300);
    snap.put(s1);
    snap.put(s2);
    snap.put(s3);
    expect(snap.counts('q').completed).toBe(3);

    const oversized = completedRow('big', 'z'.repeat(2_000), 400);
    snap.put(oversized);
    expect(snap.get(s1.job.id)).not.toBeNull();
    expect(snap.get(s2.job.id)).not.toBeNull();
    expect(snap.get(s3.job.id)).not.toBeNull();
    expect(snap.get(oversized.job.id)).toBeNull();
    expect(snap.counts('q').completed).toBe(4);

    // Duplicate put of the same oversized completed row must NOT inflate evictedCompleted to 5.
    snap.put(oversized);
    expect(snap.counts('q').completed).toBe(4);

    // 2. Re-reading a live-evicted completed row via reconcile() must NOT inflate completed count.
    const smallCap = new PostgresQueueSnapshot(2, 10, 100_000);
    const r1 = completedRow('r1', '1', 100);
    const r2 = completedRow('r2', '2', 200);
    const r3 = completedRow('r3', '3', 300);
    smallCap.put(r1);
    smallCap.put(r2);
    smallCap.put(r3);
    expect(smallCap.counts('q').completed).toBe(3);
    expect(smallCap.get(r1.job.id)).toBeNull();

    smallCap.reconcile(r1.job.id, r1, null);
    expect(smallCap.counts('q').completed).toBe(3);
    smallCap.reconcile(r2.job.id, r2, null);
    expect(smallCap.counts('q').completed).toBe(3);

    // 3. Re-reading a startup-hydrated evicted completed row via reconcile() must NOT inflate count.
    const hydrated = new PostgresQueueSnapshot(2, 10, 100_000);
    hydrated.hydrate([r2, r3], new Map([['q', 3]]));
    expect(hydrated.counts('q').completed).toBe(3);
    hydrated.reconcile(r1.job.id, r1, null);
    expect(hydrated.counts('q').completed).toBe(3);

    // 4. maxCompletedJobs = 0 + same-ms new completion after hydrate must increment count (5 -> 6).
    const now = Date.now();
    const zeroCap = new PostgresQueueSnapshot(0, 10, 100_000);
    zeroCap.hydrate([], new Map([['q', 5]]));
    zeroCap.put(completedRow('new-same-ms', 'ok', now));
    expect(zeroCap.counts('q').completed).toBe(6);

    // 5. Multi-queue hydrate with 0 retained completed rows on qQuiet: both active->completed and
    //    PG-clock-behind-broker new completions must increment count (5 -> 6 -> 7).
    const multiRow = (
      id: string,
      queue: string,
      state: PostgresStoredJob['state'],
      completedAt: number | null
    ): PostgresStoredJob => ({
      job: {
        ...createJob(jobId(id), queue, { data: 'ok' }, now - 20),
        ...(completedAt !== null ? { completedAt } : {}),
      },
      state,
      result: null,
      error: null,
      dlqEntry: null,
      dlqRetryState: null,
      token: null,
      leaseOwner: null,
      leaseBrokerId: null,
      leaseUntil: null,
      leaseRenewals: 0,
      version: 1,
    });
    const multi = new PostgresQueueSnapshot(2, 10, 100_000);
    const activeQuiet = multiRow('quiet-active', 'qQuiet', 'active', null);
    multi.hydrate(
      [
        multiRow('busy-1', 'qBusy', 'completed', now - 100),
        multiRow('busy-2', 'qBusy', 'completed', now - 90),
        activeQuiet,
      ],
      new Map([
        ['qBusy', 2],
        ['qQuiet', 5],
      ])
    );
    multi.put(multiRow('quiet-active', 'qQuiet', 'completed', now));
    expect(multi.counts('qQuiet').completed).toBe(6);
    multi.put(multiRow('quiet-skew', 'qQuiet', 'completed', now - 5));
    expect(multi.counts('qQuiet').completed).toBe(7);

    // 6. reconcileCompletedCount dropping evicted to 0 must invalidate stale knownIds so a delayed
    //    remove(oldEvictedId) cannot decrement a later eviction's count.
    const rec = new PostgresQueueSnapshot(2, 10, 100_000);
    const k1 = completedRow('k1', '1', 100);
    const k2 = completedRow('k2', '2', 200);
    const k3 = completedRow('k3', '3', 300);
    const k4 = completedRow('k4', '4', 400);
    rec.put(k1);
    rec.put(k2);
    rec.put(k3);
    expect(rec.counts('q').completed).toBe(3);
    rec.reconcileCompletedCount('q', 2);
    expect(rec.counts('q').completed).toBe(2);
    rec.put(k4);
    expect(rec.counts('q').completed).toBe(3);
    rec.remove(k1.job.id);
    expect(rec.counts('q').completed).toBe(3);

    // 7. Partial reconcileCompletedCount (evicted 2 -> 1) + remove(k1) hitting 0 must clear residual
    //    evicted IDs (k2) so a delayed remove(k2) cannot under-count a subsequent eviction (k5).
    const partial = new PostgresQueueSnapshot(2, 10, 100_000);
    const p1 = completedRow('p1', '1', 100);
    const p2 = completedRow('p2', '2', 200);
    const p3 = completedRow('p3', '3', 300);
    const p4 = completedRow('p4', '4', 400);
    const p5 = completedRow('p5', '5', 500);
    partial.put(p1);
    partial.put(p2);
    partial.put(p3);
    partial.put(p4);
    expect(partial.counts('q').completed).toBe(4);
    partial.reconcileCompletedCount('q', 3);
    expect(partial.counts('q').completed).toBe(3);
    partial.remove(p1.job.id);
    expect(partial.counts('q').completed).toBe(2);
    partial.put(p5);
    expect(partial.counts('q').completed).toBe(3);
    partial.remove(p2.job.id);
    expect(partial.counts('q').completed).toBe(3);
  });

  test('PostgresQueueSnapshot.reconcileCompletedCount does not resurrect an obliterated queue or leak tracker state', () => {
    const snap = new PostgresQueueSnapshot(2, 10, 100_000);
    snap.removeQueue('ghost');
    expect(snap.queueNames()).not.toContain('ghost');

    // Simulates repeated in-flight getQueueJobCountsDurable() probes for unknown/obliterated queues.
    snap.reconcileCompletedCount('ghost', 42);
    for (let i = 0; i < 200; i++) snap.reconcileCompletedCount(`unknown-${i}`, 0);
    expect(snap.queueNames()).not.toContain('ghost');
    expect(snap.counts('ghost').completed).toBe(0);

    // Ephemeral queue create + eviction + removeQueue cycles must leave zero residual tracker state.
    for (let i = 0; i < 50; i++) {
      const q = `ephemeral-${i}`;
      for (let j = 0; j < 3; j++) {
        snap.put({
          job: { ...createJob(jobId(`${q}-${j}`), q, { data: j }, 100 + j), completedAt: 110 + j },
          state: 'completed',
          result: null,
          error: null,
          dlqEntry: null,
          dlqRetryState: null,
          token: null,
          leaseOwner: null,
          leaseBrokerId: null,
          leaseUntil: null,
          leaseRenewals: 0,
          version: 1,
        });
      }
      snap.removeQueue(q);
    }

    const evicted = Reflect.get(snap, 'evicted') as {
      counts: Map<string, number>;
      knownIds: Map<string, unknown>;
      knownByQueue?: Map<string, Set<unknown>>;
      generations?: Map<string, number>;
      hydratedFloors: Map<string, unknown>;
    };
    expect(evicted.counts.size).toBe(0);
    expect(evicted.knownIds.size).toBe(0);
    expect(evicted.hydratedFloors.size).toBe(0);
    expect(evicted.knownByQueue?.size ?? 0).toBe(0);
    expect(evicted.generations?.size ?? 0).toBe(0);
  });
});
