/**
 * Regression test for Proxmox Soak v3 tc netem finding (13:08:33Z & 13:30:25-13:30:51Z):
 * 1) Active multi-step PostgreSQL event-stream drain (convergeEventRetention + watermarks +
 *    journal reads) under elevated WAN latency (each SQL round-trip succeeding well below
 *    stallThresholdMs) must refresh liveness and never falsely report storage degraded / 503.
 * 2) Truly hung/blackholed SQL queries during event-stream drain must still trigger the
 *    exact stallThresholdMs degradation bound.
 * 3) A single slow broker holding the namespace-global `completion-retention` advisory lock
 *    longer than `lockTimeoutMs` must not cause healthy peers to hit 55P03 lock timeouts,
 *    degrade `/health` to 503, or shed TCP connections, and completion pruning must still
 *    converge once the lock releases.
 * 4) Multi-queue completion pruning must batch `completions-pruned` event inserts instead of
 *    issuing O(queues * 6) serial SQL round-trips while holding the global retention lock.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { createJob, jobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { postgresAdvisoryLockName } from '../src/infrastructure/persistence/postgres/advisoryLocks';
import { prunePostgresCompletionTombstones } from '../src/infrastructure/persistence/postgres/completionLifecycle';
import {
  POSTGRES_MAINTENANCE_CONTENDED,
  PostgresPostCommitMaintenance,
} from '../src/infrastructure/persistence/postgres/postCommitMaintenance';
import { PostgresStorageHealthTracker } from '../src/infrastructure/persistence/postgres/storageHealth';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { cleanupPostgresNamespace, deferred } from './support/postgres-event-race';
import { wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

interface DrainableStreamInternal {
  drain(): Promise<void>;
  readonly retentionQueues: Set<string>;
  subscription: { unlisten(): Promise<void> } | null;
  pollTimer: { clear(): void } | null;
}

async function pauseStoreEventStream(store: PostgresQueueStore): Promise<DrainableStreamInternal> {
  const stream = store.events as unknown as DrainableStreamInternal;
  stream.pollTimer?.clear();
  stream.pollTimer = null;
  await stream.subscription?.unlisten();
  stream.subscription = null;
  await stream.drain();
  return stream;
}

function isEventDrainQuery(sqlText: string): boolean {
  return (
    sqlText.includes('pg_try_advisory_xact_lock') ||
    sqlText.includes('bunqueue_event_retention') ||
    sqlText.includes('bunqueue_event_prune_watermarks') ||
    sqlText.includes('bunqueue_event_commits') ||
    sqlText.includes('bunqueue_events')
  );
}

describe('PostgreSQL event-stream progress liveness under elevated WAN latency', () => {
  afterAll(async () => {
    if (!postgresUrl) return;
    for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
  }, 30_000);

  test.skipIf(!postgresUrl)(
    'multi-queue convergeEventRetention + drain making steady SQL progress does not falsely degrade health',
    async () => {
      const ns = `repro-drain-progress-multi-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(ns);
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'repro-drain-b1',
        leaseDurationMs: 1_000,
        statementTimeoutMs: 1_000,
        maxQueueEvents: 5,
        pollIntervalMs: 60_000,
      });
      let origSql: SQL | null = null;
      const observedErrors: string[] = [];
      let poll: ReturnType<typeof setInterval> | null = null;
      try {
        await store.initialize();
        const stream = await pauseStoreEventStream(store);
        origSql = store.context.sql;
        // Inject 180ms per-query WAN latency (< 1000ms stallThresholdMs), while 4 queues +
        // watermark/journal scans total > 2000ms (> 1000ms stallThresholdMs) against real PG.
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onBegin: async () => {
            await Bun.sleep(180);
            return 'forward' as const;
          },
          onQuery: async (sqlText) => {
            if (isEventDrainQuery(sqlText)) await Bun.sleep(180);
            return 'forward' as const;
          },
        }).sql;

        for (const q of ['q1', 'q2', 'q3', 'q4']) stream.retentionQueues.add(q);
        poll = setInterval(() => {
          const h = store.health();
          if (!h.ok && h.error) observedErrors.push(h.error);
        }, 50);

        const startedAt = performance.now();
        await stream.drain();
        const elapsedMs = performance.now() - startedAt;
        expect(elapsedMs).toBeGreaterThan(1_100);
        expect(observedErrors).toEqual([]);
        expect(store.health().ok).toBe(true);
      } finally {
        if (poll) clearInterval(poll);
        if (origSql) store.context.sql = origSql;
        await store.close();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'single-queue multi-statement retention trim making steady SQL progress does not falsely degrade health',
    async () => {
      const ns = `repro-drain-progress-single-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(ns);
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'repro-drain-b2',
        leaseDurationMs: 1_000,
        statementTimeoutMs: 1_000,
        maxQueueEvents: 5,
        pollIntervalMs: 60_000,
      });
      const blocker = new SQL(postgresUrl!, { max: 1 });
      const retentionLock = postgresAdvisoryLockName('event-retention', ns, 'hot-queue');
      let lockHeld = false;
      let origSql: SQL | null = null;
      const observedErrors: string[] = [];
      let poll: ReturnType<typeof setInterval> | null = null;
      try {
        await store.initialize();
        const stream = await pauseStoreEventStream(store);

        // Hold the queue's event-retention lock while inserting 15 events so inline prune skips,
        // leaving real excess events in PG for stream.drain() to trim in one multi-statement tx.
        await blocker`SELECT pg_advisory_lock(hashtextextended(${retentionLock}, 0))`;
        lockHeld = true;
        await store.insertMany(
          Array.from({ length: 15 }, (_, i) =>
            createJob(jobId(`hot-ev-${i}`), 'hot-queue', { data: { i } })
          )
        );
        await blocker`SELECT pg_advisory_unlock(hashtextextended(${retentionLock}, 0))`;
        lockHeld = false;

        origSql = store.context.sql;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onBegin: async () => {
            await Bun.sleep(180);
            return 'forward' as const;
          },
          onQuery: async (sqlText) => {
            if (isEventDrainQuery(sqlText)) await Bun.sleep(180);
            return 'forward' as const;
          },
        }).sql;

        stream.retentionQueues.add('hot-queue');
        poll = setInterval(() => {
          const h = store.health();
          if (!h.ok && h.error) observedErrors.push(h.error);
        }, 50);

        const startedAt = performance.now();
        await stream.drain();
        const elapsedMs = performance.now() - startedAt;
        expect(elapsedMs).toBeGreaterThan(1_100);
        expect(observedErrors).toEqual([]);
        expect(store.health().ok).toBe(true);

        const [remaining] = await origSql<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_events
          WHERE namespace = ${ns} AND queue = 'hot-queue'
        `;
        expect(remaining.count).toBeLessThanOrEqual(5);
      } finally {
        if (poll) clearInterval(poll);
        if (origSql) store.context.sql = origSql;
        if (lockHeld) {
          await blocker`SELECT pg_advisory_unlock(hashtextextended(${retentionLock}, 0))`.catch(
            () => undefined
          );
        }
        await Promise.allSettled([store.close(), blocker.close({ timeout: 5 })]);
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'a genuinely hung/blackholed SQL query still trips the exact stallThresholdMs bound',
    async () => {
      const ns = `repro-drain-blackhole-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(ns);
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'repro-drain-b3',
        leaseDurationMs: 1_000,
        statementTimeoutMs: 1_000,
        pollIntervalMs: 60_000,
      });
      const gate = deferred<void>();
      let origSql: SQL | null = null;
      let drainPromise: Promise<void> | null = null;
      try {
        await store.initialize();
        const stream = await pauseStoreEventStream(store);
        origSql = store.context.sql;
        let hungOnce = false;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (!hungOnce && isEventDrainQuery(sqlText)) {
              hungOnce = true;
              return { beforeWait: gate.promise };
            }
            return 'forward';
          },
        }).sql;

        drainPromise = stream.drain();
        await Bun.sleep(1_150);
        expect(hungOnce).toBe(true);
        const stalled = store.health();
        expect(stalled.ok).toBe(false);
        expect(stalled.error).toContain('PostgreSQL event stream stalled for');

        store.context.sql = origSql;
        gate.resolve();
        await drainPromise;
        drainPromise = null;
        expect(store.health().ok).toBe(true);
      } finally {
        if (origSql) store.context.sql = origSql;
        gate.resolve();
        await drainPromise?.catch(() => undefined);
        await store.close();
      }
    },
    20_000
  );

  test('touchFlight is a no-op when no flight is active and refreshes an active flight without creating duplicates', () => {
    const tracker = new PostgresStorageHealthTracker({
      brokerId: 'touch-unit',
      namespace: 'touch-unit',
      leaseDurationMs: 1_000,
      statementTimeoutMs: 1_000,
    } as ResolvedPostgresStorageConfig);
    tracker.touchFlight('event-stream', 10_000);
    expect(tracker.snapshot(20_000).ok).toBe(true);

    tracker.beginFlight('event-stream', 'PostgreSQL event stream', 10_000);
    tracker.touchFlight('event-stream', 10_800);
    expect(tracker.snapshot(11_500).ok).toBe(true);
    expect(tracker.snapshot(11_800).ok).toBe(false);
    tracker.endFlight('event-stream');
    tracker.touchFlight('event-stream', 12_000);
    expect(tracker.snapshot(20_000).ok).toBe(true);
  });

  test('POSTGRES_MAINTENANCE_CONTENDED clears stale errors, defers retry without degrading, and cancels cleanly on close()', async () => {
    const reports: Array<{ subsystem: string; error: unknown }> = [];
    const maintenance = new PostgresPostCommitMaintenance(
      (subsystem, error) => reports.push({ subsystem, error }),
      40
    );
    let attempts = 0;
    await maintenance.run('completion-retention', async () => {
      attempts++;
      if (attempts === 1) throw new Error('transient earlier failure');
      return POSTGRES_MAINTENANCE_CONTENDED;
    });
    expect(reports).toHaveLength(1);
    expect(reports[0].error).toBeInstanceOf(Error);

    // Wait for retry #2 (returns CONTENDED) -> clears prior error without reporting failure.
    await Bun.sleep(90);
    expect(attempts).toBeGreaterThanOrEqual(2);
    expect(reports.at(-1)).toEqual({ subsystem: 'completion-retention', error: null });

    // close() must cancel the deferred retry timer so drain() resolves immediately.
    maintenance.close();
    await maintenance.drain();
    const afterClose = attempts;
    await Bun.sleep(90);
    expect(attempts).toBe(afterClose);
  });
});

async function waitUntil(predicate: () => Promise<boolean> | boolean, timeoutMs = 6_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return true;
    await Bun.sleep(40);
  }
  return false;
}

describe('PostgreSQL completion-retention peer lock isolation and batched pruning (real PG)', () => {
  test.skipIf(!postgresUrl)(
    'healthy peer never degrades or hits 55P03 lock timeout when another broker holds completion-retention lock',
    async () => {
      const namespace = `repro-pg-comp-lock-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const queue = 'comp-lock-q';
      const completionLock = postgresAdvisoryLockName('completion-retention', namespace);

      const seeder = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'seeder-broker',
        poolSize: 2,
        maxCompletedJobs: 100,
      });
      const peer = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'healthy-peer',
        poolSize: 2,
        lockTimeoutMs: 150,
        pollIntervalMs: 50,
        maxCompletedJobs: 2,
      });
      const blocker = new SQL(postgresUrl!, { max: 1 });
      let lockHeld = false;

      try {
        await seeder.initialize();
        await peer.initialize();

        // Seed 4 removeOnComplete tombstones via seeder (high cap so seeder keeps them).
        for (let i = 0; i < 4; i++) {
          await seeder.insert(
            createJob(jobId(`seed-c-${i}`), queue, { data: { i }, removeOnComplete: true })
          );
        }
        const seeded = await seeder.claim(queue, 4, 'seed-w', 30_000);
        for (const item of seeded) {
          expect((await seeder.complete(item.job.id, item.token, { ok: true }, true)).applied).toBe(
            true
          );
        }

        // Insert 1 job that healthy peer will complete while blocker holds completion-retention lock.
        await peer.insert(
          createJob(jobId('peer-job-1'), queue, { data: { p: 1 }, removeOnComplete: true })
        );
        const claimed = await peer.claim(queue, 1, 'peer-w', 30_000);
        expect(claimed.length).toBe(1);

        // Simulate slow peer holding namespace-global completion-retention advisory lock > lockTimeoutMs.
        await blocker`SELECT pg_advisory_lock(hashtextextended(${completionLock}, 0))`;
        lockHeld = true;

        const observedDegraded: string[] = [];
        const poll = setInterval(() => {
          const h = peer.health();
          if (!h.ok && h.error) observedDegraded.push(h.error);
        }, 25);

        const startedAt = performance.now();
        try {
          const res = await peer.complete(claimed[0].job.id, claimed[0].token, { ok: true }, true);
          expect(res.applied).toBe(true);
          const elapsedMs = performance.now() - startedAt;

          // Hold lock past lockTimeoutMs + retry window to prove retries never flip peer health degraded.
          await Bun.sleep(320);
          expect(observedDegraded).toEqual([]);
          expect(peer.health().ok).toBe(true);
          // Non-blocking try-lock skips immediately instead of stalling for lockTimeoutMs (150ms) and throwing 55P03.
          expect(elapsedMs).toBeLessThan(130);
        } finally {
          clearInterval(poll);
        }

        // Release the lock: deferred non-degrading retry must converge bunqueue_completions to <= maxCompletedJobs (2).
        await blocker`SELECT pg_advisory_unlock(hashtextextended(${completionLock}, 0))`;
        lockHeld = false;

        const converged = await waitUntil(async () => {
          const [row] = await blocker<Array<{ count: number }>>`
            SELECT COUNT(*)::int AS count FROM bunqueue_completions
            WHERE namespace = ${namespace}
          `;
          return row.count <= 2;
        }, 5_000);
        expect(converged).toBe(true);
        expect(peer.health().ok).toBe(true);
      } finally {
        if (lockHeld) {
          await blocker`SELECT pg_advisory_unlock(hashtextextended(${completionLock}, 0))`.catch(
            () => undefined
          );
        }
        await Promise.allSettled([seeder.close(), peer.close(), blocker.close({ timeout: 5 })]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'multi-queue completion pruning batches event writes into bounded SQL round-trips while preserving every pruned event',
    async () => {
      const namespace = `repro-pg-comp-batch-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'batch-prune-broker',
        poolSize: 2,
        maxCompletedJobs: 1,
      });

      try {
        await store.initialize();
        const queues = Array.from({ length: 12 }, (_, idx) => `prune-q-${idx}`);
        const now = Date.now();
        for (const [qIdx, queue] of queues.entries()) {
          for (let j = 0; j < 2; j++) {
            await store.context.sql`
              INSERT INTO bunqueue_completions (namespace, job_id, queue, completed_at, result)
              VALUES (${namespace}, ${`job-${qIdx}-${j}`}, ${queue}, ${now + qIdx * 10 + j}, NULL)
            `;
          }
        }
        // One newest keeper tombstone retained under maxCompletedJobs=1 so all 24 older rows across 12 queues prune.
        await store.context.sql`
          INSERT INTO bunqueue_completions (namespace, job_id, queue, completed_at, result)
          VALUES (${namespace}, 'job-keeper', 'keeper-q', ${now + 10_000}, NULL)
        `;

        const baseSql = store.context.sql;
        const { sql: instrumentedSql, queries } = wrapRealPgWithFaultProxy(baseSql);

        const removed = await prunePostgresCompletionTombstones({
          ...store.context,
          sql: instrumentedSql,
        });
        expect(removed).toBe(24);
        // Unbatched code calls recordPostgresEvent() per queue (12 queues x ~5-6 queries + 6 = 66-78 RTTs).
        // Batched completion pruning must complete in bounded SQL statements (<= 30 for 12 queues).
        expect(queries.length).toBeLessThanOrEqual(30);

        const events = await baseSql<Array<{ queue: string; event_type: string }>>`
          SELECT queue, event_type FROM bunqueue_events
          WHERE namespace = ${namespace} AND event_type = 'completions-pruned'
          ORDER BY queue
        `;
        expect(events.map((e) => e.queue)).toEqual([...queues].sort());
      } finally {
        await store.close();
      }
    },
    15_000
  );
});
