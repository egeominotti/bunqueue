import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { MAX_JOB_DURATION_MS } from '../src/domain/job/optionBounds';
import { createJob, generateJobId } from '../src/domain/types/job';
import { EventType, type JobEvent } from '../src/domain/types/queue';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { reconcilePostgresCronsOnStartup } from '../src/infrastructure/persistence/postgres/crons';
import { maintainPostgresDlq } from '../src/infrastructure/persistence/postgres/dlqLifecycle';
import { cleanupPostgresNamespace, postgresManagerStore } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNs(label: string): string {
  const ns = `v6-core-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
});

describe.skipIf(!postgresUrl)('PostgreSQL 19.0 HA: v6 Core Engine Semantics', () => {
  test('1. attemptsStarted increments on claim without rewriting payload (PG v30 HOT invariant) and survives restart', async () => {
    const ns = nextNs('attempts-started');
    let manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v6-attempts-1',
        poolSize: 2,
        pollIntervalMs: 5_000,
      },
    });
    const sql = new SQL(postgresUrl!, { max: 1 });
    try {
      await manager.waitUntilReady();
      const pushed = await manager.push('q-pg-attempts', {
        data: { blob: 'A'.repeat(2048) },
        maxAttempts: 4,
        backoff: 0,
      });
      const [beforeClaim] = await sql<Array<{ payload_hex: string }>>`
        SELECT encode(payload, 'hex') AS payload_hex
        FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(pushed.id)}
      `;

      const c1 = await manager.pullWithLock('q-pg-attempts', 'w-pg', 0, 30_000);
      expect(c1.job?.id).toBe(pushed.id);
      expect(c1.job?.attemptsStarted).toBe(1);
      expect(c1.job?.attempts).toBe(0);

      // Zero payload rewrite on claim (v30 state_meta overlay!)
      const [afterClaim] = await sql<Array<{ payload_hex: string }>>`
        SELECT encode(payload, 'hex') AS payload_hex
        FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(pushed.id)}
      `;
      expect(afterClaim.payload_hex).toBe(beforeClaim.payload_hex);

      // Survives updateProgress and fresh manager reload
      expect(await manager.updateProgress(pushed.id, 30, 'working')).toBe(true);
      await manager.fail(pushed.id, 'retryable', c1.token!, false, undefined, undefined, 0);
      const c2 = await manager.pullWithLock('q-pg-attempts', 'w-pg', 0, 30_000);
      expect(c2.job?.attemptsStarted).toBe(2);
      expect(c2.job?.attempts).toBe(1);
      await manager.ack(pushed.id, { done: true }, c2.token!, { removeOnComplete: false });
      await manager.shutdownPostgres();

      manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'v6-attempts-2',
          poolSize: 2,
          pollIntervalMs: 5_000,
        },
      });
      await manager.waitUntilReady();
      const reloaded = await manager.getJob(pushed.id);
      expect(reloaded?.attemptsStarted).toBe(2);
      expect(reloaded?.attempts).toBe(1);
    } finally {
      await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
    }
  }, 30_000);

  test('2. deferredFailure auto-fails as unrecoverable on pull/pullBatch, honors removeOnFail & failParentOnFailure, and skips to healthy jobs', async () => {
    const ns = nextNs('deferred-failure');
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v6-df-broker',
        poolSize: 2,
        pollIntervalMs: 5_000,
      },
    });
    try {
      await manager.waitUntilReady();
      const bad1 = await manager.push('q-pg-df', {
        data: { kind: 'bad1' },
        maxAttempts: 5,
        deferredFailure: 'pg deferred boom',
      });
      const badRemove = await manager.push('q-pg-df', {
        data: { kind: 'bad-rm' },
        maxAttempts: 5,
        removeOnFail: true,
        deferredFailure: 'pg remove boom',
      });
      const good = await manager.push('q-pg-df', { data: { kind: 'good' } });

      const claimed = await manager.pullWithLock('q-pg-df', 'w-df', 0, 30_000);
      expect(claimed.job?.id).toBe(good.id);

      const store = postgresManagerStore(manager);
      const badRow = await store.getJob(bad1.id);
      expect(badRow?.state).toBe('failed');
      expect(badRow?.error).toBe('pg deferred boom');
      expect(await store.getJob(badRemove.id)).toBeNull();

      // Batch pull skipping deferred jobs
      const dA = await manager.push('q-pg-df-b', { data: { i: 1 }, deferredFailure: 'df-a' });
      const gA = await manager.push('q-pg-df-b', { data: { i: 2 } });
      const dB = await manager.push('q-pg-df-b', { data: { i: 3 }, deferredFailure: 'df-b' });
      const gB = await manager.push('q-pg-df-b', { data: { i: 4 } });
      const batch = await manager.pullBatchWithLock('q-pg-df-b', 2, 'w-dfb', 0, 30_000);
      expect(batch.jobs.map((j) => j.id)).toEqual([gA.id, gB.id]);
      expect((await store.getJob(dA.id))?.state).toBe('failed');
      expect((await store.getJob(dB.id))?.state).toBe('failed');

      // Queue with only deferredFailure jobs terminates cleanly returning null/[]
      await manager.push('q-pg-df-only', { data: { x: 1 }, deferredFailure: 'only-bad-1' });
      await manager.push('q-pg-df-only', { data: { x: 2 }, deferredFailure: 'only-bad-2' });
      expect((await manager.pullWithLock('q-pg-df-only', 'w', 0, 30_000)).job).toBeNull();

      // failParentOnFailure flow propagation
      const parentId = generateJobId();
      const childId = generateJobId();
      await manager.pushFlow({
        jobs: [
          {
            id: childId,
            queue: 'q-pg-fp-child',
            input: {
              data: { role: 'child', __parentId: parentId, __parentQueue: 'q-pg-fp-parent' },
              parentId,
              deferredFailure: 'pg child deferred',
              failParentOnFailure: true,
            },
          },
          {
            id: parentId,
            queue: 'q-pg-fp-parent',
            input: {
              data: { role: 'parent', __childrenIds: [childId] },
              dependsOn: [childId],
              childrenIds: [childId],
            },
          },
        ],
      });
      expect((await manager.pullWithLock('q-pg-fp-child', 'w', 0, 30_000)).job).toBeNull();
      const parentRow = await store.getJob(parentId);
      expect(parentRow?.state).toBe('failed');
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('3. DeduplicationOptions.reschedule updates run_at/state on PG and does not mutate active job', async () => {
    const ns = nextNs('dedup-reschedule');
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v6-resched-broker',
        poolSize: 2,
        pollIntervalMs: 5_000,
      },
    });
    try {
      await manager.waitUntilReady();
      const store = postgresManagerStore(manager);

      const orig = await manager.push('q-pg-resched', {
        data: { v: 1 },
        delay: 60_000,
        uniqueKey: 'pg-k1',
        dedup: { ttl: 5_000 },
      });
      expect((await store.getJob(orig.id))?.state).toBe('delayed');

      // Reschedule delayed -> waiting (delay: 0)
      const dupNow = await manager.push('q-pg-resched', {
        data: { v: 2 },
        delay: 0,
        uniqueKey: 'pg-k1',
        dedup: { reschedule: true, extend: true, ttl: 20_000 },
      });
      expect(dupNow.id).toBe(orig.id);
      expect((await store.getJob(orig.id))?.state).toBe('waiting');

      // Reschedule waiting -> delayed (+60s)
      const dupLater = await manager.push('q-pg-resched', {
        data: { v: 3 },
        delay: 60_000,
        uniqueKey: 'pg-k1',
        dedup: { reschedule: true },
      });
      expect(dupLater.id).toBe(orig.id);
      expect((await store.getJob(orig.id))?.state).toBe('delayed');
      expect((await manager.pullWithLock('q-pg-resched', 'w', 0, 30_000)).job).toBeNull();

      // Active job must NOT have runAt mutated
      const activeJob = await manager.push('q-pg-resched-act', {
        data: { a: 1 },
        uniqueKey: 'pg-act',
      });
      const pulled = await manager.pullWithLock('q-pg-resched-act', 'w', 0, 30_000);
      const activeRunAt = pulled.job!.runAt;
      const dupActive = await manager.push('q-pg-resched-act', {
        data: { a: 2 },
        delay: 60_000,
        uniqueKey: 'pg-act',
        dedup: { reschedule: true },
      });
      expect(dupActive.id).toBe(activeJob.id);
      expect((await store.getJob(activeJob.id))?.job.runAt).toBe(activeRunAt);
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('4. MoveToDelayedOpts & RetryJobOpts work atomically on PostgreSQL 19.0', async () => {
    const ns = nextNs('move-retry-opts');
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v6-opts-broker',
        poolSize: 2,
        pollIntervalMs: 5_000,
      },
    });
    try {
      await manager.waitUntilReady();
      const store = postgresManagerStore(manager);

      // moveToDelayed with skipAttempt: true + fieldsToUpdate
      const j1 = await manager.push('q-pg-mtd', { data: { v: 1 }, priority: 1 });
      const p1 = await manager.pullWithLock('q-pg-mtd', 'w', 0, 30_000);
      expect(
        await manager.moveToDelayed(j1.id, 60_000, p1.token!, {
          skipAttempt: true,
          fieldsToUpdate: {
            data: { v: 2 },
            progress: 70,
            progressMessage: 'saved',
            deferredFailure: 'pg-fail-on-resume',
            opts: { priority: 8, attempts: 6, backoff: { type: 'fixed', delay: 300 } },
          },
        })
      ).toBe(true);
      const r1 = (await store.getJob(j1.id))!.job;
      expect(r1.attempts).toBe(0);
      expect(r1.data).toEqual({ v: 2 });
      expect(r1.progress).toBe(70);
      expect(r1.progressMessage).toBe('saved');
      expect(r1.deferredFailure).toBe('pg-fail-on-resume');
      expect(r1.priority).toBe(8);
      expect(r1.maxAttempts).toBe(6);

      // moveToDelayed with skipAttempt: false increments attempts
      const j2 = await manager.push('q-pg-mtd-2', { data: { v: 1 } });
      const p2 = await manager.pullWithLock('q-pg-mtd-2', 'w', 0, 30_000);
      expect(await manager.moveToDelayed(j2.id, 60_000, p2.token!, { skipAttempt: false })).toBe(
        true
      );
      expect((await store.getJob(j2.id))?.job.attempts).toBe(1);

      // retryDlqDurable with resetAttemptsMade: false, resetAttemptsStarted: false, fieldsToUpdate
      const jf = await manager.push('q-pg-retry', { data: { n: 1 }, maxAttempts: 2, backoff: 0 });
      const pf1 = await manager.pullWithLock('q-pg-retry', 'w', 0, 30_000);
      await manager.fail(jf.id, 'f1', pf1.token!, false, undefined, undefined, 0);
      const pf2 = await manager.pullWithLock('q-pg-retry', 'w', 0, 30_000);
      await manager.fail(jf.id, 'f2', pf2.token!, false, undefined, undefined, 0);

      expect(
        await manager.retryDlqDurable('q-pg-retry', jf.id, undefined, undefined, {
          resetAttemptsMade: false,
          resetAttemptsStarted: false,
          fieldsToUpdate: { data: { n: 2 } },
        })
      ).toBe(1);
      const rf1 = (await store.getJob(jf.id))!.job;
      expect(rf1.attempts).toBe(2);
      expect(rf1.attemptsStarted).toBe(2);
      expect(rf1.data).toEqual({ n: 2 });

      // retryCompletedDurable with resetAttemptsMade: false, resetAttemptsStarted: true, fieldsToUpdate
      const jc = await manager.push('q-pg-rcomp', { data: { r: 1 }, maxAttempts: 3, backoff: 0 });
      const pc1 = await manager.pullWithLock('q-pg-rcomp', 'w', 0, 30_000);
      await manager.fail(jc.id, 'e1', pc1.token!, false, undefined, undefined, 0);
      const pc2 = await manager.pullWithLock('q-pg-rcomp', 'w', 0, 30_000);
      await manager.ack(jc.id, { ok: 1 }, pc2.token!, { removeOnComplete: false });

      expect(
        await manager.retryCompletedDurable('q-pg-rcomp', jc.id, {
          resetAttemptsMade: false,
          resetAttemptsStarted: true,
          fieldsToUpdate: { data: { r: 2 } },
        })
      ).toBe(1);
      const rc = (await store.getJob(jc.id))!.job;
      expect(rc.attempts).toBe(1);
      expect(rc.attemptsStarted).toBe(0);
      expect(rc.data).toEqual({ r: 2 });
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('5. CronJob startDate, endDate, schedulerKey work on PostgreSQL 19.0 and never resurrect past endDate', async () => {
    const ns = nextNs('cron-window');
    const store = new PostgresQueueStore({
      url: postgresUrl!,
      namespace: ns,
      brokerId: 'v6-cron-broker',
      pollIntervalMs: 5_000,
    });
    try {
      await store.initialize();
      const now = await store.now();
      const futureStart = now + 120_000;
      const futureEnd = futureStart + 60_000;

      const future = await store.addCron({
        name: 'pg-future',
        queue: 'q-pg-cron',
        data: { k: 1 },
        repeatEvery: 10_000,
        startDate: futureStart,
        endDate: futureEnd,
        schedulerKey: 'sched:pg-future',
      });
      expect(future.nextRun).toBeGreaterThanOrEqual(futureStart);
      expect(future.schedulerKey).toBe('sched:pg-future');
      const fetched = await store.getCron('pg-future');
      expect(fetched?.startDate).toBe(futureStart);
      expect(fetched?.endDate).toBe(futureEnd);
      expect(fetched?.schedulerKey).toBe('sched:pg-future');

      // Past endDate -> nextRun = 0, does not fire, startup reconciliation does not resurrect it!
      const past = await store.addCron({
        name: 'pg-past',
        queue: 'q-pg-cron-past',
        data: { k: 2 },
        repeatEvery: 1_000,
        immediately: true,
        endDate: now - 5_000,
      });
      expect(past.nextRun).toBe(0);
      expect(await store.processCrons()).toBe(0);
      await reconcilePostgresCronsOnStartup(store.context);
      expect((await store.getCron('pg-past'))?.nextRun).toBe(0);

      // Single-run window: fires once immediately, then nextRun becomes 0
      await store.addCron({
        name: 'pg-once',
        queue: 'q-pg-cron-once',
        data: { k: 3 },
        repeatEvery: 60_000,
        immediately: true,
        endDate: now + 5_000,
      });
      expect(await store.processCrons()).toBe(1);
      expect((await store.getCron('pg-once'))?.nextRun).toBe(0);
      expect(await store.processCrons()).toBe(0);

      // Unused helper sanity check
      expect(createJob(generateJobId(), 'q-pg-cron', { data: {} }).id).toBeTruthy();
    } finally {
      await store.close();
    }
  }, 30_000);

  test('6. (#8 & #32) PG live broadcast eventId matches durable replay eventId and malformed/bare cursors align', async () => {
    const ns = nextNs('eventid-parity');
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v6-evid-broker',
        poolSize: 2,
        pollIntervalMs: 5_000,
      },
    });
    const liveEvents: JobEvent[] = [];
    const unsub = manager.subscribe((ev) => {
      if (ev.queue === 'q-pg-evid') liveEvents.push(ev);
    });
    try {
      await manager.waitUntilReady();
      const j1 = await manager.push('q-pg-evid', { data: { n: 1 } });
      const j2 = await manager.push('q-pg-evid', { data: { n: 2 } });
      const j3 = await manager.push('q-pg-evid', { data: { n: 3 } });

      const deadline = Date.now() + 5_000;
      while (liveEvents.length < 3 && Date.now() < deadline) await Bun.sleep(20);
      expect(liveEvents.length).toBeGreaterThanOrEqual(3);

      const replayed = await manager.getEventsSinceAsync('q-pg-evid', '0-0');
      expect(replayed.length).toBe(3);

      // Exact live vs replay eventId parity (<occurredAt>-<pgRowId>)!
      const livePushed = liveEvents.filter((e) => e.eventType === EventType.Pushed);
      expect(livePushed.map((e) => e.eventId)).toEqual(replayed.map((r) => r.id));
      expect(livePushed.map((e) => e.jobId)).toEqual([j1.id, j2.id, j3.id]);

      // Reconnecting from live eventId replays ONLY strictly newer events (no duplicates, no loss)
      const afterFirst = await manager.getEventsSinceAsync('q-pg-evid', livePushed[0].eventId!);
      expect(afterFirst.map((r) => r.event.jobId)).toEqual([j2.id, j3.id]);

      // #32: Malformed cursors return [] and bare numeric PG row id replays strictly after
      expect(await manager.getEventsSinceAsync('q-pg-evid', '!')).toEqual([]);
      expect(await manager.getEventsSinceAsync('q-pg-evid', '-1')).toEqual([]);
      const pgRowId1 = replayed[0].id.split('-')[1];
      const afterBare = await manager.getEventsSinceAsync('q-pg-evid', pgRowId1);
      expect(afterBare.map((r) => r.event.jobId)).toEqual([j2.id, j3.id]);
    } finally {
      unsub();
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('7. (#19) PG deferredFailure is cleared on auto-fail and PG DLQ autoRetry does not re-fail', async () => {
    const ns = nextNs('df-autoretry');
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v6-df-ar-broker',
        poolSize: 2,
        pollIntervalMs: 5_000,
      },
    });
    try {
      await manager.waitUntilReady();
      const store = postgresManagerStore(manager);
      manager.setDlqConfig('q-pg-df-ar', {
        autoRetry: true,
        maxAutoRetries: 2,
        autoRetryInterval: 10,
      });
      await manager.flushPostgresWrites();

      const job = await manager.push('q-pg-df-ar', {
        data: { ok: true },
        maxAttempts: 3,
        deferredFailure: 'fail-once-then-autoretry',
      });

      // First pull auto-fails into DLQ and clears deferredFailure
      expect((await manager.pullWithLock('q-pg-df-ar', 'w-1', 0, 30_000)).job).toBeNull();
      const failedRow = await store.getJob(job.id);
      expect(failedRow?.state).toBe('failed');
      expect(failedRow?.job.deferredFailure).toBeUndefined();

      // Wait for autoRetryInterval, trigger PG DLQ maintenance auto-retry
      await Bun.sleep(30);
      const maint = await maintainPostgresDlq(store.context);
      expect(maint.retried).toBe(1);

      // Next pull claims cleanly instead of re-failing
      const claimed = await manager.pullWithLock('q-pg-df-ar', 'w-1', 0, 30_000);
      expect(claimed.job?.id).toBe(job.id);
      expect(claimed.job?.deferredFailure).toBeUndefined();
      await manager.ack(job.id, { recovered: true }, claimed.token!);

      // Also prove dlqLifecycle.retryEntry strips deferredFailure if a failed row already carried one
      const legacy = await manager.push('q-pg-df-ar', { data: { legacy: true }, maxAttempts: 1 });
      const lp = await manager.pullWithLock('q-pg-df-ar', 'w-1', 0, 30_000);
      await manager.moveToDelayed(legacy.id, 0, lp.token!, {
        fieldsToUpdate: { deferredFailure: 'stale-df' },
      });
      // Pull auto-fails it, then re-stamp deferredFailure directly into the failed payload to test retryEntry defense-in-depth
      expect((await manager.pullWithLock('q-pg-df-ar', 'w-1', 0, 30_000)).job).toBeNull();
      const staleRow = await store.getJob(legacy.id);
      expect(staleRow?.state).toBe('failed');
      const withStaleDf = { ...staleRow!.job, deferredFailure: 'stale-df' };
      const { encodePostgresValue } =
        await import('../src/infrastructure/persistence/postgres/codec');
      await store.context.sql`
        UPDATE bunqueue_jobs
        SET payload = ${encodePostgresValue(withStaleDf)}
        WHERE namespace = ${ns} AND id = ${String(legacy.id)}
      `;
      await Bun.sleep(30);
      const maint2 = await maintainPostgresDlq(store.context);
      expect(maint2.retried).toBe(1);
      const legacyClaimed = await manager.pullWithLock('q-pg-df-ar', 'w-1', 0, 30_000);
      expect(legacyClaimed.job?.id).toBe(legacy.id);
      expect(legacyClaimed.job?.deferredFailure).toBeUndefined();
      await manager.ack(legacy.id, { ok: true }, legacyClaimed.token!);
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('8. (#20b) PG loadPostgresQueueEventsSince returns newest limit events in ascending order with zero mid-stream gap', async () => {
    const ns = nextNs('replay-gap');
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v6-gap-broker',
        poolSize: 2,
        pollIntervalMs: 5_000,
      },
    });
    try {
      await manager.waitUntilReady();
      const ids: string[] = [];
      for (let i = 1; i <= 10; i++) {
        const job = await manager.push('q-pg-gap', { data: { i } });
        ids.push(String(job.id));
      }

      const all = await manager.getEventsSinceAsync('q-pg-gap', '0-0', 100);
      expect(all.length).toBe(10);

      // Capped replay (limit = 4) MUST return the 4 NEWEST events (7..10) in ascending order
      const newest4All = await manager.getEventsSinceAsync('q-pg-gap', '0-0', 4);
      expect(newest4All.map((e) => String(e.event.jobId))).toEqual(ids.slice(6));

      // Cursor-anchored capped replay (after event 2, limit = 4) MUST return 7..10 in ascending order
      const newest4After2 = await manager.getEventsSinceAsync('q-pg-gap', all[1].id, 4);
      expect(newest4After2.map((e) => String(e.event.jobId))).toEqual(ids.slice(6));

      // Bare-numeric capped replay (after row id of event 2, limit = 4) MUST return 7..10
      const rowId2 = all[1].id.split('-')[1];
      const newest4Bare = await manager.getEventsSinceAsync('q-pg-gap', rowId2, 4);
      expect(newest4Bare.map((e) => String(e.event.jobId))).toEqual(ids.slice(6));
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('9. (#22) PG fieldsToUpdate clamps delay: 1e20 (no BIGINT 22003 overflow) and validates/clamps progress [0, 100]', async () => {
    const ns = nextNs('fields-bounds');
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v6-bounds-broker',
        poolSize: 2,
        pollIntervalMs: 5_000,
      },
    });
    try {
      await manager.waitUntilReady();
      const store = postgresManagerStore(manager);

      const j1 = await manager.push('q-pg-r22', { data: { n: 1 }, maxAttempts: 1 });
      const p1 = await manager.pullWithLock('q-pg-r22', 'w', 0, 30_000);
      await expect(
        manager.moveToDelayed(j1.id, 10_000, p1.token!, {
          fieldsToUpdate: { progress: Number.NaN },
        })
      ).rejects.toThrow(/progress/i);
      await expect(
        manager.moveToDelayed(j1.id, 10_000, p1.token!, {
          fieldsToUpdate: { progress: Number.POSITIVE_INFINITY },
        })
      ).rejects.toThrow(/progress/i);

      expect(
        await manager.moveToDelayed(j1.id, 60_000, p1.token!, {
          fieldsToUpdate: { progress: -20 },
        })
      ).toBe(true);
      expect((await store.getJob(j1.id))?.job.progress).toBe(0);

      // Fail another job and retry with delay: 1e20 + progress: 150 -> no PG 22003 BIGINT error!
      const j2 = await manager.push('q-pg-r22-retry', { data: { n: 2 }, maxAttempts: 1 });
      const p2 = await manager.pullWithLock('q-pg-r22-retry', 'w', 0, 30_000);
      await manager.fail(j2.id, 'err', p2.token!, true);

      const beforeRetry = await store.now();
      expect(
        await manager.retryDlqDurable('q-pg-r22-retry', j2.id, undefined, undefined, {
          fieldsToUpdate: { delay: 1e20, progress: 150 },
        })
      ).toBe(1);
      const retried = (await store.getJob(j2.id))!.job;
      expect(retried.progress).toBe(100);
      expect(retried.runAt).toBeLessThanOrEqual(beforeRetry + MAX_JOB_DURATION_MS + 10_000);
      expect(retried.runAt).toBeGreaterThanOrEqual(beforeRetry + MAX_JOB_DURATION_MS - 10_000);
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);
});
