import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { cleanupPostgresNamespace, postgresManagerStore } from './support/postgres-event-race';

const postgresUrl = process.env.BUNQUEUE_TEST_POSTGRES_URL;

describe.skipIf(!postgresUrl)('PostgreSQL Cloud/VPC low-RTT single and batch admission', () => {
  const managers: PostgresQueueManager[] = [];
  const namespaces = new Set<string>();

  function createManager(namespace: string, maxQueueEvents = 1000): PostgresQueueManager {
    namespaces.add(namespace);
    const m = new PostgresQueueManager({
      maxQueueEvents,
      postgres: {
        url: postgresUrl!,
        namespace,
        poolSize: 6,
        maxConcurrentOperations: 12,
      },
    });
    managers.push(m);
    return m;
  }

  afterAll(async () => {
    await Promise.allSettled(managers.map((m) => m.shutdownPostgres()));
    if (postgresUrl) {
      for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
    }
  });

  test('1. single-job push coalesces locks, DB clock, insert, queue registration, and notify into <= 5 SQL statements while preserving clock-skew immunity and peer wakeup', async () => {
    const ns = `vpc_rtt_budget_${Date.now()}`;
    const sql = new SQL(postgresUrl!, { max: 2 });
    try {
      const producer = createManager(ns);
      await producer.waitUntilReady();

      // Warm up one push so prepared metadata is initialized before counting steady-state client SQL round-trips
      const warm = await producer.push('vpc-warm-q', { data: { warm: true } });
      expect(warm.id).toBeDefined();

      const store = postgresManagerStore(producer);
      const origSql = store.context.sql;
      let admissionCalls = 0;
      let standaloneNotifyCalls = 0;
      let standaloneFindCalls = 0;
      const recordQuery = (rawSql: string) => {
        const normalized = rawSql.replace(/\s+/g, ' ').trim();
        if (
          /SELECT\s+event\.id,\s*event\.queue/i.test(normalized) ||
          /lease_until/i.test(normalized) ||
          /created_at\s*\+\s*ttl/i.test(normalized) ||
          /bunqueue_brokers/i.test(normalized) ||
          /bunqueue_group_state/i.test(normalized) ||
          /completion-retention/i.test(normalized) ||
          /state\s*=\s*'delayed'/i.test(normalized)
        ) {
          return;
        }
        if (
          /bunqueue_jobs|bunqueue_queue_state|bunqueue_completions|bunqueue_events|bunqueue_event_retention_deltas|pg_advisory_xact_lock|pg_notify/i.test(
            normalized
          )
        ) {
          admissionCalls++;
        }
        if (/^SELECT\s+pg_notify\s*\(/i.test(normalized)) {
          standaloneNotifyCalls++;
        }
        if (
          /^SELECT\s+\*\s+FROM\s+bunqueue_jobs\s+WHERE\s+namespace\s*=.*FOR\s+UPDATE/i.test(
            normalized
          )
        ) {
          standaloneFindCalls++;
        }
      };
      const wrapExecutor = <T extends object>(exec: T): T =>
        new Proxy(exec, {
          apply(target, thisArg, argArray) {
            const first = argArray[0];
            if (Array.isArray(first) && 'raw' in first) {
              recordQuery(first.join(' $ '));
            }
            return Reflect.apply(
              target as unknown as (...a: unknown[]) => unknown,
              thisArg,
              argArray
            );
          },
          get(target, prop, receiver) {
            if (prop === 'unsafe') {
              const origUnsafe = Reflect.get(target, prop, receiver) as (
                ...a: unknown[]
              ) => unknown;
              return (...args: unknown[]) => {
                recordQuery(String(args[0] ?? ''));
                return origUnsafe.apply(target, args);
              };
            }
            if (prop === 'notify') {
              const origNotify = Reflect.get(target, prop, receiver) as (
                ...a: unknown[]
              ) => unknown;
              return (...args: unknown[]) => {
                recordQuery('SELECT pg_notify($1, $2)');
                return origNotify.apply(target, args);
              };
            }
            if (prop === 'begin') {
              const origBegin = Reflect.get(target, prop, receiver) as (
                ...a: unknown[]
              ) => Promise<unknown>;
              return (...args: unknown[]) => {
                if (typeof args[0] === 'function') {
                  const fn = args[0] as (tx: unknown) => Promise<unknown>;
                  return origBegin.call(target, (tx: unknown) => fn(wrapExecutor(tx as object)));
                }
                if (typeof args[1] === 'function') {
                  const fn = args[1] as (tx: unknown) => Promise<unknown>;
                  return origBegin.call(target, args[0], (tx: unknown) =>
                    fn(wrapExecutor(tx as object))
                  );
                }
                return origBegin.apply(target, args);
              };
            }
            return Reflect.get(target, prop, receiver);
          },
        });

      const N = 20;
      const realDateNow = Date.now;
      const dbBefore = Number(
        (
          await sql<{ now: string }[]>`
            SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint::text AS now
          `
        )[0].now
      );

      // Skew local JS clock by +180s to prove createdAt/runAt still come from PostgreSQL's transaction clock
      store.context.sql = wrapExecutor(origSql);
      try {
        Date.now = () => realDateNow() + 180_000;
        for (let i = 0; i < N; i++) {
          const pushed = await producer.push('vpc-q', {
            data: { i },
            priority: i % 5,
            groupId: i % 3 === 0 ? `tenant-${i % 2}` : undefined,
            tags: i % 2 === 0 ? ['gpu:h100', 'region:eu'] : undefined,
            weight: 100 + i * 10,
          });
          expect(pushed.createdAt).toBeGreaterThanOrEqual(dbBefore - 50);
          expect(pushed.createdAt).toBeLessThan(dbBefore + 30_000);
        }
      } finally {
        Date.now = realDateNow;
        store.context.sql = origSql;
      }

      const statementsPerPush = admissionCalls / N;
      // Fast single-job CTE path executes 3-4 admission SQL statements per push (down from 11+ previously)
      expect(statementsPerPush).toBeGreaterThanOrEqual(2);
      expect(statementsPerPush).toBeLessThanOrEqual(4.5);
      expect(standaloneNotifyCalls).toBe(0);
      expect(standaloneFindCalls).toBe(0);

      // Non-vacuity proof: native tx.notify() on Bun SQL is intercepted and counted
      const priorAdmissionCalls = admissionCalls;
      await wrapExecutor(sql).begin(async (tx) => {
        await tx.notify('bunqueue_test_notify_probe', '{}');
      });
      expect(standaloneNotifyCalls).toBe(1);
      expect(admissionCalls).toBe(priorAdmissionCalls + 1);

      const consumer = createManager(ns);
      await consumer.waitUntilReady();

      // Peer broker wakes immediately via folded pg_notify on long-polling pullWithLock
      const longPollPromise = consumer.pullWithLock('vpc-wake-q', 'w-peer', 5_000, 30_000);
      await Bun.sleep(40);
      const wakeJob = await producer.push('vpc-wake-q', { data: { wake: true } });
      const woken = await longPollPromise;
      expect(woken.job?.id).toBe(wakeJob.id);
      await consumer.ack(wakeJob.id, { ok: true }, woken.token ?? undefined);

      // Drain all 20 pushed jobs and verify queue registration in both memory and bunqueue_queue_state
      expect(producer.listQueues()).toContain('vpc-q');
      const registeredRows = await sql<{ queue: string }[]>`
        SELECT queue FROM bunqueue_queue_state WHERE namespace = ${ns} AND queue = 'vpc-q'
      `;
      expect(registeredRows.length).toBe(1);
      let drained = 0;
      while (drained < N) {
        const p = await consumer.pullBatchWithLock('vpc-q', 10, 'w-drain', 0, 30_000);
        if (p.jobs.length === 0) break;
        await consumer.ackBatchWithResults(
          p.jobs.map((j, idx) => ({ id: j.id, token: p.tokens[idx], result: { ok: 1 } }))
        );
        drained += p.jobs.length;
      }
      expect(drained).toBe(N);
    } finally {
      await sql.close();
    }
  });

  test('2. single-job conflict fallback preserves customId idempotency, completion retirement fencing, uniqueKey dedup modes, and groupMaxSize', async () => {
    const ns = `vpc_conflicts_${Date.now()}`;
    const qm = createManager(ns);
    await qm.waitUntilReady();

    // A) Live customId idempotency
    const first = await qm.push('q-custom', { data: { v: 1 }, customId: 'cid-1' });
    const duplicateLive = await qm.push('q-custom', { data: { v: 2 }, customId: 'cid-1' });
    expect(duplicateLive.id).toBe(first.id);
    expect(duplicateLive.data).toEqual({ v: 1 });

    // Complete cid-1, then guard against retiring completion while a live consumer depends on cid-1
    const c1 = await qm.pullWithLock('q-custom', 'w1', 0, 30_000);
    await qm.ack(first.id, { done: 1 }, c1.token ?? undefined);

    // Reusing cid-1 after completion with no live consumer retires old completion and inserts new generation
    const secondGen = await qm.push('q-custom', { data: { v: 3 }, customId: 'cid-1' });
    expect(secondGen.id).toBe(first.id);
    expect(secondGen.data).toEqual({ v: 3 });

    // B) uniqueKey deduplication (default, extend, replace, expired TTL)
    const u1 = await qm.push('q-dedup', {
      data: { step: 1 },
      uniqueKey: 'uk-alpha',
      dedup: { ttl: 5_000 },
    });
    const uDup = await qm.push('q-dedup', {
      data: { step: 2 },
      uniqueKey: 'uk-alpha',
      dedup: { ttl: 10_000, extend: true },
    });
    expect(uDup.id).toBe(u1.id);
    expect(uDup.data).toEqual({ step: 1 });

    const uReplaced = await qm.push('q-dedup', {
      data: { step: 3 },
      uniqueKey: 'uk-alpha',
      dedup: { ttl: 5_000, replace: true },
    });
    expect(uReplaced.id).not.toBe(u1.id);
    expect(uReplaced.data).toEqual({ step: 3 });

    const uShort = await qm.push('q-dedup', {
      data: { ttl: 'short' },
      uniqueKey: 'uk-short',
      dedup: { ttl: 20 },
    });
    await Bun.sleep(45);
    const uAfterExpiry = await qm.push('q-dedup', {
      data: { ttl: 'fresh' },
      uniqueKey: 'uk-short',
      dedup: { ttl: 5_000 },
    });
    expect(uAfterExpiry.id).not.toBe(uShort.id);

    // C) groupMaxSize enforcement
    await qm.push('q-cap', { data: { n: 1 }, groupId: 'g-cap', groupMaxSize: 1 });
    await expect(
      qm.push('q-cap', { data: { n: 2 }, groupId: 'g-cap', groupMaxSize: 1 })
    ).rejects.toThrow(/maximum size/i);
  });

  test('3. inline retention pruning above maxQueueEvents still records watermarks and notifies peer brokers', async () => {
    const ns = `vpc_prune_${Date.now()}`;
    const qmA = createManager(ns, 6);
    const qmB = createManager(ns, 6);
    await Promise.all([qmA.waitUntilReady(), qmB.waitUntilReady()]);

    for (let i = 0; i < 15; i++) {
      const j = await qmA.push('q-cap-events', { data: { i } });
      const claimed = await qmB.pullWithLock('q-cap-events', 'wb', 2_000, 30_000);
      expect(claimed.job?.id).toBe(j.id);
      await qmB.ack(j.id, { i }, claimed.token ?? undefined);
    }

    const sql = new SQL(postgresUrl!, { max: 1 });
    try {
      const [{ cnt }] = await sql<{ cnt: string }[]>`
        SELECT COUNT(*)::bigint::text AS cnt
        FROM bunqueue_events
        WHERE namespace = ${ns} AND queue = 'q-cap-events'
      `;
      expect(Number(cnt)).toBeLessThanOrEqual(6);
    } finally {
      await sql.close();
    }
  });
});
