/**
 * Regression test for Proxmox Soak v3 ("Jepsen Apocalypse") Bug #1:
 * A PostgreSQL broker restarting while peer brokers are under heavy load or mid-partition
 * must NOT crash on startup with PostgreSQL 55P03 ("canceling statement due to lock timeout")
 * in initializePostgresSchema, registerPostgresBroker, sweepPostgresEventRetention, or
 * runPostgresStartupMaintenance.
 */
import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { createJob, jobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { postgresAdvisoryLockName } from '../src/infrastructure/persistence/postgres/advisoryLocks';
import {
  PostgresBrokerIdentityInUseError,
  registerPostgresBroker,
} from '../src/infrastructure/persistence/postgres/brokerSessions';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { PostgresFlowFailureMaintenance } from '../src/infrastructure/persistence/postgres/flowFailureMaintenance';
import { resolvePostgresRuntimeConfig } from '../src/infrastructure/persistence/postgres/runtimeConfig';
import { runPostgresStartupMaintenance } from '../src/infrastructure/persistence/postgres/runtimeMaintenance';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import { sweepPostgresEventRetention } from '../src/infrastructure/persistence/postgres/telemetry';
import { cleanupPostgresNamespace, deferred } from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

function makeRealContext(
  sql: SQL,
  namespace: string,
  overrides: {
    brokerId?: string;
    statementTimeoutMs?: number;
    lockTimeoutMs?: number;
    maxQueueEvents?: number;
  } = {}
): PostgresContext {
  return {
    sql,
    config: resolvePostgresRuntimeConfig({
      url: postgresUrl!,
      namespace,
      brokerId: overrides.brokerId ?? `broker-boot-${crypto.randomUUID().slice(0, 8)}`,
      poolSize: 2,
      statementTimeoutMs: overrides.statementTimeoutMs ?? 30_000,
      lockTimeoutMs: overrides.lockTimeoutMs ?? 100,
      maxQueueEvents: overrides.maxQueueEvents ?? 2,
    }),
  };
}

describe('PostgreSQL startup lock_timeout (55P03) resilience', () => {
  test.skipIf(!postgresUrl)(
    'initializePostgresSchema retries transient 55P03 lock timeout and succeeds',
    async () => {
      const namespace = `repro-pg-schema-55p03-${Date.now()}-${crypto.randomUUID()}`;
      const realSql = new SQL(postgresUrl!, { max: 2 });
      try {
        // Ensure shared schema exists first so the proxied run executes real catalog checks.
        await initializePostgresSchema(makeRealContext(realSql, namespace));

        let attempts = 0;
        const { sql } = wrapRealPgWithFaultProxy(realSql, {
          onBegin: () => {
            attempts++;
            if (attempts < 3) {
              return {
                throwError: createPgError(
                  'canceling statement due to lock timeout',
                  '55P03',
                  '55P03'
                ),
              };
            }
            return 'forward';
          },
        });

        await expect(
          initializePostgresSchema(makeRealContext(sql, namespace))
        ).resolves.toBeUndefined();
        expect(attempts).toBe(3);
      } finally {
        await realSql.close({ timeout: 5 });
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'registerPostgresBroker retries transient 55P03 lock timeout while still failing immediately on active duplicate brokerId',
    async () => {
      const namespace = `repro-pg-register-55p03-${Date.now()}-${crypto.randomUUID()}`;
      const realSql = new SQL(postgresUrl!, { max: 2 });
      const brokerId = `broker-boot-${crypto.randomUUID().slice(0, 8)}`;

      try {
        await initializePostgresSchema(makeRealContext(realSql, namespace, { brokerId }));

        // 1. Retries transient 55P03 lock timeout and registers real broker row on attempt 3.
        let attempts = 0;
        const { sql: retrySql } = wrapRealPgWithFaultProxy(realSql, {
          onBegin: () => {
            attempts++;
            if (attempts < 3) {
              return {
                throwError: createPgError(
                  'canceling statement due to lock timeout',
                  '55P03',
                  '55P03'
                ),
              };
            }
            return 'forward';
          },
        });
        const bootCtx = makeRealContext(retrySql, namespace, { brokerId });
        await expect(registerPostgresBroker(bootCtx)).resolves.toBeUndefined();
        expect(attempts).toBe(3);

        const [registered] = await realSql<Array<{ broker_id: string; session_id: string }>>`
          SELECT broker_id, session_id FROM bunqueue_brokers
          WHERE namespace = ${namespace} AND broker_id = ${brokerId}
        `;
        expect(registered?.broker_id).toBe(brokerId);
        expect(registered?.session_id).toBe(bootCtx.config.brokerSessionId);

        // 2. Active duplicate brokerId fails immediately without retrying on pre-check or TOCTOU conflict.
        let directDupBegins = 0;
        const { sql: directDupSql } = wrapRealPgWithFaultProxy(realSql, {
          onBegin: () => {
            directDupBegins++;
            return 'forward';
          },
        });
        await expect(
          registerPostgresBroker(makeRealContext(directDupSql, namespace, { brokerId }))
        ).rejects.toBeInstanceOf(PostgresBrokerIdentityInUseError);
        expect(directDupBegins).toBe(0);

        const raceBrokerId = `broker-race-${crypto.randomUUID().slice(0, 8)}`;
        const enteredRaceBegin = deferred<undefined>();
        const releaseRaceBegin = deferred<undefined>();
        let raceDupAttempts = 0;
        const { sql: raceDupSql } = wrapRealPgWithFaultProxy(realSql, {
          onBegin: () => {
            raceDupAttempts++;
            enteredRaceBegin.resolve(undefined);
            return { beforeWait: releaseRaceBegin.promise };
          },
        });
        const racePromise = registerPostgresBroker(
          makeRealContext(raceDupSql, namespace, { brokerId: raceBrokerId })
        );
        await enteredRaceBegin.promise;
        // Peer claims raceBrokerId after racer's pre-check passed, forcing 0 rows returned inside BEGIN.
        await registerPostgresBroker(
          makeRealContext(realSql, namespace, { brokerId: raceBrokerId })
        );
        releaseRaceBegin.resolve(undefined);
        await expect(racePromise).rejects.toBeInstanceOf(PostgresBrokerIdentityInUseError);
        expect(raceDupAttempts).toBe(1);

        // 3. Bounded by statementTimeoutMs so a slow 55P03 does not multiply lockTimeoutMs beyond budget.
        let budgetAttempts = 0;
        const { sql: tightSql } = wrapRealPgWithFaultProxy(realSql, {
          onBegin: async () => {
            budgetAttempts++;
            await Bun.sleep(15);
            return {
              throwError: createPgError(
                'canceling statement due to lock timeout',
                '55P03',
                '55P03'
              ),
            };
          },
        });
        const tightCtx = makeRealContext(tightSql, namespace, {
          brokerId: `broker-tight-${crypto.randomUUID().slice(0, 8)}`,
          statementTimeoutMs: 10,
        });
        await expect(registerPostgresBroker(tightCtx)).rejects.toThrow(/lock timeout/i);
        expect(budgetAttempts).toBe(1);
      } finally {
        await realSql.close({ timeout: 5 });
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'sweepPostgresEventRetention uses non-blocking try-lock instead of blocking on contended queue',
    async () => {
      const namespace = `repro-pg-sweep-trylock-${Date.now()}-${crypto.randomUUID()}`;
      const queue = 'hot-q';
      const peer = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: `peer-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        maxQueueEvents: 100,
      });
      const blocker = new SQL(postgresUrl!, { max: 1 });
      const sweepSql = new SQL(postgresUrl!, { max: 2 });
      const eventLock = postgresAdvisoryLockName('event-retention', namespace, queue);
      let lockHeld = false;

      try {
        await peer.initialize();
        for (let i = 0; i < 3; i++) {
          await peer.insert(createJob(jobId(`hot-${i}`), queue, { data: { i } }));
        }

        await blocker`SELECT pg_advisory_lock(hashtextextended(${eventLock}, 0))`;
        lockHeld = true;

        const { sql: proxiedSql, queries } = wrapRealPgWithFaultProxy(sweepSql);
        const sweepCtx = makeRealContext(proxiedSql, namespace, { maxQueueEvents: 2 });

        await expect(sweepPostgresEventRetention(sweepCtx)).resolves.toBe(0);
        expect(queries.some((q) => q.includes('pg_try_advisory_xact_lock'))).toBe(true);
        expect(queries.some((q) => q.includes('DELETE FROM bunqueue_events'))).toBe(false);
      } finally {
        if (lockHeld) {
          await blocker`SELECT pg_advisory_unlock_all()`.catch(() => undefined);
        }
        await Promise.allSettled([
          peer.close(),
          blocker.close({ timeout: 5 }),
          sweepSql.close({ timeout: 5 }),
        ]);
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'runPostgresStartupMaintenance defers transient 55P03 contention instead of crashing broker boot',
    async () => {
      const namespace = `repro-pg-maint-defer-${Date.now()}-${crypto.randomUUID()}`;
      const realSql = new SQL(postgresUrl!, { max: 2 });

      try {
        await initializePostgresSchema(makeRealContext(realSql, namespace));

        let lockTimeoutsInjected = 0;
        const { sql } = wrapRealPgWithFaultProxy(realSql, {
          onBegin: () => {
            lockTimeoutsInjected++;
            return {
              throwError: createPgError(
                'canceling statement due to lock timeout',
                '55P03',
                '55P03'
              ),
            };
          },
        });
        const ctx = makeRealContext(sql, namespace);
        const flowFailures = new PostgresFlowFailureMaintenance(ctx, async () => undefined);

        await expect(runPostgresStartupMaintenance(ctx, flowFailures)).resolves.toBeUndefined();
        expect(lockTimeoutsInjected).toBeGreaterThan(0);
      } finally {
        await realSql.close({ timeout: 5 });
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'runPostgresStartupMaintenance still throws non-retryable fatal errors',
    async () => {
      const namespace = `repro-pg-maint-fatal-${Date.now()}-${crypto.randomUUID()}`;
      const realSql = new SQL(postgresUrl!, { max: 2 });

      try {
        await initializePostgresSchema(makeRealContext(realSql, namespace));

        const { sql } = wrapRealPgWithFaultProxy(realSql, {
          onBegin: () => ({ throwError: new Error('fatal database corruption') }),
        });
        const ctx = makeRealContext(sql, namespace);
        const flowFailures = new PostgresFlowFailureMaintenance(ctx, async () => undefined);

        await expect(runPostgresStartupMaintenance(ctx, flowFailures)).rejects.toThrow(
          'fatal database corruption'
        );
      } finally {
        await realSql.close({ timeout: 5 });
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});

describe('PostgreSQL startup lock_timeout resilience against real PostgreSQL', () => {
  test.skipIf(!postgresUrl)(
    'second broker boots cleanly when peer holds event-retention, completion-retention, and cron-startup advisory locks longer than lockTimeoutMs',
    async () => {
      const namespace = `repro-pg-startup-locks-${Date.now()}-${crypto.randomUUID()}`;
      const queue = 'contended-startup-q';

      // High retention caps on peer so seeded events and completion tombstones are NOT pruned inline.
      const peer = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: `peer-broker-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        maxQueueEvents: 100,
        maxCompletedJobs: 100,
      });
      const blocker = new SQL(postgresUrl!, { max: 1 });
      const booting = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: `booting-broker-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        lockTimeoutMs: 100,
        maxQueueEvents: 2,
        maxCompletedJobs: 1,
      });

      const eventLock = postgresAdvisoryLockName('event-retention', namespace, queue);
      const completionLock = postgresAdvisoryLockName('completion-retention', namespace);
      const cronLock = postgresAdvisoryLockName('cron-startup', namespace);
      let locksHeld = false;

      try {
        await peer.initialize();
        // Seed > maxQueueEvents(2) events AND > maxCompletedJobs(1) removeOnComplete tombstones.
        for (let i = 0; i < 3; i++) {
          await peer.insert(
            createJob(jobId(`seed-${i}`), queue, { data: { i }, removeOnComplete: true })
          );
        }
        const claimed = await peer.claim(queue, 3, 'peer-worker', 30_000);
        expect(claimed.length).toBe(3);
        for (const item of claimed) {
          const res = await peer.complete(item.job.id, item.token, { ok: true }, true);
          expect(res.applied).toBe(true);
        }

        const [evBefore] = await blocker<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_events
          WHERE namespace = ${namespace} AND queue = ${queue}
        `;
        const [compBefore] = await blocker<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_completions
          WHERE namespace = ${namespace}
        `;
        expect(evBefore.count).toBeGreaterThan(2);
        expect(compBefore.count).toBeGreaterThan(1);

        // Hold all three startup maintenance advisory locks in an unrelated session.
        await blocker`SELECT pg_advisory_lock(hashtextextended(${eventLock}, 0))`;
        await blocker`SELECT pg_advisory_lock(hashtextextended(${completionLock}, 0))`;
        await blocker`SELECT pg_advisory_lock(hashtextextended(${cronLock}, 0))`;
        locksHeld = true;

        // Booting broker must succeed without failing with 55P03 lock timeout.
        await expect(booting.initialize()).resolves.toBeUndefined();

        // Overflow rows remain untouched while locks are held, proving contended paths skipped/deferred.
        const [evAfter] = await blocker<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_events
          WHERE namespace = ${namespace} AND queue = ${queue}
        `;
        const [compAfter] = await blocker<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_completions
          WHERE namespace = ${namespace}
        `;
        expect(evAfter.count).toBe(evBefore.count);
        expect(compAfter.count).toBe(compBefore.count);
      } finally {
        if (locksHeld) {
          await blocker`SELECT pg_advisory_unlock_all()`.catch(() => undefined);
        }
        await Promise.allSettled([booting.close(), peer.close(), blocker.close({ timeout: 5 })]);
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});
