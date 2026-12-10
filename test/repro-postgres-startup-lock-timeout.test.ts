/**
 * Regression test for Proxmox Soak v3 ("Jepsen Apocalypse") Bug #1:
 * A PostgreSQL broker restarting while peer brokers are under heavy load or mid-partition
 * must NOT crash on startup with PostgreSQL 55P03 ("canceling statement due to lock timeout")
 * in initializePostgresSchema, registerPostgresBroker, sweepPostgresEventRetention, or
 * runPostgresStartupMaintenance.
 */
import { afterAll, describe, expect, test } from 'bun:test';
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
import { runPostgresStartupMaintenance } from '../src/infrastructure/persistence/postgres/runtimeMaintenance';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import { sweepPostgresEventRetention } from '../src/infrastructure/persistence/postgres/telemetry';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function pgLockTimeoutError(): Error & { sqlState: string; errno: string } {
  const err = new Error('canceling statement due to lock timeout') as Error & {
    sqlState: string;
    errno: string;
  };
  err.sqlState = '55P03';
  err.errno = '55P03';
  return err;
}

function makeFakeContext(beginImpl: (fn: (tx: unknown) => Promise<unknown>) => Promise<unknown>) {
  const queries: string[] = [];
  const sql = Object.assign(
    async (strings: TemplateStringsArray, ..._values: unknown[]) => {
      const q = strings.join('?');
      queries.push(q);
      if (q.includes('FROM bunqueue_brokers')) return [];
      if (q.includes('FROM bunqueue_event_retention_state')) return [{ queue: 'hot-q' }];
      if (q.includes('clock_timestamp')) return [{ now_ms: Date.now() }];
      return [];
    },
    { begin: beginImpl }
  );
  const ctx: PostgresContext = {
    sql: sql as unknown as SQL,
    config: {
      url: 'postgres://unused',
      namespace: 'repro-startup-55p03',
      brokerId: 'broker-boot',
      brokerSessionId: 'session-1',
      poolSize: 2,
      leaseDurationMs: 30_000,
      pollIntervalMs: 100,
      statementTimeoutMs: 30_000,
      lockTimeoutMs: 100,
      idleTransactionTimeoutMs: 30_000,
      maxConcurrentOperations: 16,
      maxQueuedOperations: 128,
      maxSnapshotJobs: 10_000,
      maxSnapshotPayloadBytes: 64 * 1024 * 1024,
      maxCompletedPayloadBytes: 16 * 1024 * 1024,
      maxQueueEvents: 2,
      maxMetricDataPoints: 60,
      maxCompletedJobs: 1000,
      maxJobResults: 1000,
    } as ResolvedPostgresStorageConfig,
  };
  return { ctx, queries };
}

describe('PostgreSQL startup lock_timeout (55P03) resilience', () => {
  test('initializePostgresSchema retries transient 55P03 lock timeout and succeeds', async () => {
    let attempts = 0;
    const { ctx } = makeFakeContext(async () => {
      attempts++;
      if (attempts < 3) throw pgLockTimeoutError();
      return undefined;
    });

    await expect(initializePostgresSchema(ctx)).resolves.toBeUndefined();
    expect(attempts).toBe(3);
  });

  test('registerPostgresBroker retries transient 55P03 lock timeout while still failing immediately on active duplicate brokerId', async () => {
    let attempts = 0;
    const { ctx } = makeFakeContext(async () => {
      attempts++;
      if (attempts < 3) throw pgLockTimeoutError();
      return [{ broker_id: 'broker-boot' }];
    });

    await expect(registerPostgresBroker(ctx)).resolves.toBeUndefined();
    expect(attempts).toBe(3);

    // Non-retryable duplicate active brokerId must fail on attempt 1 without retrying.
    let dupAttempts = 0;
    const dupCtx = makeFakeContext(async () => {
      dupAttempts++;
      return [];
    }).ctx;
    await expect(registerPostgresBroker(dupCtx)).rejects.toBeInstanceOf(
      PostgresBrokerIdentityInUseError
    );
    expect(dupAttempts).toBe(1);

    // Bounded by statementTimeoutMs so a slow 55P03 does not multiply lockTimeoutMs beyond budget.
    let budgetAttempts = 0;
    const { ctx: tightCtx } = makeFakeContext(async () => {
      budgetAttempts++;
      await Bun.sleep(15);
      throw pgLockTimeoutError();
    });
    (tightCtx.config as { statementTimeoutMs: number }).statementTimeoutMs = 10;
    await expect(registerPostgresBroker(tightCtx)).rejects.toThrow(/lock timeout/i);
    expect(budgetAttempts).toBe(1);
  });

  test('sweepPostgresEventRetention uses non-blocking try-lock instead of blocking on contended queue', async () => {
    const txQueries: string[] = [];
    const { ctx } = makeFakeContext(async (fn) => {
      const tx = Object.assign(
        async (strings: TemplateStringsArray) => {
          const q = strings.join('?');
          txQueries.push(q);
          if (q.includes('pg_try_advisory_xact_lock')) return [{ acquired: false }];
          if (q.includes('pg_advisory_xact_lock')) throw pgLockTimeoutError();
          return [];
        },
        { notify: async () => undefined }
      );
      return await fn(tx);
    });

    await expect(sweepPostgresEventRetention(ctx)).resolves.toBe(0);
    expect(txQueries.some((q) => q.includes('pg_try_advisory_xact_lock'))).toBe(true);
    expect(txQueries.some((q) => q.includes('DELETE FROM bunqueue_events'))).toBe(false);
  });

  test('runPostgresStartupMaintenance defers transient 55P03 contention instead of crashing broker boot', async () => {
    const { ctx } = makeFakeContext(async () => {
      throw pgLockTimeoutError();
    });
    const flowFailures = new PostgresFlowFailureMaintenance(ctx, async () => undefined);

    await expect(runPostgresStartupMaintenance(ctx, flowFailures)).resolves.toBeUndefined();
  });

  test('runPostgresStartupMaintenance still throws non-retryable fatal errors', async () => {
    const { ctx } = makeFakeContext(async () => {
      throw new Error('fatal database corruption');
    });
    const flowFailures = new PostgresFlowFailureMaintenance(ctx, async () => undefined);

    await expect(runPostgresStartupMaintenance(ctx, flowFailures)).rejects.toThrow(
      'fatal database corruption'
    );
  });
});

describe.if(Boolean(postgresUrl))(
  'PostgreSQL startup lock_timeout resilience against real PostgreSQL',
  () => {
    afterAll(async () => {
      if (!postgresUrl) return;
      for (const ns of namespaces) {
        await cleanupPostgresNamespace(postgresUrl, ns);
      }
    });

    test('second broker boots cleanly when peer holds event-retention, completion-retention, and cron-startup advisory locks longer than lockTimeoutMs', async () => {
      const namespace = `repro-pg-startup-locks-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const queue = 'contended-startup-q';

      // High retention caps on peer so seeded events and completion tombstones are NOT pruned inline.
      const peer = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'peer-broker',
        poolSize: 2,
        maxQueueEvents: 100,
        maxCompletedJobs: 100,
      });
      const blocker = new SQL(postgresUrl!, { max: 1 });
      const booting = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'booting-broker',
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
      }
    });
  }
);
