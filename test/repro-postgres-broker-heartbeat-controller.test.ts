/**
 * Regression tests for PostgresBrokerHeartbeatController & reclaimPurgedPostgresBrokerSession
 * concurrency, fencing, clean shutdown, and ambiguous-commit guards against real PostgreSQL.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import {
  PostgresBrokerHeartbeatController,
  postgresBrokerHeartbeatTimeoutMs,
} from '../src/infrastructure/persistence/postgres/brokerHeartbeat';
import {
  reclaimPurgedPostgresBrokerSession,
  registerPostgresBroker,
} from '../src/infrastructure/persistence/postgres/brokerSessions';
import { createPostgresConnection } from '../src/infrastructure/persistence/postgres/connection';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { PostgresMaintenanceFlights } from '../src/infrastructure/persistence/postgres/maintenanceFlights';
import { PostgresStorageHealthTracker } from '../src/infrastructure/persistence/postgres/storageHealth';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { cleanupPostgresNamespace, deferred, eventually } from './support/postgres-event-race';
import { wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const createdNamespaces: string[] = [];

function makeNamespace(label: string): string {
  const ns = `repro-pg-hb-ctrl-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  createdNamespaces.push(ns);
  return ns;
}

function makeConfig(
  overrides: Partial<ResolvedPostgresStorageConfig> = {}
): ResolvedPostgresStorageConfig {
  return {
    url: postgresUrl ?? 'postgres://bq:bq@127.0.0.1:5432/bq',
    namespace: 'unit-hb',
    brokerId: 'b1',
    brokerSessionId: 's0',
    poolSize: 4,
    leaseDurationMs: 1_500,
    pollIntervalMs: 50,
    statementTimeoutMs: 5_000,
    lockTimeoutMs: 2_000,
    idleTransactionTimeoutMs: 5_000,
    maxQueueEvents: 100,
    ...overrides,
  } as ResolvedPostgresStorageConfig;
}

async function ensureSchema(namespace: string): Promise<void> {
  const bootstrap = new PostgresQueueStore({
    url: postgresUrl!,
    namespace,
    brokerId: 'schema-bootstrap',
    poolSize: 2,
    pollIntervalMs: 60_000,
  });
  try {
    await bootstrap.initialize();
  } finally {
    await bootstrap.close();
  }
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of createdNamespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
}, 30_000);

describe('PostgresBrokerHeartbeatController & reclaim concurrency guards', () => {
  test.skipIf(!postgresUrl)(
    'SEVERE #1: late-resolving aborted reclaim does not clobber brokerSessionId',
    async () => {
      const ns = makeNamespace('severe-1');
      await ensureSchema(ns);
      const sql = new SQL(postgresUrl!, { max: 4 });
      const gate = deferred<void>();
      const ac = new AbortController();
      const config = makeConfig({ url: postgresUrl!, namespace: ns, brokerSessionId: 's0' });
      try {
        const { sql: faultSql } = wrapRealPgWithFaultProxy(sql, {
          onBegin: () => ({ afterWait: gate.promise }),
        });
        const ctx: PostgresContext = { sql: faultSql, config };

        const pending = reclaimPurgedPostgresBrokerSession(ctx, {
          signal: ac.signal,
          nextSessionId: 's1-ambiguous',
        });
        // Wait until PostgreSQL actually committed s1-ambiguous while the commit ACK is held in afterWait.
        expect(
          await eventually(async () => {
            const rows = await sql<Array<{ session_id: string }>>`
              SELECT session_id FROM bunqueue_brokers
              WHERE namespace = ${ns} AND broker_id = ${config.brokerId}
            `;
            return rows[0]?.session_id === 's1-ambiguous';
          }, 5_000)
        ).toBe(true);
        // Simulate client-side timeout abort while PG commit ACK is still in flight,
        // and another recovery rotating brokerSessionId to s2 before the stale ACK arrives.
        ac.abort();
        config.brokerSessionId = 's2-newer';
        gate.resolve();

        await pending;
        expect(config.brokerSessionId).toBe('s2-newer');
      } finally {
        gate.resolve();
        await sql.close({ timeout: 5 });
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'SEVERE #2a: queued maintenance flight after permanent fencing never un-fences or clears health',
    async () => {
      const ns = makeNamespace('severe-2a');
      await ensureSchema(ns);
      const sql = new SQL(postgresUrl!, { max: 4 });
      const config = makeConfig({ url: postgresUrl!, namespace: ns, brokerSessionId: 's0' });
      const health = new PostgresStorageHealthTracker(config);
      const firstHbStarted = deferred<void>();
      const firstHbGate = deferred<void>();
      let sqlCalls = 0;
      let beginCalls = 0;
      let stopMaintenanceCalled = 0;

      try {
        await registerPostgresBroker({ sql, config });

        const { sql: faultSql } = wrapRealPgWithFaultProxy(sql, {
          onBegin: () => {
            beginCalls++;
            return 'forward';
          },
          onQuery: (text) => {
            if (text.includes('UPDATE bunqueue_brokers')) {
              sqlCalls++;
              if (sqlCalls === 1) {
                firstHbStarted.resolve();
                return { beforeWait: firstHbGate.promise };
              }
            }
            return 'forward';
          },
        });
        const ctx: PostgresContext = { sql: faultSql, config };

        let controller!: PostgresBrokerHeartbeatController;
        const flights = new PostgresMaintenanceFlights((subsystem, error) => {
          const key = `maintenance:${subsystem}`;
          if (error === null) {
            if (!controller.isFenced()) health.clear(key);
          } else {
            health.record(key, error);
          }
        });
        controller = new PostgresBrokerHeartbeatController({
          context: ctx,
          healthTracker: health,
          isClosing: () => false,
          isDraining: () => false,
          onPermanentlyFenced: () => {
            stopMaintenanceCalled++;
            controller.stop();
            flights.close();
          },
          scheduleRetry: () => void flights.run('heartbeat', () => controller.run()),
        });

        const p1 = flights.run('heartbeat', () => controller.run());
        await firstHbStarted.promise;
        // Queue Heartbeat #2 into flight.pending BEFORE Heartbeat #1 fences.
        const p2 = flights.run('heartbeat', () => controller.run());

        // Real takeover in PostgreSQL by another broker session for the same brokerId.
        await sql`
          UPDATE bunqueue_brokers SET session_id = 'takeover-session'
          WHERE namespace = ${ns} AND broker_id = ${config.brokerId}
        `;
        firstHbGate.resolve();
        await Promise.all([p1, p2]);
        await flights.drain();

        expect(stopMaintenanceCalled).toBe(1);
        expect(beginCalls).toBe(1);
        expect(sqlCalls).toBe(1);
        expect(config.brokerSessionId).toBe('s0');
        expect(health.snapshot().ok).toBe(false);
        expect(health.snapshot().error).toContain('has been fenced');
      } finally {
        firstHbGate.resolve();
        await sql.close({ timeout: 5 });
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'SEVERE #2b: clean stop() during in-flight heartbeat resolves cleanly without fake timeout or wiping health',
    async () => {
      const ns = makeNamespace('severe-2b');
      await ensureSchema(ns);
      const sql = new SQL(postgresUrl!, { max: 2 });
      const config = makeConfig({ url: postgresUrl!, namespace: ns, brokerSessionId: 's0' });
      const health = new PostgresStorageHealthTracker(config);
      health.record('maintenance:heartbeat', new Error('prior degraded error'));
      const entered = deferred<void>();
      const wedged = deferred<void>();
      let retryScheduled = 0;

      try {
        await registerPostgresBroker({ sql, config });
        const { sql: faultSql } = wrapRealPgWithFaultProxy(sql, {
          onQuery: (text) => {
            if (text.includes('UPDATE bunqueue_brokers')) {
              entered.resolve();
              return { beforeWait: wedged.promise };
            }
            return 'forward';
          },
        });
        const ctx: PostgresContext = { sql: faultSql, config };
        const controller = new PostgresBrokerHeartbeatController({
          context: ctx,
          healthTracker: health,
          isClosing: () => false,
          isDraining: () => false,
          onPermanentlyFenced: () => undefined,
          scheduleRetry: () => {
            retryScheduled++;
          },
        });

        const inFlight = controller.run();
        await entered.promise;
        controller.stop();

        // Clean stop() MUST resolve (never throw PostgresBrokerHeartbeatTimeoutError).
        await expect(inFlight).resolves.toBeUndefined();
        expect(retryScheduled).toBe(0);
        expect(controller.isStopped()).toBe(true);
        // Prior health error must NOT be overwritten by a fake timeout or wiped.
        expect(health.snapshot().ok).toBe(false);
        expect(health.snapshot().error).toBe('prior degraded error');
      } finally {
        wedged.resolve();
        await sql.close({ timeout: 5 });
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'SEVERE #1b: ambiguous-commit reclaim token is reused on retry and exposed for close() cleanup',
    async () => {
      const ns = makeNamespace('severe-1b');
      await ensureSchema(ns);
      const sql = new SQL(postgresUrl!, { max: 4 });
      const firstCommitHang = deferred<void>();
      const secondCommitHang = deferred<void>();

      try {
        // Broker 1: Attempt 1 commits reclaim in real PG, then hangs on commit ACK past timeout;
        // Attempt 2 runs via a fresh real PG probe, reuses mintedToken, adopts committed row, and clears pending set.
        const config1 = makeConfig({
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'b1-adopt',
          brokerSessionId: 's0',
          leaseDurationMs: 1_000,
        });
        const health1 = new PostgresStorageHealthTracker(config1);
        const { sql: faultSql1 } = wrapRealPgWithFaultProxy(sql, {
          onBegin: () => ({ afterWait: firstCommitHang.promise }),
        });
        const ctx1: PostgresContext = { sql: faultSql1, config: config1 };

        let probeUsed = false;
        let probeClosed = false;
        const controller1 = new PostgresBrokerHeartbeatController({
          context: ctx1,
          healthTracker: health1,
          isClosing: () => false,
          isDraining: () => false,
          onPermanentlyFenced: () => undefined,
          scheduleRetry: () => undefined,
          createProbe: () => {
            probeUsed = true;
            const realProbe = createPostgresConnection(config1, { max: 1 });
            return new Proxy(realProbe, {
              get(target, prop, receiver) {
                const value = Reflect.get(target, prop, receiver);
                if (prop === 'close' && typeof value === 'function') {
                  return (...args: unknown[]) => {
                    probeClosed = true;
                    return Reflect.apply(value, target, args);
                  };
                }
                return typeof value === 'function' ? value.bind(target) : value;
              },
            });
          },
        });

        await expect(controller1.run()).rejects.toThrow('timed out');
        const pending1 = controller1.pendingReclaimSessionIds();
        expect(pending1).toHaveLength(1);
        const mintedToken = pending1[0];

        const [committedRow] = await sql<Array<{ session_id: string }>>`
          SELECT session_id FROM bunqueue_brokers
          WHERE namespace = ${ns} AND broker_id = ${config1.brokerId}
        `;
        expect(committedRow?.session_id).toBe(mintedToken);

        await controller1.run();
        expect(probeUsed).toBe(true);
        expect(probeClosed).toBe(true);
        expect(config1.brokerSessionId).toBe(mintedToken);
        expect(controller1.pendingReclaimSessionIds()).toEqual([]);

        // Broker 2: Unconfirmed reclaim token stays retained across stop() for closeOnce() cleanup.
        const config2 = makeConfig({
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'b2-unconfirmed',
          brokerSessionId: 's0',
          leaseDurationMs: 1_000,
        });
        const health2 = new PostgresStorageHealthTracker(config2);
        const { sql: faultSql2 } = wrapRealPgWithFaultProxy(sql, {
          onBegin: () => ({ afterWait: secondCommitHang.promise }),
        });
        const ctx2: PostgresContext = { sql: faultSql2, config: config2 };
        const controller2 = new PostgresBrokerHeartbeatController({
          context: ctx2,
          healthTracker: health2,
          isClosing: () => false,
          isDraining: () => false,
          onPermanentlyFenced: () => undefined,
          scheduleRetry: () => undefined,
        });

        await expect(controller2.run()).rejects.toThrow('timed out');
        const unconfirmed = controller2.pendingReclaimSessionIds();
        expect(unconfirmed).toHaveLength(1);
        controller2.stop();
        expect(controller2.pendingReclaimSessionIds()).toContain(unconfirmed[0]);
      } finally {
        firstCommitHang.resolve();
        secondCommitHang.resolve();
        await sql.close({ timeout: 5 });
      }
    },
    20_000
  );

  test('MINOR #6: postgresBrokerHeartbeatTimeoutMs & createPostgresConnection handle invalid numeric options safely', async () => {
    expect(
      Number.isFinite(
        postgresBrokerHeartbeatTimeoutMs({
          leaseDurationMs: Number.NaN,
          statementTimeoutMs: 30_000,
        })
      )
    ).toBe(true);
    const conn = createPostgresConnection(makeConfig(), { max: 0, connectionTimeout: Number.NaN });
    expect(conn).toBeDefined();
    await conn.close({ timeout: 0 }).catch(() => undefined);
  });
});
