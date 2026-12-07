/**
 * Unit regression tests for PostgresBrokerHeartbeatController & reclaimPurgedPostgresBrokerSession
 * concurrency, fencing, clean shutdown, and ambiguous-commit guards (runs in test:sandbox without PG).
 */
import { describe, expect, test } from 'bun:test';
import type { SQL } from 'bun';
import {
  PostgresBrokerHeartbeatController,
  postgresBrokerHeartbeatTimeoutMs,
} from '../src/infrastructure/persistence/postgres/brokerHeartbeat';
import {
  PostgresBrokerSessionFencedError,
  reclaimPurgedPostgresBrokerSession,
} from '../src/infrastructure/persistence/postgres/brokerSessions';
import { createPostgresConnection } from '../src/infrastructure/persistence/postgres/connection';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { PostgresMaintenanceFlights } from '../src/infrastructure/persistence/postgres/maintenanceFlights';
import { PostgresStorageHealthTracker } from '../src/infrastructure/persistence/postgres/storageHealth';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { deferred } from './support/postgres-event-race';

function makeConfig(
  overrides: Partial<ResolvedPostgresStorageConfig> = {}
): ResolvedPostgresStorageConfig {
  return {
    url: 'postgres://bq:bq@127.0.0.1:5432/bq',
    namespace: 'unit-hb',
    brokerId: 'b1',
    brokerSessionId: 's0',
    poolSize: 2,
    leaseDurationMs: 1_500,
    pollIntervalMs: 50,
    statementTimeoutMs: 5_000,
    lockTimeoutMs: 2_000,
    idleTransactionTimeoutMs: 5_000,
    maxQueueEvents: 100,
    ...overrides,
  } as ResolvedPostgresStorageConfig;
}

describe('PostgresBrokerHeartbeatController & reclaim concurrency guards (unit)', () => {
  test('SEVERE #1: late-resolving aborted reclaim does not clobber brokerSessionId', async () => {
    const gate = deferred<Array<{ session_id: string }>>();
    const ac = new AbortController();
    const config = makeConfig({ brokerSessionId: 's0' });
    const ctx = {
      sql: {
        begin: async () => await gate.promise,
      } as unknown as SQL,
      config,
    } as PostgresContext;

    const pending = reclaimPurgedPostgresBrokerSession(ctx, {
      signal: ac.signal,
      nextSessionId: 's1-ambiguous',
    });
    // Simulate client-side timeout abort while PG commit ACK is still in flight,
    // and another recovery rotating brokerSessionId to s2 before the stale ACK arrives.
    ac.abort();
    config.brokerSessionId = 's2-newer';
    gate.resolve([{ session_id: 's1-ambiguous' }]);

    await pending;
    expect(config.brokerSessionId).toBe('s2-newer');
  });

  test('SEVERE #2a: queued maintenance flight after permanent fencing never un-fences or clears health', async () => {
    const config = makeConfig({ brokerSessionId: 's0' });
    const health = new PostgresStorageHealthTracker(config);
    const firstHb = deferred<Array<{ broker_id: string }>>();
    let sqlCalls = 0;
    let beginCalls = 0;
    let stopMaintenanceCalled = 0;

    const sql = Object.assign(
      async () => {
        sqlCalls++;
        if (sqlCalls === 1) return await firstHb.promise;
        return [];
      },
      {
        begin: async () => {
          beginCalls++;
          // Simulate takeover broker gone by the time queued Heartbeat #2 runs.
          return [{ session_id: 's-illegal-reclaim' }];
        },
      }
    ) as unknown as SQL;

    const ctx = { sql, config } as PostgresContext;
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
    // Queue Heartbeat #2 into flight.pending BEFORE Heartbeat #1 fences.
    const p2 = flights.run('heartbeat', () => controller.run());

    // Heartbeat #1 gets 0 rows -> calls begin (genuine takeover throws fenced error).
    sql.begin = async () => {
      beginCalls++;
      if (beginCalls === 1) throw new PostgresBrokerSessionFencedError('b1');
      return [{ session_id: 's-illegal-reclaim' }];
    };
    firstHb.resolve([]);
    await Promise.all([p1, p2]);
    await flights.drain();

    expect(stopMaintenanceCalled).toBe(1);
    expect(beginCalls).toBe(1);
    expect(sqlCalls).toBe(1);
    expect(config.brokerSessionId).toBe('s0');
    expect(health.snapshot().ok).toBe(false);
    expect(health.snapshot().error).toContain('has been fenced');
  });

  test('SEVERE #2b: clean stop() during in-flight heartbeat resolves cleanly without fake timeout or wiping health', async () => {
    const config = makeConfig({ brokerSessionId: 's0' });
    const health = new PostgresStorageHealthTracker(config);
    health.record('maintenance:heartbeat', new Error('prior degraded error'));
    const wedged = deferred<Array<{ broker_id: string }>>();
    let retryScheduled = 0;

    const sql = (async () => await wedged.promise) as unknown as SQL;
    const ctx = { sql, config } as PostgresContext;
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
    await Bun.sleep(10);
    controller.stop();

    // Clean stop() MUST resolve (never throw PostgresBrokerHeartbeatTimeoutError).
    await expect(inFlight).resolves.toBeUndefined();
    expect(retryScheduled).toBe(0);
    expect(controller.isStopped()).toBe(true);
    // Prior health error must NOT be overwritten by a fake timeout or wiped.
    expect(health.snapshot().ok).toBe(false);
    expect(health.snapshot().error).toBe('prior degraded error');
    wedged.resolve([]);
  });

  test('SEVERE #1b: ambiguous-commit reclaim token is reused on retry and exposed for close() cleanup', async () => {
    const config = makeConfig({ brokerSessionId: 's0', leaseDurationMs: 1_000 });
    const health = new PostgresStorageHealthTracker(config);
    const seenTokens: string[] = [];
    const firstCommitHang = deferred<Array<{ session_id: string }>>();
    let attempt = 0;

    const fakeTx = Object.assign(
      async (strings: TemplateStringsArray, ...values: unknown[]) => {
        const text = strings.join(' ');
        if (text.includes('clock_timestamp')) return [{ now: Date.now() }];
        if (text.includes('SELECT session_id FROM bunqueue_brokers')) {
          return attempt === 1 ? [] : [{ session_id: seenTokens[0] }];
        }
        if (text.includes('INSERT INTO bunqueue_brokers')) {
          seenTokens.push(String(values[2]));
          return await firstCommitHang.promise;
        }
        return [];
      },
      { array: (v: unknown) => v }
    );

    const sql = Object.assign(async () => [], {
      begin: async (cb: (tx: typeof fakeTx) => Promise<unknown>) => {
        attempt++;
        return await cb(fakeTx);
      },
    }) as unknown as SQL;

    const ctx = { sql, config } as PostgresContext;
    const controller = new PostgresBrokerHeartbeatController({
      context: ctx,
      healthTracker: health,
      isClosing: () => false,
      isDraining: () => false,
      onPermanentlyFenced: () => undefined,
      scheduleRetry: () => undefined,
    });

    // Attempt 1 enters reclaim, sends INSERT with minted token, then times out client-side (~1s).
    await expect(controller.run()).rejects.toThrow('timed out');
    expect(seenTokens.length).toBe(1);
    const mintedToken = seenTokens[0];
    expect(controller.pendingReclaimSessionIds()).toContain(mintedToken);

    // Attempt 2 runs via fresh probe, reuses mintedToken, adopts committed row, and clears pending set.
    let probeUsed = false;
    let probeClosed = false;
    const probeSql = Object.assign(async () => [], {
      begin: async (cb: (tx: typeof fakeTx) => Promise<unknown>) => {
        attempt++;
        return await cb(fakeTx);
      },
      close: async () => {
        probeClosed = true;
      },
    }) as unknown as SQL;
    const controller2 = new PostgresBrokerHeartbeatController({
      context: ctx,
      healthTracker: health,
      isClosing: () => false,
      isDraining: () => false,
      onPermanentlyFenced: () => undefined,
      scheduleRetry: () => undefined,
      createProbe: () => {
        probeUsed = true;
        return probeSql;
      },
    });
    // Drive full 2-attempt cycle on controller2: Attempt 1 times out, Attempt 2 adopts via probe.
    attempt = 0;
    seenTokens.length = 0;
    const hang2 = deferred<Array<{ session_id: string }>>();
    const savedTx = fakeTx;
    ctx.sql = Object.assign(async () => [], {
      begin: async (cb: (tx: typeof savedTx) => Promise<unknown>) => {
        attempt++;
        return await cb(
          Object.assign(
            async (strings: TemplateStringsArray, ...values: unknown[]) => {
              const text = strings.join(' ');
              if (text.includes('clock_timestamp')) return [{ now: Date.now() }];
              if (text.includes('SELECT session_id FROM bunqueue_brokers')) return [];
              if (text.includes('INSERT INTO bunqueue_brokers')) {
                seenTokens.push(String(values[2]));
                return await hang2.promise;
              }
              return [];
            },
            { array: (v: unknown) => v }
          )
        );
      },
    }) as unknown as SQL;

    await expect(controller2.run()).rejects.toThrow('timed out');
    const tok2 = seenTokens[0];
    expect(controller2.pendingReclaimSessionIds()).toContain(tok2);
    await controller2.run();
    expect(probeUsed).toBe(true);
    expect(probeClosed).toBe(true);
    expect(config.brokerSessionId).toBe(tok2);
    expect(controller2.pendingReclaimSessionIds()).toEqual([]);

    // Original controller still retains its unconfirmed token across stop() for closeOnce() cleanup.
    controller.stop();
    expect(controller.pendingReclaimSessionIds()).toContain(mintedToken);
    firstCommitHang.resolve([{ session_id: mintedToken }]);
    hang2.resolve([{ session_id: tok2 }]);
  }, 10_000);

  test('MINOR #6: postgresBrokerHeartbeatTimeoutMs & createPostgresConnection handle invalid numeric options safely', () => {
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
    void conn.close({ timeout: 0 }).catch(() => undefined);
  });
});
