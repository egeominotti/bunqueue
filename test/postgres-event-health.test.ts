import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import {
  PostgresEventStream,
  postgresEventDrainBatchSize,
} from '../src/infrastructure/persistence/postgres/events';
import { resolvePostgresRuntimeConfig } from '../src/infrastructure/persistence/postgres/runtimeConfig';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import {
  POSTGRES_DEFAULT_HEALTH_STALL_MS,
  PostgresStorageHealthTracker,
  postgresHealthStallMs,
} from '../src/infrastructure/persistence/postgres/storageHealth';
import { cleanupPostgresNamespace } from './support/postgres-event-race';
import { wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

interface DrainableEventStream {
  drain(): Promise<void>;
}

interface MaintainableStore {
  runMaintenance(operation: () => Promise<unknown>, subsystem?: string): Promise<void>;
}

interface RetriableEventStream {
  readonly retentionQueues: Set<string>;
  retentionRetryTimer: ReturnType<typeof setTimeout> | null;
  scheduleRetentionRetry(): void;
}

function makeRealContext(sql: SQL, namespace: string, pollIntervalMs = 25): PostgresContext {
  return {
    sql,
    config: resolvePostgresRuntimeConfig({
      url: postgresUrl!,
      namespace,
      brokerId: `event-health-${crypto.randomUUID().slice(0, 8)}`,
      poolSize: 2,
      leaseDurationMs: 30_000,
      pollIntervalMs,
      maxQueueEvents: 100,
      maxMetricDataPoints: 100,
    }),
  };
}

describe('PostgreSQL event stream health', () => {
  test('scales catch-up reads to the retained window within a bounded memory budget', () => {
    expect(postgresEventDrainBatchSize(1)).toBe(1_000);
    expect(postgresEventDrainBatchSize(4_096)).toBe(4_096);
    expect(postgresEventDrainBatchSize(10_000)).toBe(4_096);
    expect(postgresEventDrainBatchSize(1_000_000)).toBe(4_096);
  });

  test.skipIf(!postgresUrl)(
    'reports a failed durable drain and recovery after a complete retry',
    async () => {
      const namespace = `event-health-drain-${Date.now()}-${crypto.randomUUID()}`;
      const realSql = new SQL(postgresUrl!, { max: 2 });
      const failure = new Error('synthetic journal query failure');
      let nextFailure: Error | null = null;
      const { sql } = wrapRealPgWithFaultProxy(realSql, {
        onQuery: () => (nextFailure ? { throwError: nextFailure } : 'forward'),
      });
      const ctx = makeRealContext(sql, namespace);
      const stream = new PostgresEventStream(ctx);
      const statuses: Array<Error | null> = [];
      const unsubscribe = stream.subscribeDrainStatus((error) => statuses.push(error));

      try {
        await initializePostgresSchema(makeRealContext(realSql, namespace));

        nextFailure = failure;
        await (stream as unknown as DrainableEventStream).drain();
        expect(statuses).toEqual([failure]);

        nextFailure = null;
        await (stream as unknown as DrainableEventStream).drain();
        expect(statuses).toEqual([failure, null]);
      } finally {
        unsubscribe();
        await stream.close();
        await realSql.close({ timeout: 5 });
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'coalesces and cancels pending retention retries during close',
    async () => {
      const namespace = `event-health-retry-${Date.now()}-${crypto.randomUUID()}`;
      const realSql = new SQL(postgresUrl!, { max: 2 });
      const { sql, queries } = wrapRealPgWithFaultProxy(realSql);
      const stream = new PostgresEventStream(makeRealContext(sql, namespace));
      const retry = stream as unknown as RetriableEventStream;

      try {
        retry.retentionQueues.add('contended');
        retry.scheduleRetentionRetry();
        const scheduled = retry.retentionRetryTimer;
        retry.scheduleRetentionRetry();
        expect(retry.retentionRetryTimer).toBe(scheduled);

        await stream.close();
        expect(retry.retentionRetryTimer).toBeNull();
        await Bun.sleep(50);
        expect(queries).toHaveLength(0);
      } finally {
        await stream.close();
        await realSql.close({ timeout: 5 });
      }
    }
  );

  test('computes bounded stall thresholds and reports stalled flights without flicker', () => {
    expect(postgresHealthStallMs({ leaseDurationMs: 30_000, statementTimeoutMs: 30_000 })).toBe(
      POSTGRES_DEFAULT_HEALTH_STALL_MS
    );
    expect(postgresHealthStallMs({ leaseDurationMs: 1_500, statementTimeoutMs: 30_000 })).toBe(
      1_500
    );
    expect(postgresHealthStallMs({ leaseDurationMs: 30_000, statementTimeoutMs: 200 })).toBe(1_000);
    expect(
      postgresHealthStallMs({
        leaseDurationMs: Number.MAX_SAFE_INTEGER,
        statementTimeoutMs: Number.NaN,
      })
    ).toBe(POSTGRES_DEFAULT_HEALTH_STALL_MS);

    const tracker = new PostgresStorageHealthTracker(
      resolvePostgresRuntimeConfig({
        url: 'postgres://localhost/bunqueue',
        brokerId: 'health-unit',
        namespace: 'health-unit',
        leaseDurationMs: 1_500,
        statementTimeoutMs: 1_500,
      })
    );

    tracker.beginFlight('event-stream', 'PostgreSQL event stream', 10_000);
    expect(tracker.snapshot(11_499).ok).toBe(true);
    expect(tracker.snapshot(11_500)).toMatchObject({
      ok: false,
      since: 10_000,
      error: 'PostgreSQL event stream stalled for 1500ms (threshold 1500ms)',
    });

    // Progress refresh resets the stall clock; explicit record replaces flight without flicker.
    tracker.beginFlight('event-stream', 'PostgreSQL event stream', 11_400);
    expect(tracker.snapshot(12_000).ok).toBe(true);
    tracker.record('event-stream', new Error('socket reset'));
    expect(tracker.snapshot(20_000)).toMatchObject({ ok: false, error: 'socket reset' });
    tracker.clear('event-stream');
    expect(tracker.snapshot(20_000)).toMatchObject({ ok: true, error: null, since: null });
  });

  test.skipIf(!postgresUrl)(
    'ends drain activity tracking even when retentionRetryTimer skips clear status',
    async () => {
      const namespace = `event-health-activity-${Date.now()}-${crypto.randomUUID()}`;
      const realSql = new SQL(postgresUrl!, { max: 2 });
      const events: boolean[] = [];
      const ctx = makeRealContext(realSql, namespace, 5_000);
      const stream = new PostgresEventStream(ctx, (active) => events.push(active));
      const retry = stream as unknown as RetriableEventStream;

      try {
        await initializePostgresSchema(ctx);
        retry.retentionQueues.add('contended');
        retry.scheduleRetentionRetry();
        await (stream as unknown as DrainableEventStream).drain();
        // Drain starts active (true) and always ends inactive (false); if the 250ms retry
        // timer fires mid-drain under slow DB load, drainLoop may emit an extra active tick
        // before settling to false in finally.
        expect(events.length).toBeGreaterThanOrEqual(2);
        expect(events[0]).toBe(true);
        expect(events[events.length - 1]).toBe(false);
        expect(events.slice(0, -1).every((active) => active === true)).toBe(true);
      } finally {
        await stream.close();
        await realSql.close({ timeout: 5 });
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'keeps a journal failure unhealthy until the event stream itself recovers',
    async () => {
      const namespace = `test-event-health-${Date.now()}-${crypto.randomUUID()}`;
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: `event-health-runtime-${crypto.randomUUID().slice(0, 8)}`,
        pollIntervalMs: 60_000,
      });
      const origSql = store.context.sql;
      let failJournal = false;

      try {
        await store.initialize();
        // Wait for the initial LISTEN onConnect drain to settle before injecting faults.
        await Bun.sleep(25);
        await (store.events as unknown as DrainableEventStream).drain();
        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (
              failJournal &&
              (sqlText.includes('bunqueue_event_commits') ||
                sqlText.includes('bunqueue_event_prune_watermarks'))
            ) {
              return { throwError: new Error('synthetic persistent journal failure') };
            }
            return 'forward';
          },
        });
        store.context.sql = faultSql;

        const stream = store.events as unknown as DrainableEventStream;
        failJournal = true;
        await stream.drain();
        expect(store.health()).toMatchObject({
          ok: false,
          error: 'synthetic persistent journal failure',
        });

        await (store as unknown as MaintainableStore).runMaintenance(async () => undefined);
        expect(store.health().ok).toBe(false);

        failJournal = false;
        await stream.drain();
        // If a queued follow-up drain was still finishing, run one more clean drain to observe recovery.
        await stream.drain();
        expect(store.health()).toMatchObject({ ok: true, error: null, since: null });
      } finally {
        store.context.sql = origSql;
        await store.close();
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'keeps one failed maintenance subsystem unhealthy across unrelated successes',
    async () => {
      const namespace = `test-maintenance-health-${Date.now()}-${crypto.randomUUID()}`;
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: `maintenance-health-runtime-${crypto.randomUUID().slice(0, 8)}`,
        pollIntervalMs: 60_000,
      });
      try {
        await store.initialize();
        const runtime = store as unknown as MaintainableStore;
        await runtime.runMaintenance(async () => {
          throw new Error('synthetic persistent DLQ failure');
        }, 'dlq');
        expect(store.health()).toMatchObject({
          ok: false,
          error: 'synthetic persistent DLQ failure',
        });

        await runtime.runMaintenance(async () => undefined, 'heartbeat');
        expect(store.health()).toMatchObject({
          ok: false,
          error: 'synthetic persistent DLQ failure',
        });

        await runtime.runMaintenance(async () => undefined, 'dlq');
        expect(store.health()).toMatchObject({ ok: true, error: null, since: null });
      } finally {
        await store.close();
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});
