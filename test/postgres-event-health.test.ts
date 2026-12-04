import { describe, expect, test } from 'bun:test';
import type { SQL } from 'bun';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import {
  PostgresEventStream,
  postgresEventDrainBatchSize,
} from '../src/infrastructure/persistence/postgres/events';
import {
  POSTGRES_DEFAULT_HEALTH_STALL_MS,
  PostgresStorageHealthTracker,
  postgresHealthStallMs,
} from '../src/infrastructure/persistence/postgres/storageHealth';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

interface DrainableEventStream {
  drain(): Promise<void>;
  reportDrainStatus(error: Error | null): void;
}

interface MaintainableStore {
  runMaintenance(operation: () => Promise<unknown>, subsystem?: string): Promise<void>;
}

interface RetriableEventStream {
  readonly retentionQueues: Set<string>;
  retentionRetryTimer: ReturnType<typeof setTimeout> | null;
  scheduleRetentionRetry(): void;
}

function fakeContext(execute: () => Promise<unknown[]>): PostgresContext {
  return {
    sql: execute as unknown as SQL,
    config: {
      url: 'postgresql://unused',
      namespace: 'event-health-unit',
      brokerId: 'event-health-unit',
      poolSize: 2,
      leaseDurationMs: 30_000,
      pollIntervalMs: 25,
      maxQueueEvents: 100,
      maxMetricDataPoints: 100,
    } as PostgresContext['config'],
  };
}

describe('PostgreSQL event stream health', () => {
  test('scales catch-up reads to the retained window within a bounded memory budget', () => {
    expect(postgresEventDrainBatchSize(1)).toBe(1_000);
    expect(postgresEventDrainBatchSize(4_096)).toBe(4_096);
    expect(postgresEventDrainBatchSize(10_000)).toBe(4_096);
    expect(postgresEventDrainBatchSize(1_000_000)).toBe(4_096);
  });

  test('reports a failed durable drain and recovery after a complete retry', async () => {
    const failure = new Error('synthetic journal query failure');
    let nextFailure: Error | null = failure;
    const stream = new PostgresEventStream(
      fakeContext(async () => {
        if (nextFailure) throw nextFailure;
        return [];
      })
    );
    const statuses: Array<Error | null> = [];
    const unsubscribe = stream.subscribeDrainStatus((error) => statuses.push(error));

    try {
      await (stream as unknown as DrainableEventStream).drain();
      expect(statuses).toEqual([failure]);

      nextFailure = null;
      await (stream as unknown as DrainableEventStream).drain();
      expect(statuses).toEqual([failure, null]);
    } finally {
      unsubscribe();
      await stream.close();
    }
  });

  test('coalesces and cancels pending retention retries during close', async () => {
    let queries = 0;
    const stream = new PostgresEventStream(
      fakeContext(async () => {
        queries++;
        return [];
      })
    );
    const retry = stream as unknown as RetriableEventStream;
    retry.retentionQueues.add('contended');
    retry.scheduleRetentionRetry();
    const scheduled = retry.retentionRetryTimer;
    retry.scheduleRetentionRetry();
    expect(retry.retentionRetryTimer).toBe(scheduled);

    await stream.close();
    expect(retry.retentionRetryTimer).toBeNull();
    await Bun.sleep(50);
    expect(queries).toBe(0);
  });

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

    const tracker = new PostgresStorageHealthTracker({
      brokerId: 'health-unit',
      namespace: 'health-unit',
      leaseDurationMs: 1_500,
      statementTimeoutMs: 1_500,
    } as ResolvedPostgresStorageConfig);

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

  test('ends drain activity tracking even when retentionRetryTimer skips clear status', async () => {
    const events: boolean[] = [];
    const stream = new PostgresEventStream(
      fakeContext(async () => []),
      (active) => events.push(active)
    );
    const retry = stream as unknown as RetriableEventStream;
    retry.retentionQueues.add('contended');
    retry.scheduleRetentionRetry();
    try {
      await (stream as unknown as DrainableEventStream).drain();
      expect(events).toEqual([true, false]);
    } finally {
      await stream.close();
    }
  });

  test.skipIf(!postgresUrl)(
    'keeps a journal failure unhealthy until the event stream itself recovers',
    async () => {
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: `test-event-health-${Date.now()}-${crypto.randomUUID()}`,
        brokerId: 'event-health-runtime',
      });
      try {
        await store.initialize();
        const stream = store.events as unknown as DrainableEventStream;
        stream.reportDrainStatus(new Error('synthetic persistent journal failure'));
        expect(store.health()).toMatchObject({
          ok: false,
          error: 'synthetic persistent journal failure',
        });

        await (store as unknown as MaintainableStore).runMaintenance(async () => undefined);
        expect(store.health().ok).toBe(false);

        stream.reportDrainStatus(null);
        expect(store.health()).toMatchObject({ ok: true, error: null, since: null });
      } finally {
        await store.close();
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'keeps one failed maintenance subsystem unhealthy across unrelated successes',
    async () => {
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: `test-maintenance-health-${Date.now()}-${crypto.randomUUID()}`,
        brokerId: 'maintenance-health-runtime',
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
      }
    }
  );
});
