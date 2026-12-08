/**
 * Regression test for HTTP GET /health latency & saturation under PostgreSQL storage.
 *
 * Uncovered during 5-VM Proxmox Soak v3 where healthy PostgreSQL brokers answered
 * /live in 2ms and /ready in 3ms, but /health hung for 4.88s-7.07s (exceeding
 * bunqueue healthcheck's 5s timeout) because healthEndpointDurable() called
 * getStatsDurable() unconditionally with no degraded fast-path, no single-flight
 * coalescing, and no AbortSignal timeout budget behind PostgresOperationGate.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { PostgresOperationGate } from '../src/application/postgres-queue-manager/operationGate';
import { PostgresQueueManagerQueries } from '../src/application/postgres-queue-manager/queries';
import { QueueManager } from '../src/application/queueManager';
import { createHttpServer } from '../src/infrastructure/server/http';

type StatsResult = ReturnType<QueueManager['getStats']>;
type DurableManager = QueueManager & {
  getStatsDurable?: (signal?: AbortSignal) => Promise<StatsResult>;
};

const managers: QueueManager[] = [];
const servers: ReturnType<typeof createHttpServer>[] = [];

afterEach(() => {
  for (const server of servers.splice(0)) server.stop();
  for (const manager of managers.splice(0)) manager.shutdown();
});

function createServerWithManager(queueManager: QueueManager): {
  server: ReturnType<typeof createHttpServer>;
  healthUrl: string;
} {
  managers.push(queueManager);
  const server = createHttpServer(queueManager, {
    port: 0,
    hostname: '127.0.0.1',
    getTcpConnectionCount: () => 5,
  });
  servers.push(server);
  return { server, healthUrl: new URL('/health', server.server.url).toString() };
}

describe('HTTP /health bounded durable stats regression', () => {
  test('returns 503 immediately when storage is already degraded without calling getStatsDurable', async () => {
    const qm = new QueueManager() as DurableManager;
    qm.getStorageStatus = () => ({
      diskFull: false,
      error: 'PostgreSQL broker heartbeat stalled for 5000ms',
      since: 1_700_000_000_000,
    });
    let durableCalls = 0;
    qm.getStatsDurable = () => {
      durableCalls++;
      // Simulates blackholed PostgreSQL socket that never answers quickly.
      return new Promise<StatsResult>(() => {});
    };

    const { healthUrl } = createServerWithManager(qm);
    const started = performance.now();
    const res = await fetch(healthUrl, { signal: AbortSignal.timeout(300) });
    const elapsedMs = performance.now() - started;

    expect(res.status).toBe(503);
    expect(elapsedMs).toBeLessThan(200);
    expect(durableCalls).toBe(0);
    expect(await res.json()).toMatchObject({
      ok: false,
      status: 'degraded',
      storage: {
        diskFull: false,
        error: 'Internal server error',
        since: 1_700_000_000_000,
      },
    });
  });

  test('falls back within probe budget and aborts queued PostgresOperationGate waiter via real getStatsDurable', async () => {
    const qm = new QueueManager() as DurableManager;
    await qm.push('health-fallback-q', { data: { ok: true } });

    const gate = new PostgresOperationGate(1, 16);
    let releaseBlocker!: () => void;
    let blockerRunning!: () => void;
    const blockerStarted = new Promise<void>((resolve) => {
      blockerRunning = resolve;
    });
    const blockerPromise = gate.run(async () => {
      blockerRunning();
      await new Promise<void>((resolve) => {
        releaseBlocker = resolve;
      });
    }, 'normal');
    await blockerStarted;

    let dbCountCalls = 0;
    const realGetStatsDurable = PostgresQueueManagerQueries.prototype.getStatsDurable;
    const fakePgReceiver = {
      runPostgresOperation: <T>(
        op: () => Promise<T>,
        priority: 'normal' | 'critical' = 'normal',
        signal?: AbortSignal
      ) => gate.run(op, priority, signal),
      postgresReady: Promise.resolve(),
      postgresStore: {
        getCounts: async () => {
          dbCountCalls++;
          return {
            waiting: 99,
            active: 0,
            completed: 999,
            failed: 0,
            delayed: 0,
            prioritized: 0,
            waitingChildren: 0,
          };
        },
      },
      buildStats: () => qm.getStats(),
    };
    qm.getStatsDurable = (signal?: AbortSignal) =>
      (
        realGetStatsDurable as (
          this: typeof fakePgReceiver,
          signal?: AbortSignal
        ) => Promise<StatsResult>
      ).call(fakePgReceiver, signal);

    const { healthUrl } = createServerWithManager(qm);
    try {
      const started = performance.now();
      const res = await fetch(healthUrl, { signal: AbortSignal.timeout(1_500) });
      const elapsedMs = performance.now() - started;

      expect(res.status).toBe(200);
      expect(elapsedMs).toBeLessThan(1_200);
      expect(await res.json()).toMatchObject({
        ok: true,
        status: 'healthy',
        queues: { waiting: 1 },
        connections: { tcp: 5 },
      });
    } finally {
      releaseBlocker();
      await blockerPromise;
    }

    // Because the aborted /health waiter was evicted from PostgresOperationGate.queued,
    // releasing the saturated slot must never execute the cancelled DB count query.
    expect(dbCountCalls).toBe(0);
  });

  test('coalesces concurrent /health probes into one in-flight getStatsDurable call and refreshes after completion', async () => {
    const qm = new QueueManager() as DurableManager;
    let durableCalls = 0;
    let authoritativeCompleted = 777;
    qm.getStatsDurable = async () => {
      durableCalls++;
      await Bun.sleep(60);
      return { ...qm.getStats(), completed: authoritativeCompleted };
    };

    const { healthUrl } = createServerWithManager(qm);
    const responses = await Promise.all(
      Array.from({ length: 10 }, () => fetch(healthUrl, { signal: AbortSignal.timeout(1_500) }))
    );
    const bodies = await Promise.all(
      responses.map(async (res) => {
        expect(res.status).toBe(200);
        return (await res.json()) as { ok: boolean; queues: { completed: number } };
      })
    );

    expect(durableCalls).toBe(1);
    for (const body of bodies) {
      expect(body.ok).toBe(true);
      expect(body.queues.completed).toBe(777);
    }

    // After the single-flight completes, a new probe fetches fresh authoritative counts.
    authoritativeCompleted = 888;
    const nextRes = await fetch(healthUrl, { signal: AbortSignal.timeout(1_500) });
    expect(nextRes.status).toBe(200);
    expect(durableCalls).toBe(2);
    expect(await nextRes.json()).toMatchObject({
      ok: true,
      queues: { completed: 888 },
    });
  });

  test('does not pile on additional getStatsDurable queries while an already-running slow query drains', async () => {
    const qm = new QueueManager() as DurableManager;
    let durableCalls = 0;
    let releaseSlowQuery!: () => void;
    let slowMode = true;
    qm.getStatsDurable = async () => {
      durableCalls++;
      if (slowMode) {
        await new Promise<void>((resolve) => {
          releaseSlowQuery = resolve;
        });
      }
      return { ...qm.getStats(), completed: 4242 };
    };

    const { healthUrl } = createServerWithManager(qm);

    // First probe times out its durable budget and falls back cleanly.
    const first = await fetch(healthUrl, { signal: AbortSignal.timeout(1_500) });
    expect(first.status).toBe(200);
    expect(durableCalls).toBe(1);

    // Burst of probes while the slow DB query is still running must return fast
    // from snapshot fallback without spawning extra DB queries.
    const burstStart = performance.now();
    const burst = await Promise.all(
      Array.from({ length: 5 }, () => fetch(healthUrl, { signal: AbortSignal.timeout(500) }))
    );
    const burstElapsedMs = performance.now() - burstStart;
    for (const res of burst) expect(res.status).toBe(200);
    expect(burstElapsedMs).toBeLessThan(250);
    expect(durableCalls).toBe(1);

    // Once the slow query drains, subsequent probes resume authoritative DB reads.
    slowMode = false;
    releaseSlowQuery();
    await Bun.sleep(20);

    const fresh = await fetch(healthUrl, { signal: AbortSignal.timeout(1_500) });
    expect(fresh.status).toBe(200);
    expect(durableCalls).toBe(2);
    expect(await fresh.json()).toMatchObject({
      ok: true,
      queues: { completed: 4242 },
    });
  });

  test('reports 503 degraded if storage degrades while getStatsDurable is in flight or fails', async () => {
    const qm = new QueueManager() as DurableManager;
    let degraded = false;
    qm.getStorageStatus = () =>
      degraded
        ? { diskFull: false, error: 'Connection closed', since: 1_700_000_000_001 }
        : { diskFull: false, error: null, since: null };
    qm.getStatsDurable = async () => {
      await Bun.sleep(20);
      degraded = true;
      throw new Error('Connection closed');
    };

    const { healthUrl } = createServerWithManager(qm);
    const res = await fetch(healthUrl, { signal: AbortSignal.timeout(1_500) });
    expect(res.status).toBe(503);
    expect(await res.json()).toMatchObject({
      ok: false,
      status: 'degraded',
      storage: {
        diskFull: false,
        error: 'Internal server error',
        since: 1_700_000_000_001,
      },
    });
  });
});
