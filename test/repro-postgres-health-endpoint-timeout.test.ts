/**
 * Regression test for HTTP GET /health latency & saturation under PostgreSQL storage.
 *
 * Uncovered during 5-VM Proxmox Soak v3 where healthy PostgreSQL brokers answered
 * /live in 2ms and /ready in 3ms, but /health hung for 4.88s-7.07s (exceeding
 * bunqueue healthcheck's 5s timeout) because healthEndpointDurable() called
 * getStatsDurable() unconditionally with no degraded fast-path, no single-flight
 * coalescing, and no AbortSignal timeout budget behind PostgresOperationGate.
 */
import { describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { createHttpServer } from '../src/infrastructure/server/http';
import {
  cleanupPostgresNamespace,
  deferred,
  postgresManagerStore,
} from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL ?? Bun.env.POSTGRES_URL;

function isGlobalCountsQuery(sqlText: string): boolean {
  return (
    sqlText.includes('FROM bunqueue_jobs') &&
    sqlText.includes('GROUP BY state') &&
    !sqlText.includes('AND queue =')
  );
}

function isQueueCountsQuery(sqlText: string): boolean {
  return (
    sqlText.includes('FROM bunqueue_jobs') &&
    sqlText.includes('GROUP BY state') &&
    sqlText.includes('AND queue =')
  );
}

async function withPgHealthServer(
  opts: { maxConcurrentOperations?: number; maxQueuedOperations?: number },
  fn: (ctx: {
    manager: PostgresQueueManager;
    healthUrl: string;
    namespace: string;
  }) => Promise<void>
): Promise<void> {
  const namespace = `repro-pg-health-${Date.now()}-${crypto.randomUUID()}`;
  const manager = new PostgresQueueManager({
    postgres: {
      url: postgresUrl!,
      namespace,
      brokerId: 'repro-pg-health',
      pollIntervalMs: 50,
      ...(opts.maxConcurrentOperations !== undefined && {
        maxConcurrentOperations: opts.maxConcurrentOperations,
      }),
      ...(opts.maxQueuedOperations !== undefined && {
        maxQueuedOperations: opts.maxQueuedOperations,
      }),
    },
  });
  const server = createHttpServer(manager, {
    port: 0,
    hostname: '127.0.0.1',
    getTcpConnectionCount: () => 5,
  });
  const healthUrl = new URL('/health', server.server.url).toString();
  const store = postgresManagerStore(manager);
  const origSql = store.context.sql;

  try {
    await manager.waitUntilReady();
    await fn({ manager, healthUrl, namespace });
  } finally {
    (store.context as { sql: typeof origSql }).sql = origSql;
    server.stop();
    await manager.shutdownPostgres();
    await cleanupPostgresNamespace(postgresUrl!, namespace);
  }
}

describe('HTTP /health bounded durable stats regression (real PostgreSQL)', () => {
  test.skipIf(!postgresUrl)(
    'returns 503 immediately when storage is already degraded without calling getStatsDurable',
    async () => {
      await withPgHealthServer({}, async ({ manager, healthUrl }) => {
        const store = postgresManagerStore(manager);
        const origSql = store.context.sql;
        const releaseHang = deferred<void>();
        let globalCountsCalls = 0;

        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (isGlobalCountsQuery(sqlText)) {
              globalCountsCalls++;
              return { beforeWait: releaseHang.promise };
            }
            return 'forward';
          },
        });
        (store.context as { sql: typeof origSql }).sql = faultSql;

        try {
          store.reportQueueRefresh(
            'health-degraded-q',
            new Error('PostgreSQL broker heartbeat stalled for 5000ms')
          );
          const started = performance.now();
          const res = await fetch(healthUrl, { signal: AbortSignal.timeout(300) });
          const elapsedMs = performance.now() - started;

          expect(res.status).toBe(503);
          expect(elapsedMs).toBeLessThan(200);
          expect(globalCountsCalls).toBe(0);
          const body = (await res.json()) as {
            ok: boolean;
            status: string;
            storage: { diskFull: boolean; error: string; since: number };
          };
          expect(body).toMatchObject({
            ok: false,
            status: 'degraded',
            storage: {
              diskFull: false,
              error: 'Internal server error',
            },
          });
          expect(body.storage.since).toBeNumber();
        } finally {
          releaseHang.resolve();
        }
      });
    }
  );

  test.skipIf(!postgresUrl)(
    'falls back within probe budget and aborts queued PostgresOperationGate waiter via real getStatsDurable',
    async () => {
      await withPgHealthServer(
        { maxConcurrentOperations: 1, maxQueuedOperations: 16 },
        async ({ manager, healthUrl }) => {
          await manager.push('health-fallback-q', { data: { ok: true } });

          const store = postgresManagerStore(manager);
          const origSql = store.context.sql;
          const blockerEntered = deferred<void>();
          const releaseBlocker = deferred<void>();
          let blockOnce = true;
          let globalCountsCalls = 0;

          const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
            onQuery: (sqlText) => {
              if (blockOnce && isQueueCountsQuery(sqlText)) {
                blockOnce = false;
                blockerEntered.resolve();
                return { beforeWait: releaseBlocker.promise };
              }
              if (isGlobalCountsQuery(sqlText)) {
                globalCountsCalls++;
              }
              return 'forward';
            },
          });
          (store.context as { sql: typeof origSql }).sql = faultSql;

          const blockerPromise = manager.getQueueJobCountsDurable('health-fallback-q');
          await blockerEntered.promise;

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
            releaseBlocker.resolve();
            await blockerPromise;
          }

          // Because the aborted /health waiter was evicted from PostgresOperationGate.queued,
          // releasing the saturated slot must never execute the cancelled DB count query.
          expect(globalCountsCalls).toBe(0);
        }
      );
    }
  );

  test.skipIf(!postgresUrl)(
    'coalesces concurrent /health probes into one in-flight getStatsDurable call and refreshes after completion',
    async () => {
      await withPgHealthServer({}, async ({ manager, healthUrl }) => {
        for (let i = 0; i < 2; i++) {
          await manager.push('health-coalesce-q', { data: { i } });
          const { job, token } = await manager.pullWithLock('health-coalesce-q', 'w1', 0);
          await manager.ack(job!.id, { done: i }, token ?? undefined);
        }

        const store = postgresManagerStore(manager);
        const origSql = store.context.sql;
        let globalCountsCalls = 0;

        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (isGlobalCountsQuery(sqlText)) {
              globalCountsCalls++;
              return { beforeWait: Bun.sleep(60) };
            }
            return 'forward';
          },
        });
        (store.context as { sql: typeof origSql }).sql = faultSql;

        const responses = await Promise.all(
          Array.from({ length: 10 }, () => fetch(healthUrl, { signal: AbortSignal.timeout(1_500) }))
        );
        const bodies = await Promise.all(
          responses.map(async (res) => {
            expect(res.status).toBe(200);
            return (await res.json()) as { ok: boolean; queues: { completed: number } };
          })
        );

        expect(globalCountsCalls).toBe(1);
        for (const body of bodies) {
          expect(body.ok).toBe(true);
          expect(body.queues.completed).toBe(2);
        }

        // Complete one more job in real PG and verify the next probe fetches fresh authoritative counts.
        (store.context as { sql: typeof origSql }).sql = origSql;
        await manager.push('health-coalesce-q', { data: { i: 2 } });
        const { job, token } = await manager.pullWithLock('health-coalesce-q', 'w1', 0);
        await manager.ack(job!.id, { done: 2 }, token ?? undefined);
        (store.context as { sql: typeof origSql }).sql = faultSql;

        const nextRes = await fetch(healthUrl, { signal: AbortSignal.timeout(1_500) });
        expect(nextRes.status).toBe(200);
        expect(globalCountsCalls).toBe(2);
        expect(await nextRes.json()).toMatchObject({
          ok: true,
          queues: { completed: 3 },
        });
      });
    }
  );

  test.skipIf(!postgresUrl)(
    'does not pile on additional getStatsDurable queries while an already-running slow query drains',
    async () => {
      await withPgHealthServer({}, async ({ manager, healthUrl }) => {
        await manager.push('health-slow-q', { data: { i: 1 } });
        const firstClaim = await manager.pullWithLock('health-slow-q', 'w1', 0);
        await manager.ack(firstClaim.job!.id, { ok: 1 }, firstClaim.token ?? undefined);

        const store = postgresManagerStore(manager);
        const origSql = store.context.sql;
        let globalCountsCalls = 0;
        let slowMode = true;
        const releaseSlowQuery = deferred<void>();

        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (isGlobalCountsQuery(sqlText)) {
              globalCountsCalls++;
              if (slowMode) {
                return { beforeWait: releaseSlowQuery.promise };
              }
            }
            return 'forward';
          },
        });
        (store.context as { sql: typeof origSql }).sql = faultSql;

        try {
          // First probe times out its durable budget and falls back cleanly.
          const first = await fetch(healthUrl, { signal: AbortSignal.timeout(1_500) });
          expect(first.status).toBe(200);
          expect(globalCountsCalls).toBe(1);

          // Burst of probes while the slow DB query is still running must return fast
          // from snapshot fallback without spawning extra DB queries.
          const burstStart = performance.now();
          const burst = await Promise.all(
            Array.from({ length: 5 }, () => fetch(healthUrl, { signal: AbortSignal.timeout(500) }))
          );
          const burstElapsedMs = performance.now() - burstStart;
          for (const res of burst) expect(res.status).toBe(200);
          expect(burstElapsedMs).toBeLessThan(250);
          expect(globalCountsCalls).toBe(1);

          // Complete another job in real PG while slow query is draining.
          (store.context as { sql: typeof origSql }).sql = origSql;
          await manager.push('health-slow-q', { data: { i: 2 } });
          const secondClaim = await manager.pullWithLock('health-slow-q', 'w1', 0);
          await manager.ack(secondClaim.job!.id, { ok: 2 }, secondClaim.token ?? undefined);

          // Once the slow query drains, subsequent probes resume authoritative DB reads.
          slowMode = false;
          releaseSlowQuery.resolve();
          await Bun.sleep(50);
          (store.context as { sql: typeof origSql }).sql = faultSql;

          const fresh = await fetch(healthUrl, { signal: AbortSignal.timeout(1_500) });
          expect(fresh.status).toBe(200);
          expect(globalCountsCalls).toBe(2);
          expect(await fresh.json()).toMatchObject({
            ok: true,
            queues: { completed: 2 },
          });
        } finally {
          slowMode = false;
          releaseSlowQuery.resolve();
        }
      });
    }
  );

  test.skipIf(!postgresUrl)(
    'reports 503 degraded if storage degrades while getStatsDurable is in flight or fails',
    async () => {
      await withPgHealthServer({}, async ({ manager, healthUrl }) => {
        const store = postgresManagerStore(manager);
        const origSql = store.context.sql;

        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: async (sqlText) => {
            if (isGlobalCountsQuery(sqlText)) {
              await Bun.sleep(20);
              store.reportQueueRefresh('health-degrade-q', new Error('Connection closed'));
              return { throwError: createPgError('Connection closed', '08006') };
            }
            return 'forward';
          },
        });
        (store.context as { sql: typeof origSql }).sql = faultSql;

        const res = await fetch(healthUrl, { signal: AbortSignal.timeout(1_500) });
        expect(res.status).toBe(503);
        const body = (await res.json()) as {
          ok: boolean;
          status: string;
          storage: { diskFull: boolean; error: string; since: number };
        };
        expect(body).toMatchObject({
          ok: false,
          status: 'degraded',
          storage: {
            diskFull: false,
            error: 'Internal server error',
          },
        });
        expect(body.storage.since).toBeNumber();
      });
    }
  );
});
