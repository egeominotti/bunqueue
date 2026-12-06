/**
 * Regression test for in-flight PostgreSQL admission aborts (SEVERE #1):
 * Under non-saturated gate concurrency (maxConcurrentOperations = 16), PUSH, PUSHB, and
 * PUSHF operations that have already passed postgresReady / postgresStore.now() and are
 * stalled in the SQL pool queue, on PostgreSQL locks inside BEGIN, or in transaction retry
 * backoff must abort and roll back cleanly with ZERO ghost rows when the client signal aborts.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { jobId } from '../src/domain/types/job';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { postgresAdvisoryLockName } from '../src/infrastructure/persistence/postgres/advisoryLocks';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { runPostgresTransactionWithRetry } from '../src/infrastructure/persistence/postgres/transactionRetry';
import { handlePush, handlePushBatch } from '../src/infrastructure/server/handlers/core';
import type { HandlerContext } from '../src/infrastructure/server/types';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { cleanupPostgresNamespace, deferred } from './support/postgres-event-race';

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
  const ctx: PostgresContext = {
    sql: { begin: beginImpl } as unknown as SQL,
    config: {
      url: 'postgres://unused',
      namespace: 'repro-inflight-abort',
      brokerId: 'broker-abort',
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
      maxQueueEvents: 100,
      maxMetricDataPoints: 60,
      maxCompletedJobs: 1000,
      maxJobResults: 1000,
    } as ResolvedPostgresStorageConfig,
  };
  return ctx;
}

describe('runPostgresTransactionWithRetry AbortSignal cancellation', () => {
  test('rejects pre-aborted signal without calling sql.begin', async () => {
    let beginCalls = 0;
    const ctx = makeFakeContext(async (fn) => {
      beginCalls++;
      return await fn({});
    });
    const controller = new AbortController();
    controller.abort();

    await expect(
      runPostgresTransactionWithRetry(ctx, async () => 'ghost', { signal: controller.signal })
    ).rejects.toThrow(/aborted/i);
    expect(beginCalls).toBe(0);
  });

  test('aborts after pool/begin stall before executing operation callback', async () => {
    const enteredBegin = deferred<undefined>();
    const releaseBegin = deferred<undefined>();
    let opCalls = 0;
    const ctx = makeFakeContext(async (fn) => {
      enteredBegin.resolve(undefined);
      await releaseBegin.promise;
      return await fn({});
    });
    const controller = new AbortController();

    const pending = runPostgresTransactionWithRetry(
      ctx,
      async () => {
        opCalls++;
        return 'ghost';
      },
      { signal: controller.signal }
    );
    await enteredBegin.promise;
    controller.abort();
    releaseBegin.resolve(undefined);

    await expect(pending).rejects.toThrow(/aborted/i);
    expect(opCalls).toBe(0);
  });

  test('aborts promptly during retry backoff without running a second attempt', async () => {
    let attempts = 0;
    const failedFirst = deferred<undefined>();
    const ctx = makeFakeContext(async () => {
      attempts++;
      if (attempts === 1) {
        failedFirst.resolve(undefined);
        throw pgLockTimeoutError();
      }
      return 'ghost';
    });
    const controller = new AbortController();

    const pending = runPostgresTransactionWithRetry(ctx, async () => 'ghost', {
      maxAttempts: 5,
      signal: controller.signal,
    });
    await failedFirst.promise;
    controller.abort();

    await expect(pending).rejects.toThrow(/aborted/i);
    expect(attempts).toBe(1);
  });

  test('pre-aborted PUSH and PUSHB short-circuit before dependency DB lookups', async () => {
    const controller = new AbortController();
    controller.abort();
    let depLookupCalls = 0;
    const ctx = {
      connectionSignal: controller.signal,
      queueManager: {
        findMissingDependenciesDurable: async () => {
          depLookupCalls++;
          return [];
        },
      },
    } as unknown as HandlerContext;

    const pushRes = await handlePush(
      { cmd: 'PUSH', queue: 'q', data: { v: 1 }, dependsOn: ['dep-1'] },
      ctx,
      'r1'
    );
    const batchRes = await handlePushBatch(
      { cmd: 'PUSHB', queue: 'q', jobs: [{ data: { v: 1 }, dependsOn: [jobId('dep-1')] }] },
      ctx,
      'r2'
    );
    expect(pushRes.ok).toBe(false);
    expect(batchRes.ok).toBe(false);
    expect(depLookupCalls).toBe(0);
  });
});

describe.if(Boolean(postgresUrl))(
  'In-flight PostgreSQL PUSH / PUSHB / PUSHF abort cleanly with 0 ghost rows',
  () => {
    afterAll(async () => {
      if (!postgresUrl) return;
      for (const ns of namespaces) {
        await cleanupPostgresNamespace(postgresUrl, ns);
      }
    });

    test('non-saturated in-flight push, pushBatch, and pushFlow stalled on real PG locks roll back with 0 ghost rows on abort', async () => {
      const namespace = `repro-pg-inflight-abort-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const queue = 'inflight-abort-q';
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'repro-inflight-broker',
          poolSize: 4,
          pollIntervalMs: 50,
          leaseDurationMs: 30_000,
          lockTimeoutMs: 10_000,
          maxConcurrentOperations: 16,
          maxQueuedOperations: 32,
        },
      });
      const blocker = new SQL(postgresUrl!, { max: 1 });
      const inspector = new SQL(postgresUrl!, { max: 1 });
      const queueLock = postgresAdvisoryLockName('queue-lifecycle', namespace, queue);
      let lockHeld = false;

      try {
        await manager.waitUntilReady();

        // Hold exclusive queue-lifecycle advisory lock so push/pushBatch/pushFlow pass
        // postgresReady, operationGate (16 slots free), and postgresStore.now(), then stall
        // inside BEGIN on real PostgreSQL lockPostgresAdmissionQueues.
        const [lockInfo] = await blocker<Array<{ lock_key: string }>>`
          SELECT hashtextextended(${queueLock}, 0)::text AS lock_key
        `;
        await blocker`SELECT pg_advisory_lock(hashtextextended(${queueLock}, 0))`;
        lockHeld = true;

        const pushAbort = new AbortController();
        const batchAbort = new AbortController();
        const flowAbort = new AbortController();

        const stalledPush = manager.push(queue, { data: { ghost: 'single' } }, pushAbort.signal);
        const stalledBatch = manager.pushBatch(
          queue,
          [{ data: { ghost: 'batch-1' } }, { data: { ghost: 'batch-2' } }],
          batchAbort.signal
        );
        const stalledFlow = manager.pushFlow(
          {
            jobs: [
              { id: jobId('ghost-flow-child'), queue, input: { data: { ghost: 'child' } } },
              {
                id: jobId('ghost-flow-parent'),
                queue,
                input: {
                  data: { ghost: 'parent' },
                  dependsOn: [jobId('ghost-flow-child')],
                },
              },
            ],
          },
          flowAbort.signal
        );

        // Deterministically wait until all 3 real PostgreSQL transactions are blocked on queueLock.
        const deadline = Date.now() + 5_000;
        let waiters = 0;
        while (Date.now() < deadline) {
          const [row] = await inspector<Array<{ count: number }>>`
            SELECT COUNT(*)::int AS count
            FROM pg_locks
            WHERE locktype = 'advisory'
              AND objsubid = 1
              AND granted = false
              AND ((classid::bigint << 32) | (objid::bigint & 4294967295)) = ${lockInfo.lock_key}::bigint
          `;
          waiters = row.count;
          if (waiters >= 3) break;
          await Bun.sleep(20);
        }
        expect(waiters).toBe(3);

        // Shed all three clients while their transactions are blocked in PostgreSQL.
        pushAbort.abort();
        batchAbort.abort();
        flowAbort.abort();

        // Attach settlement handlers before unlocking so concurrent rejections are always handled.
        const outcomesPromise = Promise.allSettled([stalledPush, stalledBatch, stalledFlow]);

        // Heal contention so all three transactions unblock inside BEGIN.
        await blocker`SELECT pg_advisory_unlock_all()`;
        lockHeld = false;

        const outcomes = await outcomesPromise;
        for (const outcome of outcomes) {
          expect(outcome.status).toBe('rejected');
          if (outcome.status === 'rejected') {
            expect(String(outcome.reason)).toMatch(/aborted/i);
          }
        }

        // Verify PostgreSQL rolled back cleanly with ZERO ghost rows and ZERO events.
        const [jobRow] = await inspector<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs
          WHERE namespace = ${namespace} AND queue = ${queue}
        `;
        const [eventRow] = await inspector<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_events
          WHERE namespace = ${namespace} AND queue = ${queue}
        `;
        expect(jobRow.count).toBe(0);
        expect(eventRow.count).toBe(0);
      } finally {
        if (lockHeld) {
          await blocker`SELECT pg_advisory_unlock_all()`.catch(() => undefined);
        }
        await Promise.allSettled([
          manager.shutdownPostgres(),
          blocker.close({ timeout: 5 }),
          inspector.close({ timeout: 5 }),
        ]);
      }
    });
  }
);
