/**
 * Regression test for Skeptic R2 SEVERE #1 (pre-COMMIT abort window):
 * When a client's AbortSignal fires mid-transaction (after lockPostgresAdmissionQueues,
 * lockPostgresAdmissionKeys, and databaseNow(tx) have already completed — e.g., while
 * blocked on a SELECT ... FOR UPDATE row lock in findById or during post-lock writes),
 * runPostgresTransactionWithRetry must reject before COMMIT so PostgreSQL executes ROLLBACK
 * and commits ZERO ghost jobs, ZERO row mutations, and ZERO ghost events.
 */
import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { runPostgresTransactionWithRetry } from '../src/infrastructure/persistence/postgres/transactionRetry';
import { cleanupPostgresNamespace, deferred } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

describe('runPostgresTransactionWithRetry pre-COMMIT AbortSignal guard', () => {
  test.skipIf(!postgresUrl)(
    'rolls back instead of committing when signal aborts during operation(tx)',
    async () => {
      const namespace = `repro-pg-precommit-tx-${Date.now()}-${crypto.randomUUID()}`;
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: `precommit-tx-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
      });
      const inspector = new SQL(postgresUrl!, { max: 1 });
      const controller = new AbortController();

      try {
        await store.initialize();

        await expect(
          runPostgresTransactionWithRetry(
            store.context,
            async (tx) => {
              await tx`
                INSERT INTO bunqueue_queue_state (namespace, queue, paused)
                VALUES (${namespace}, 'ghost-precommit-q', TRUE)
              `;
              controller.abort();
              return 'ghost-commit';
            },
            { signal: controller.signal }
          )
        ).rejects.toThrow(/aborted/i);

        // Real PostgreSQL ROLLBACK must have discarded the uncommitted INSERT.
        const [row] = await inspector<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_queue_state
          WHERE namespace = ${namespace} AND queue = 'ghost-precommit-q'
        `;
        expect(row.count).toBe(0);
      } finally {
        await Promise.allSettled([store.close(), inspector.close({ timeout: 5 })]);
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});

describe('Pre-COMMIT rollback when client aborts after lock acquisition inside PG transaction', () => {
  test.skipIf(!postgresUrl)(
    'rolls back replacement push blocked on real PG row lock (findById FOR UPDATE) after signal aborts',
    async () => {
      const namespace = `repro-pg-precommit-${Date.now()}-${crypto.randomUUID()}`;
      const queue = 'precommit-abort-q';
      const customId = 'reusable-terminal-job-1';
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: `repro-precommit-${crypto.randomUUID().slice(0, 8)}`,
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
      const rowLocked = deferred<undefined>();
      const releaseRowLock = deferred<undefined>();
      let blockerTx: Promise<void> | null = null;

      try {
        await manager.waitUntilReady();

        // Seed and complete a retained terminal job so a re-push with the same customId passes
        // all advisory locks + databaseNow(tx), then reaches findById (SELECT ... FOR UPDATE).
        const seeded = await manager.push(queue, { customId, data: { gen: 1 } });
        const claimed = await manager.pullWithLock(queue, 'seed-worker', 0, 30_000);
        expect(claimed.job?.id).toBe(seeded.id);
        expect(claimed.token).toBeTruthy();
        await manager.ack(seeded.id, { ok: true }, claimed.token!);

        const [eventsBefore] = await inspector<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_events
          WHERE namespace = ${namespace} AND queue = ${queue}
        `;

        // Hold ONLY the row lock on bunqueue_jobs (no advisory locks), so admitPostgresJob passes
        // databaseNow + pre-write abort check and blocks on real PG row lock in findById.
        blockerTx = blocker.begin(async (tx) => {
          const locked = await tx<Array<{ id: string; state: string }>>`
            SELECT id, state FROM bunqueue_jobs
            WHERE namespace = ${namespace} AND id = ${customId}
            FOR UPDATE
          `;
          expect(locked.length).toBe(1);
          expect(locked[0].state).toBe('completed');
          rowLocked.resolve(undefined);
          await releaseRowLock.promise;
        });
        await rowLocked.promise;

        const pushAbort = new AbortController();
        const stalledReplacement = manager.push(
          queue,
          { customId, data: { gen: 2, ghost: true } },
          pushAbort.signal
        );

        // Deterministically wait until the replacement tx is genuinely waiting on the PG row lock.
        const deadline = Date.now() + 5_000;
        let waitingOnRowLock = false;
        while (Date.now() < deadline) {
          const [row] = await inspector<Array<{ count: number }>>`
            SELECT COUNT(*)::int AS count
            FROM pg_stat_activity
            WHERE datname = current_database()
              AND wait_event_type = 'Lock'
              AND wait_event IN ('transactionid', 'tuple')
              AND query LIKE '%bunqueue_jobs%'
          `;
          if (row.count >= 1) {
            waitingOnRowLock = true;
            break;
          }
          await Bun.sleep(20);
        }
        expect(waitingOnRowLock).toBe(true);

        // Shed the client while admitPostgresJob is blocked past databaseNow(tx) on findById.
        pushAbort.abort();

        // Release the row lock so admitPostgresJob unblocks, runs its writes, and hits pre-COMMIT.
        releaseRowLock.resolve(undefined);
        await blockerTx;
        blockerTx = null;

        await expect(stalledReplacement).rejects.toThrow(/aborted/i);

        // Verify PostgreSQL executed ROLLBACK: original completed row untouched, 0 new events!
        const [jobRow] = await inspector<Array<{ state: string; count: number }>>`
          SELECT state, COUNT(*)::int AS count FROM bunqueue_jobs
          WHERE namespace = ${namespace} AND id = ${customId}
          GROUP BY state
        `;
        const [eventsAfter] = await inspector<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_events
          WHERE namespace = ${namespace} AND queue = ${queue}
        `;
        expect(jobRow.state).toBe('completed');
        expect(jobRow.count).toBe(1);
        expect(eventsAfter.count).toBe(eventsBefore.count);
      } finally {
        releaseRowLock.resolve(undefined);
        if (blockerTx) await blockerTx.catch(() => undefined);
        await Promise.allSettled([
          manager.shutdownPostgres(),
          blocker.close({ timeout: 5 }),
          inspector.close({ timeout: 5 }),
        ]);
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});
