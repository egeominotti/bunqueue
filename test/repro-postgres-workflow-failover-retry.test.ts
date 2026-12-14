/**
 * Regression test for live PostgreSQL Primary Failover in PostgresWorkflowStore:
 * verifies rollback-certain pre-session failover errors (ERR_POSTGRES_CONNECTION_TIMEOUT,
 * 57P03 cannot_connect_now, 25006 read_only_sql_transaction, 08001, 08004) are retried
 * cleanly without retrying ambiguous post-commit I/O errors or constraint failures.
 */

import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import {
  isRetryableWorkflowPgFailoverError,
  runWorkflowPgFailoverRetry,
} from '../src/client/workflow/postgresConfig';
import {
  archivedPostgresExecutionCount,
  archivePostgresExecutions,
  cleanupPostgresExecutions,
} from '../src/client/workflow/postgresMaintenance';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import { deferred } from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL ?? Bun.env.POSTGRES_URL;

async function cleanupWorkflowNamespaces(
  url: string,
  namespaces: readonly string[]
): Promise<void> {
  const sql = new SQL(url, { max: 2 });
  try {
    for (const namespace of namespaces) {
      await sql`DELETE FROM bunqueue_workflow_executions WHERE namespace = ${namespace}`;
      await sql`DELETE FROM bunqueue_workflow_executions_archive WHERE namespace = ${namespace}`;
    }
  } finally {
    await sql.close({ timeout: 5 });
  }
}

describe('Workflow PostgreSQL failover retry classification', () => {
  test('classifies only rollback-certain pre-commit failover errors as retryable', () => {
    expect(
      isRetryableWorkflowPgFailoverError({
        code: 'ERR_POSTGRES_CONNECTION_TIMEOUT',
        message: 'Connection timeout after 5s (sent startup message, but never received response)',
      })
    ).toBe(true);
    expect(isRetryableWorkflowPgFailoverError({ errno: '57P03' })).toBe(true);
    expect(isRetryableWorkflowPgFailoverError({ errno: '25006' })).toBe(true);
    expect(isRetryableWorkflowPgFailoverError({ errno: '08001' })).toBe(true);
    expect(isRetryableWorkflowPgFailoverError({ errno: '08004' })).toBe(true);

    // Ambiguous post-commit I/O and application errors MUST NOT be retried
    expect(isRetryableWorkflowPgFailoverError({ code: 'ERR_POSTGRES_CONNECTION_CLOSED' })).toBe(
      false
    );
    expect(isRetryableWorkflowPgFailoverError({ errno: '57P01' })).toBe(false);
    expect(isRetryableWorkflowPgFailoverError({ errno: '23505' })).toBe(false);
    expect(isRetryableWorkflowPgFailoverError(new Error('generic failure'))).toBe(false);
  });

  test('retries transient failover startup timeouts with jittered backoff and aborts immediately when closed before or during sleep', async () => {
    const sleeps: number[] = [];
    let attempts = 0;
    const value = await runWorkflowPgFailoverRetry(
      async () => {
        attempts++;
        if (attempts === 1) throw { code: 'ERR_POSTGRES_CONNECTION_TIMEOUT' };
        if (attempts === 2) throw { errno: '25006' };
        if (attempts === 3) throw { errno: '57P03' };
        return 'promoted-ok';
      },
      () => false,
      async (ms) => {
        sleeps.push(ms);
      }
    );
    expect(value).toBe('promoted-ok');
    expect(attempts).toBe(4);
    expect(sleeps.length).toBe(3);
    expect(sleeps[0]).toBeGreaterThanOrEqual(200);
    expect(sleeps[1]).toBeGreaterThanOrEqual(500);
    expect(sleeps[2]).toBeGreaterThanOrEqual(1000);

    // Exhausting MAX_FAILOVER_ATTEMPTS (4) rethrows the last error
    let exhaustAttempts = 0;
    await expect(
      runWorkflowPgFailoverRetry(
        async () => {
          exhaustAttempts++;
          throw { errno: '57P03' };
        },
        () => false,
        async () => {}
      )
    ).rejects.toEqual({ errno: '57P03' });
    expect(exhaustAttempts).toBe(4);

    // Stops immediately when store is already closed
    let closedAttempts = 0;
    await expect(
      runWorkflowPgFailoverRetry(
        async () => {
          closedAttempts++;
          throw { code: 'ERR_POSTGRES_CONNECTION_TIMEOUT' };
        },
        () => true,
        async () => {}
      )
    ).rejects.toEqual({ code: 'ERR_POSTGRES_CONNECTION_TIMEOUT' });
    expect(closedAttempts).toBe(1);

    // Aborts immediately if store closes *during* the retry backoff sleep
    let closedDuringSleep = false;
    let midSleepAttempts = 0;
    await expect(
      runWorkflowPgFailoverRetry(
        async () => {
          midSleepAttempts++;
          throw { errno: '25006' };
        },
        () => closedDuringSleep,
        async () => {
          closedDuringSleep = true;
        }
      )
    ).rejects.toEqual({ errno: '25006' });
    expect(midSleepAttempts).toBe(1);

    // Never retries ambiguous ERR_POSTGRES_CONNECTION_CLOSED
    let ambigAttempts = 0;
    await expect(
      runWorkflowPgFailoverRetry(
        async () => {
          ambigAttempts++;
          throw { code: 'ERR_POSTGRES_CONNECTION_CLOSED' };
        },
        () => false,
        async () => {}
      )
    ).rejects.toEqual({ code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
    expect(ambigAttempts).toBe(1);
  });

  test.skipIf(!postgresUrl)(
    'PostgresWorkflowStore.ping() does not retry cold failover errors while cleanup/archive retry per-batch without losing counts',
    async () => {
      const runTag = `${Date.now()}-${crypto.randomUUID()}`;
      const nsA = `repro-wf-failover-a-${runTag}`;
      const nsB = `repro-wf-failover-b-${runTag}`;
      const nsCleanup = `repro-wf-failover-clean-${runTag}`;
      const nsArchive = `repro-wf-failover-arch-${runTag}`;

      try {
        // 1A. Race A: cold ping() starts first alongside cold get() — ping fails fast on attempt 1
        //     without poisoning get()'s retrying ensureReady(true) against real PostgreSQL.
        const storeA = new PostgresWorkflowStore({ url: postgresUrl!, namespace: nsA });
        const origSqlA = (storeA as unknown as { sql: SQL }).sql;
        let beginCallsA = 0;
        const { sql: faultSqlA } = wrapRealPgWithFaultProxy(origSqlA, {
          onBegin: () => {
            beginCallsA++;
            if (beginCallsA <= 2) {
              return {
                throwError: createPgError('the database system is starting up', '57P03', '57P03'),
              };
            }
            return 'forward';
          },
        });
        (storeA as unknown as { sql: SQL }).sql = faultSqlA;
        try {
          const pingStart = Date.now();
          const pingPromise = storeA.ping();
          const getPromise = storeA.get('missing-exec');
          await expect(pingPromise).rejects.toMatchObject({ errno: '57P03' });
          expect(Date.now() - pingStart).toBeLessThan(150);
          expect(await getPromise).toBeNull();
          expect(beginCallsA).toBe(3); // 1 (ping) + 1 (get fail) + 1 (get retry success)
        } finally {
          (storeA as unknown as { sql: SQL }).sql = origSqlA;
          await storeA.close();
        }

        // 1B. Race B: cold get() starts FIRST and enters retry backoff, then ping() arrives — ping
        //     must fail fast on its own single attempt without blocking behind get()'s retry sleep!
        const storeB = new PostgresWorkflowStore({ url: postgresUrl!, namespace: nsB });
        const origSqlB = (storeB as unknown as { sql: SQL }).sql;
        let beginCallsB = 0;
        const firstGetFailed = deferred<void>();
        const { sql: faultSqlB } = wrapRealPgWithFaultProxy(origSqlB, {
          onBegin: () => {
            beginCallsB++;
            if (beginCallsB === 1) {
              firstGetFailed.resolve();
            }
            if (beginCallsB <= 2) {
              return {
                throwError: createPgError('the database system is starting up', '57P03', '57P03'),
              };
            }
            return 'forward';
          },
        });
        (storeB as unknown as { sql: SQL }).sql = faultSqlB;
        try {
          const getFirst = storeB.get('missing-exec-b');
          await firstGetFailed.promise;
          const pingBStart = Date.now();
          await expect(storeB.ping()).rejects.toMatchObject({ errno: '57P03' });
          expect(Date.now() - pingBStart).toBeLessThan(150);
          expect(await getFirst).toBeNull();
          expect(beginCallsB).toBe(3); // 1 (get fail) + 1 (ping fail) + 1 (get retry success)
        } finally {
          (storeB as unknown as { sql: SQL }).sql = origSqlB;
          await storeB.close();
        }

        // 2. cleanupPostgresExecutions retries Batch 2 failover per-batch on real PG without
        //    resetting Batch 1's 1,000 deleted count.
        const rawSql = new SQL(postgresUrl!, { max: 2 });
        try {
          await rawSql`
            INSERT INTO bunqueue_workflow_executions (
              namespace, id, workflow_name, state, current_node_index,
              needs_rollback, created_at, updated_at
            )
            SELECT
              ${nsCleanup},
              'exec-c-' || LPAD(i::text, 4, '0'),
              'wf',
              'completed',
              0,
              FALSE,
              1000 + i,
              1000 + i
            FROM generate_series(0, 1000) AS g(i)
          `;

          let batch2Injected = false;
          let txStep = 0;
          const { sql: cleanupFaultSql } = wrapRealPgWithFaultProxy(rawSql, {
            onBegin: () => {
              txStep++;
              if (txStep === 2 && !batch2Injected) {
                batch2Injected = true;
                return {
                  throwError: createPgError('read-only during promotion', '25006', '25006'),
                };
              }
              return 'forward';
            },
          });

          const deleted = await cleanupPostgresExecutions(cleanupFaultSql, nsCleanup, 1000, [
            'completed',
          ]);
          expect(batch2Injected).toBe(true);
          expect(txStep).toBe(3); // Batch 1 + failed Batch 2 + retried Batch 2
          expect(deleted).toBe(1001); // Batch 1's 1000 count preserved across Batch 2 failover!

          const [remainingCleanup] = await rawSql<Array<{ cnt: string }>>`
            SELECT COUNT(*)::text AS cnt
            FROM bunqueue_workflow_executions
            WHERE namespace = ${nsCleanup}
          `;
          expect(Number(remainingCleanup?.cnt ?? -1)).toBe(0);

          // 3. archivePostgresExecutions retries Batch 2 per-batch without resetting totalArchived
          //    or exceeding the 1,000-row archival cap:
          //    - Rows 0..599: completed (600 archived in Batch 1)
          //    - Rows 600..999: failed with meta=NULL (400 retained by real retention guard in Batch 1)
          //    - Rows 1000..1499: completed (500 eligible in Batch 2, strictly capped at remainingBudget = 400!)
          await rawSql`
            INSERT INTO bunqueue_workflow_executions (
              namespace, id, workflow_name, state, current_node_index,
              needs_rollback, created_at, updated_at
            )
            SELECT
              ${nsArchive},
              'arch-' || LPAD(i::text, 4, '0'),
              'wf',
              CASE WHEN i >= 600 AND i < 1000 THEN 'failed' ELSE 'completed' END,
              0,
              CASE WHEN i >= 600 AND i < 1000 THEN TRUE ELSE FALSE END,
              1000 + i,
              1000 + i
            FROM generate_series(0, 1499) AS g(i)
          `;

          let archBatch2Failed = false;
          let archTxStep = 0;
          const { sql: archiveFaultSql } = wrapRealPgWithFaultProxy(rawSql, {
            onBegin: () => {
              archTxStep++;
              if (archTxStep === 2 && !archBatch2Failed) {
                archBatch2Failed = true;
                return {
                  throwError: createPgError('the database system is starting up', '57P03', '57P03'),
                };
              }
              return 'forward';
            },
          });

          const archived = await archivePostgresExecutions(archiveFaultSql, nsArchive, 1000, [
            'completed',
            'failed',
          ]);
          expect(archBatch2Failed).toBe(true);
          expect(archTxStep).toBe(3); // Batch 1 + failed Batch 2 + retried Batch 2
          expect(archived).toBe(1000); // Strictly capped at 1000 (600 + 400 remainingBudget)
          expect(await archivedPostgresExecutionCount(rawSql, nsArchive)).toBe(1000);

          const remainingRows = await rawSql<Array<{ state: string; cnt: string }>>`
            SELECT state, COUNT(*)::text AS cnt
            FROM bunqueue_workflow_executions
            WHERE namespace = ${nsArchive}
            GROUP BY state
            ORDER BY state
          `;
          expect(remainingRows.map((r) => ({ state: r.state, cnt: Number(r.cnt) }))).toEqual([
            { state: 'completed', cnt: 100 },
            { state: 'failed', cnt: 400 },
          ]);
        } finally {
          await rawSql.close({ timeout: 5 });
        }
      } finally {
        await cleanupWorkflowNamespaces(postgresUrl!, [nsA, nsB, nsCleanup, nsArchive]);
      }
    }
  );
});
