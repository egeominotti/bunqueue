/**
 * Regression test for live PostgreSQL Primary Failover in PostgresWorkflowStore:
 * verifies rollback-certain pre-session failover errors (ERR_POSTGRES_CONNECTION_TIMEOUT,
 * 57P03 cannot_connect_now, 25006 read_only_sql_transaction, 08001, 08004) are retried
 * cleanly without retrying ambiguous post-commit I/O errors or constraint failures.
 */

import { describe, expect, test } from 'bun:test';
import type { SQL } from 'bun';
import {
  isRetryableWorkflowPgFailoverError,
  runWorkflowPgFailoverRetry,
} from '../src/client/workflow/postgresConfig';
import {
  archivePostgresExecutions,
  cleanupPostgresExecutions,
} from '../src/client/workflow/postgresMaintenance';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';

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

  test('PostgresWorkflowStore.ping() does not retry cold failover errors while cleanup/archive retry per-batch without losing counts', async () => {
    // 1. Cold PostgresWorkflowStore.ping() must fail fast on attempt 1 without poisoning OR blocking
    //    behind concurrent retrying cold ensureReady(true) operations
    const store = new PostgresWorkflowStore('postgres://u:p@127.0.0.1:1/db');
    let beginCalls = 0;
    const makeCurrentSchemaTx = () => {
      let step = 0;
      return Object.assign(
        async () => {
          step++;
          if (step === 1) return []; // pg_advisory_xact_lock
          if (step <= 3) return [{ exists: true }]; // migrations table + min_compatible_version col
          return [{ ready: true }]; // hasCurrentWorkflowSchema
        },
        {
          array: (v: unknown) => v,
          unsafe: async () => [{ current: true, latest: 2, newer_all_compatible: null }],
        }
      );
    };
    (store as unknown as { sql: SQL }).sql = Object.assign(async () => [], {
      begin: async (cb: (tx: unknown) => Promise<unknown>) => {
        beginCalls++;
        if (beginCalls <= 2) {
          throw { errno: '57P03', message: 'the database system is starting up' };
        }
        return await cb(makeCurrentSchemaTx());
      },
      close: async () => {},
    }) as unknown as SQL;
    // Race A: cold ping() starts first alongside cold get() — ping fails fast on attempt 1
    // without poisoning get()'s retrying ensureReady(true)
    const pingStart = Date.now();
    const pingPromise = store.ping();
    const getPromise = store.get('missing-exec');
    await expect(pingPromise).rejects.toMatchObject({ errno: '57P03' });
    expect(Date.now() - pingStart).toBeLessThan(150);
    expect(await getPromise).toBeNull();
    expect(beginCalls).toBe(3); // 1 (ping) + 1 (get fail) + 1 (get retry success)
    await store.close();

    // Race B: cold get() starts FIRST and enters retry backoff, then ping() arrives — ping must
    // fail fast on its own single attempt without blocking behind get()'s retry sleep!
    const storeB = new PostgresWorkflowStore('postgres://u:p@127.0.0.1:1/db');
    let beginCallsB = 0;
    (storeB as unknown as { sql: SQL }).sql = Object.assign(async () => [], {
      begin: async (cb: (tx: unknown) => Promise<unknown>) => {
        beginCallsB++;
        if (beginCallsB <= 2) {
          throw { errno: '57P03', message: 'the database system is starting up' };
        }
        return await cb(makeCurrentSchemaTx());
      },
      close: async () => {},
    }) as unknown as SQL;
    const getFirst = storeB.get('missing-exec-b');
    await Promise.resolve(); // let getFirst enter retry backoff after attempt 1 fails
    const pingBStart = Date.now();
    await expect(storeB.ping()).rejects.toMatchObject({ errno: '57P03' });
    expect(Date.now() - pingBStart).toBeLessThan(150);
    expect(await getFirst).toBeNull();
    expect(beginCallsB).toBe(3); // 1 (get fail) + 1 (ping fail) + 1 (get retry success)
    await storeB.close();

    // 2. cleanupPostgresExecutions retries Batch 2 failover per-batch without resetting Batch 1 deleted count
    let batch2Injected = false;
    let txStep = 0;
    const batch1Rows = Array.from({ length: 1000 }, (_, i) => ({
      id: `exec-b1-${String(i).padStart(4, '0')}`,
      workflow_name: 'wf',
      state: 'completed',
      meta: null,
      parent_execution_id: null,
      updated_at: 1000 + i,
    }));
    const batch2Rows = [
      {
        id: 'exec-b2-0000',
        workflow_name: 'wf',
        state: 'completed',
        meta: null,
        parent_execution_id: null,
        updated_at: 2001,
      },
    ];
    const fakeCleanupSql = Object.assign(async () => [{ now_ms: 100_000 }], {
      begin: async (cb: (tx: unknown) => Promise<unknown>) => {
        txStep++;
        if (txStep === 2 && !batch2Injected) {
          batch2Injected = true;
          throw { errno: '25006', message: 'read-only during promotion' };
        }
        const isBatch1 = txStep === 1;
        const rows = isBatch1 ? batch1Rows : batch2Rows;
        let callInTx = 0;
        const tx = Object.assign(
          async () => {
            callInTx++;
            if (callInTx === 1) return rows; // fetchCandidateBatch
            return rows.map((r) => ({ id: r.id })); // DELETE RETURNING id
          },
          { array: (v: unknown) => v }
        );
        return await cb(tx);
      },
    }) as unknown as SQL;

    const deleted = await cleanupPostgresExecutions(fakeCleanupSql, 'ns', 1000, ['completed']);
    expect(batch2Injected).toBe(true);
    expect(txStep).toBe(3); // Batch 1 + failed Batch 2 + retried Batch 2
    expect(deleted).toBe(1001); // Batch 1's 1000 count preserved across Batch 2 failover!

    // 3. archivePostgresExecutions retries Batch 2 per-batch without resetting totalArchived or exceeding cap
    let archBatch2Failed = false;
    let archTxStep = 0;
    const archivedSelectedLengths: number[] = [];
    const archBatch1 = Array.from({ length: 1000 }, (_, i) => ({
      id: `arch-1-${i}`,
      workflow_name: 'wf',
      state: 'completed',
      meta: null,
      parent_execution_id: null,
      updated_at: 1000 + i,
    }));
    const fakeArchiveSql = Object.assign(async () => [{ now_ms: 100_000 }], {
      begin: async (cb: (tx: unknown) => Promise<unknown>) => {
        archTxStep++;
        if (archTxStep === 2 && !archBatch2Failed) {
          archBatch2Failed = true;
          throw { errno: '57P03' };
        }
        const isFirst = archTxStep === 1;
        let callInTx = 0;
        const tx = Object.assign(
          async () => {
            callInTx++;
            if (callInTx === 1) {
              // First batch returns 1000 rows where only 600 are archived (simulated via DELETE returning 600);
              // second batch returns 500 rows -> remainingBudget must cap selected at 400 (total 1000, never > 1000!)
              return isFirst
                ? archBatch1
                : archBatch1.slice(0, 500).map((r, i) => ({ ...r, id: `arch-2-${i}` }));
            }
            if (callInTx === 2) return []; // INSERT INTO archive
            return isFirst
              ? archBatch1.slice(0, 600).map((r) => ({ id: r.id }))
              : archBatch1.slice(0, 400).map((_, i) => ({ id: `arch-2-${i}` }));
          },
          {
            array: (v: unknown) => {
              if (callInTx >= 1 && Array.isArray(v)) archivedSelectedLengths.push(v.length);
              return v;
            },
          }
        );
        return await cb(tx);
      },
    }) as unknown as SQL;

    const archived = await archivePostgresExecutions(fakeArchiveSql, 'ns', 1000, ['completed']);
    expect(archBatch2Failed).toBe(true);
    expect(archived).toBe(1000);
    // Batch 1 passes 1000 ids to INSERT + DELETE; Batch 2 caps selected strictly at remainingBudget = 400!
    expect(archivedSelectedLengths).toEqual([1000, 1000, 400, 400]);
  });
});
