/**
 * The PostgreSQL legacy flow-parent repair pass backs off after passes with errors
 * (60 s, doubling, capped at one hour) and keeps a database error that interrupts a
 * slice recorded until a pass completes cleanly.
 */
import { describe, expect, test } from 'bun:test';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import {
  POSTGRES_FLOW_FAILURE_REPAIR_MAX_RETRY_MS,
  POSTGRES_FLOW_FAILURE_REPAIR_RETRY_MS,
  postgresFlowFailureRepairDelay,
  postgresFlowFailureRepairRetryMs,
  repairPostgresMissingFlowFailures,
} from '../src/infrastructure/persistence/postgres/flowFailureRepair';
import { cleanupPostgresNamespace } from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

describe('PostgreSQL flow failure repair backoff', () => {
  test('the retry wait doubles after each failed pass and is capped at one hour', () => {
    expect(postgresFlowFailureRepairRetryMs(1)).toBe(POSTGRES_FLOW_FAILURE_REPAIR_RETRY_MS);
    expect(postgresFlowFailureRepairRetryMs(2)).toBe(2 * POSTGRES_FLOW_FAILURE_REPAIR_RETRY_MS);
    expect(postgresFlowFailureRepairRetryMs(3)).toBe(4 * POSTGRES_FLOW_FAILURE_REPAIR_RETRY_MS);
    expect(postgresFlowFailureRepairRetryMs(7)).toBe(POSTGRES_FLOW_FAILURE_REPAIR_MAX_RETRY_MS);
    expect(postgresFlowFailureRepairRetryMs(10_000)).toBe(
      POSTGRES_FLOW_FAILURE_REPAIR_MAX_RETRY_MS
    );
    expect(postgresFlowFailureRepairRetryMs(0)).toBe(POSTGRES_FLOW_FAILURE_REPAIR_RETRY_MS);
  });

  test.skipIf(!postgresUrl)(
    'a database error mid-pass stays recorded until a pass completes cleanly',
    async () => {
      const namespace = `flow-repair-backoff-${Date.now()}-${crypto.randomUUID()}`;
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: `backoff-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        pollIntervalMs: 60_000,
      });
      const origSql = store.context.sql;
      const failing = { value: false };

      try {
        await store.initialize();
        // Use a fresh PostgresContext (new WeakMap pass entry) backed by the real SQL pool.
        const { sql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: () =>
            failing.value
              ? {
                  throwError: createPgError(
                    'connection refused',
                    'ERR_POSTGRES_CONNECTION_REFUSED'
                  ),
                }
              : 'forward',
        });
        const repairCtx = { ...store.context, sql };

        failing.value = true;
        await expect(repairPostgresMissingFlowFailures(repairCtx)).rejects.toThrow(
          'connection refused'
        );

        // The database is back: the real edgePage query reaches its last edge, but the pass
        // was not clean, so the retry is scheduled and the outage stays reported.
        failing.value = false;
        await expect(repairPostgresMissingFlowFailures(repairCtx)).rejects.toThrow(
          'connection refused'
        );
        const wait = postgresFlowFailureRepairDelay(repairCtx);
        expect(wait).not.toBeNull();
        expect(wait!).toBeGreaterThan(POSTGRES_FLOW_FAILURE_REPAIR_RETRY_MS - 1_000);
        expect(wait!).toBeLessThanOrEqual(POSTGRES_FLOW_FAILURE_REPAIR_RETRY_MS);
      } finally {
        store.context.sql = origSql;
        await store.close();
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});
