/**
 * Regression test for Proxmox Phase 2 P6 finding:
 * `Engine.waitForCompletion()` must NOT immediately abort with a transient PostgreSQL
 * disconnect (`ERR_POSTGRES_CONNECTION_CLOSED`, `57P01`, `57P03`, `ECONNREFUSED`, etc.)
 * while polling a real `PostgresWorkflowStore` during a DB VM power-cut / failover.
 * Non-transient errors and timeout expiry must still reject promptly.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { shutdownManager } from '../src/client';
import { Engine } from '../src/client/workflow';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import type { Execution } from '../src/client/workflow/types';
import { deferred } from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL ?? Bun.env.POSTGRES_URL;

function makeExecution(
  id: string,
  state: Execution['state'],
  overrides: Partial<Execution> = {}
): Execution {
  const now = Date.now();
  return {
    id,
    workflowName: 'resilient-wf',
    state,
    input: { n: 1 },
    steps: state === 'completed' ? { s1: { status: 'completed', result: 42 } } : {},
    currentNodeIndex: state === 'completed' ? 1 : 0,
    signals: {},
    createdAt: now,
    updatedAt: now,
    ...overrides,
  };
}

function isExecutionSelectQuery(sqlText: string): boolean {
  return (
    sqlText.includes('FROM bunqueue_workflow_executions') &&
    sqlText.includes('WHERE namespace =') &&
    sqlText.includes('AND id =')
  );
}

async function cleanupWorkflowNamespace(url: string, namespace: string): Promise<void> {
  const sql = new SQL(url, { max: 2 });
  try {
    await sql`DELETE FROM bunqueue_workflow_executions WHERE namespace = ${namespace}`;
    await sql`DELETE FROM bunqueue_workflow_executions_archive WHERE namespace = ${namespace}`;
  } finally {
    await sql.close({ timeout: 5 });
  }
}

function createPgEngine(namespace: string): {
  engine: Engine;
  pgStore: PostgresWorkflowStore;
} {
  const engine = new Engine({
    embedded: true,
    autoStart: false,
    queueName: `wf-wait-transient-${crypto.randomUUID()}`,
    postgres: {
      url: postgresUrl!,
      namespace,
      waitSweepIntervalMs: 0,
      recoverySweepIntervalMs: 0,
    },
  });
  const pgStore = (engine as unknown as { pgStore: PostgresWorkflowStore }).pgStore;
  return { engine, pgStore };
}

afterEach(() => {
  shutdownManager();
});

describe('waitForWorkflowCompletion transient PostgreSQL disconnect resilience (Proxmox P6)', () => {
  test.skipIf(!postgresUrl)(
    'rides out transient ERR_POSTGRES_CONNECTION_CLOSED and 57P01 on initial read and mid-wait polls until completion',
    async () => {
      const namespace = `repro-wf-wait-ride-${Date.now()}-${crypto.randomUUID()}`;
      const execId = 'wf_wait_transient_1';
      const { engine, pgStore } = createPgEngine(namespace);
      const origSql = (pgStore as unknown as { sql: SQL }).sql;

      try {
        await engine.ready();
        const runningExec = makeExecution(execId, 'running');
        await pgStore.save(runningExec);

        let getCalls = 0;
        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: async (sqlText) => {
            if (!isExecutionSelectQuery(sqlText)) return 'forward';
            getCalls++;
            if (getCalls === 1) {
              return {
                throwError: createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED'),
              };
            }
            if (getCalls === 2) {
              return 'forward'; // Real PG returns 'running'
            }
            if (getCalls === 3) {
              return {
                throwError: createPgError(
                  'terminating connection due to administrator command',
                  '57P01',
                  '57P01'
                ),
              };
            }
            if (getCalls === 4) {
              // Complete the real row in PostgreSQL before poll 5 reads it
              const completed = makeExecution(execId, 'completed', {
                createdAt: runningExec.createdAt,
              });
              const updater = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
              try {
                await updater.update(completed);
              } finally {
                await updater.close();
              }
              return {
                throwError: createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED'),
              };
            }
            return 'forward'; // Poll 5 reads real 'completed' row from PG
          },
        });
        (pgStore as unknown as { sql: SQL }).sql = faultSql;

        const settled = await engine.waitForCompletion(execId, {
          timeoutMs: 5_000,
          pollIntervalMs: 25,
        });

        expect(getCalls).toBe(5);
        expect(settled.state).toBe('completed');
        expect(settled.steps.s1?.result).toBe(42);
      } finally {
        (pgStore as unknown as { sql: SQL }).sql = origSql;
        await engine.close(true);
        await cleanupWorkflowNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'rides out transient ensureReady ECONNREFUSED failures during initial DB reboot',
    async () => {
      const namespace = `repro-wf-wait-ready-${Date.now()}-${crypto.randomUUID()}`;
      const execId = 'wf_wait_transient_ready';

      // Seed the real completed execution in PostgreSQL before the cold engine connects
      const seeder = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      try {
        await seeder.save(makeExecution(execId, 'completed'));
      } finally {
        await seeder.close();
      }

      const { engine, pgStore } = createPgEngine(namespace);
      const origSql = (pgStore as unknown as { sql: SQL }).sql;

      try {
        let readyBegins = 0;
        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onBegin: () => {
            readyBegins++;
            if (readyBegins <= 2) {
              return { throwError: createPgError('connect ECONNREFUSED', 'ECONNREFUSED') };
            }
            return 'forward';
          },
        });
        (pgStore as unknown as { sql: SQL }).sql = faultSql;

        const settled = await engine.waitForCompletion(execId, {
          timeoutMs: 5_000,
          pollIntervalMs: 25,
        });

        expect(readyBegins).toBe(3);
        expect(settled.state).toBe('completed');
        expect(settled.steps.s1?.result).toBe(42);
      } finally {
        (pgStore as unknown as { sql: SQL }).sql = origSql;
        await engine.close(true);
        await cleanupWorkflowNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'control: non-transient store error still rejects immediately',
    async () => {
      const namespace = `repro-wf-wait-nontransient-${Date.now()}-${crypto.randomUUID()}`;
      const execId = 'wf_wait_nontransient_1';
      const { engine, pgStore } = createPgEngine(namespace);
      const origSql = (pgStore as unknown as { sql: SQL }).sql;

      try {
        await engine.ready();
        await pgStore.save(makeExecution(execId, 'running'));

        let calls = 0;
        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (!isExecutionSelectQuery(sqlText)) return 'forward';
            calls++;
            return { throwError: new Error('corrupt workflow row payload') };
          },
        });
        (pgStore as unknown as { sql: SQL }).sql = faultSql;

        await expect(
          engine.waitForCompletion(execId, { timeoutMs: 5_000, pollIntervalMs: 25 })
        ).rejects.toThrow('corrupt workflow row payload');
        expect(calls).toBe(1);
      } finally {
        (pgStore as unknown as { sql: SQL }).sql = origSql;
        await engine.close(true);
        await cleanupWorkflowNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'rejects with timeout when transient PostgreSQL disconnects persist past timeoutMs',
    async () => {
      const namespace = `repro-wf-wait-timeout-${Date.now()}-${crypto.randomUUID()}`;
      const execId = 'wf_wait_timeout_1';
      const { engine, pgStore } = createPgEngine(namespace);
      const origSql = (pgStore as unknown as { sql: SQL }).sql;

      try {
        await engine.ready();
        await pgStore.save(makeExecution(execId, 'running'));

        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (!isExecutionSelectQuery(sqlText)) return 'forward';
            return {
              throwError: createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED'),
            };
          },
        });
        (pgStore as unknown as { sql: SQL }).sql = faultSql;

        await expect(
          engine.waitForCompletion(execId, { timeoutMs: 180, pollIntervalMs: 25 })
        ).rejects.toThrow(/Timed out waiting for execution/);
      } finally {
        (pgStore as unknown as { sql: SQL }).sql = origSql;
        await engine.close(true);
        await cleanupWorkflowNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'enforces timeoutMs immediately even while an in-flight store.get() is hung',
    async () => {
      const namespace = `repro-wf-wait-hung-${Date.now()}-${crypto.randomUUID()}`;
      const execId = 'wf_wait_hung_1';
      const { engine, pgStore } = createPgEngine(namespace);
      const origSql = (pgStore as unknown as { sql: SQL }).sql;
      const gate = deferred<void>();

      try {
        await engine.ready();
        await pgStore.save(makeExecution(execId, 'running'));

        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (!isExecutionSelectQuery(sqlText)) return 'forward';
            return { beforeWait: gate.promise };
          },
        });
        (pgStore as unknown as { sql: SQL }).sql = faultSql;

        const t0 = Date.now();
        await expect(
          engine.waitForCompletion(execId, { timeoutMs: 120, pollIntervalMs: 25 })
        ).rejects.toThrow(/Timed out waiting for execution/);
        expect(Date.now() - t0).toBeLessThan(600);
      } finally {
        gate.resolve();
        (pgStore as unknown as { sql: SQL }).sql = origSql;
        await engine.close(true);
        await cleanupWorkflowNamespace(postgresUrl!, namespace);
      }
    }
  );
});
