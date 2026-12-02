import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { Engine, Workflow } from '../src/client/workflow';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import {
  ensureWorkflowPostgresSchema,
  WORKFLOW_POSTGRES_SCHEMA_VERSION,
} from '../src/client/workflow/postgresSchema';
import { pack } from '../src/client/workflow/storeCodec';
import { packExecutionMeta } from '../src/client/workflow/storeExecutionCodec';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function ns(label: string): string {
  const value = `test-wf-w1-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function startTcpBroker() {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { port: 0 });
  return {
    port: server.server.port,
    close: async () => {
      await server.stop();
      qm.shutdown();
    },
  };
}

afterAll(async () => {
  if (!postgresUrl || namespaces.length === 0) return;
  const sql = new SQL(postgresUrl, { max: 2 });
  try {
    for (const namespace of namespaces) {
      await sql`DELETE FROM bunqueue_workflow_executions WHERE namespace = ${namespace}`;
      await sql`DELETE FROM bunqueue_workflow_executions_archive WHERE namespace = ${namespace}`;
    }
  } finally {
    await sql.close({ timeout: 5 });
  }
});

describe('Workflow Engine Wave 1 (PostgreSQL): schema v2, O(active) index, multi-pod idempotency & deadlines', () => {
  test.skipIf(!postgresUrl)(
    'schema v2 partial indexes keep listRecoverable and listActive O(active) with 5,000 settled failures',
    async () => {
      const namespace = ns('o-active');
      const store = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      const sql = new SQL(postgresUrl!, { max: 2 });

      try {
        await store.ensureReady();
        expect(WORKFLOW_POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(2);

        const now = Date.now();
        const settledMeta = packExecutionMeta({
          id: 't',
          workflowName: 'scale-wf',
          state: 'failed',
          rollbackStatus: 'completed',
          input: {},
          steps: {},
          currentNodeIndex: 0,
          signals: {},
          createdAt: now,
          updatedAt: now,
        });
        const emptyBlob = pack({});

        // Bulk-insert 5,000 settled failed rows directly, plus 1 unsettled failure and 1 running row.
        await sql.begin(async (tx) => {
          for (let batch = 0; batch < 10; batch++) {
            const ids = Array.from({ length: 500 }, (_, i) => `wf_hist_${batch}_${i}`);
            await tx`
              INSERT INTO bunqueue_workflow_executions (
                namespace, id, workflow_name, state, input, steps, current_node_index,
                signals, meta, needs_rollback, created_at, updated_at
              )
              SELECT
                ${namespace}, u.id, 'scale-wf', 'failed', ${emptyBlob}, ${emptyBlob}, 0,
                ${emptyBlob}, ${settledMeta}, FALSE, ${now - 10_000}, ${now - 10_000}
              FROM UNNEST(${tx.array(ids, 'TEXT')}) AS u(id)
            `;
          }
        });

        await store.save({
          id: 'wf_live_running',
          workflowName: 'scale-wf',
          state: 'running',
          definitionHash: 'h1',
          input: {},
          steps: {},
          currentNodeIndex: 0,
          signals: {},
          createdAt: now,
          updatedAt: now,
        });
        await store.save({
          id: 'wf_owed_rollback',
          workflowName: 'scale-wf',
          state: 'failed',
          definitionHash: 'h1',
          input: {},
          steps: {},
          currentNodeIndex: 0,
          signals: {},
          createdAt: now,
          updatedAt: now,
        });

        await sql`ANALYZE bunqueue_workflow_executions`;

        const recoverable = await store.listRecoverable();
        expect(recoverable.map((e) => e.id).sort()).toEqual([
          'wf_live_running',
          'wf_owed_rollback',
        ]);
        const active = await store.listActive('scale-wf');
        expect(active.map((e) => e.id).sort()).toEqual(['wf_live_running', 'wf_owed_rollback']);

        // Verify EXPLAIN uses partial index and scans only the 2 active/recoverable rows, not 2,000+!
        const planRows = (await sql.unsafe(
          `EXPLAIN (ANALYZE, FORMAT JSON)
           SELECT * FROM bunqueue_workflow_executions
           WHERE namespace = $1
             AND (state IN ('running', 'waiting', 'compensating')
                  OR (state IN ('failed', 'cancelled') AND needs_rollback = TRUE))
             AND (lease_until IS NULL OR lease_until <= $2)
           ORDER BY updated_at ASC, id ASC`,
          [namespace, now + 1000]
        )) as Record<string, unknown>[];
        const raw = planRows[0]?.['QUERY PLAN'];
        const parsed = (typeof raw === 'string' ? JSON.parse(raw) : raw) as Array<{
          Plan: Record<string, unknown>;
        }>;
        const planText = JSON.stringify(parsed[0]?.Plan ?? {});
        expect(planText).toMatch(/idx_wf_pg_(recoverable|active_by_name)/);
        expect(planText).not.toContain('Seq Scan');
        expect(parsed[0]?.Plan['Actual Rows']).toBeLessThanOrEqual(10);
      } finally {
        await Promise.allSettled([store.close(), sql.close({ timeout: 5 })]);
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'multi-pod idempotent start(), cross-pod waitForCompletion(), and execution timeoutMs across 2 pods',
    async () => {
      const namespace = ns('multipod');
      const broker = await startTcpBroker();
      const connection = { host: '127.0.0.1', port: broker.port };
      const queueName = `wf_w1_${Date.now()}`;
      let stepRuns = 0;
      const compensated: string[] = [];

      const makeIdemFlow = () =>
        new Workflow<{ x: number }>('pg-idem').step('compute', async (ctx) => {
          stepRuns++;
          return { y: ctx.input.x + 1 };
        });
      const makeDeadlineFlow = () =>
        new Workflow('pg-deadline')
          .step('alloc', async () => ({ id: 'a1' }), {
            compensate: async () => {
              compensated.push('alloc');
            },
          })
          .waitFor('never');

      const podA = new Engine({
        connection,
        queueName,
        postgres: { url: postgresUrl!, namespace, waitSweepIntervalMs: 100 },
      });
      const podB = new Engine({
        connection,
        queueName,
        postgres: { url: postgresUrl!, namespace, waitSweepIntervalMs: 100 },
      });
      podA.register(makeIdemFlow()).register(makeDeadlineFlow());
      podB.register(makeIdemFlow()).register(makeDeadlineFlow());

      try {
        await Promise.all([podA.ready(), podB.ready()]);

        // Concurrent idempotent start across 2 pods
        const [hA, hB] = await Promise.all([
          podA.start('pg-idem', { x: 41 }, { idempotencyKey: 'k-multi-1' }),
          podB.start('pg-idem', { x: 41 }, { idempotencyKey: 'k-multi-1' }),
        ]);
        expect(hA.id).toBe(hB.id);
        expect([Boolean(hA.deduplicated), Boolean(hB.deduplicated)].sort()).toEqual([false, true]);

        // Cross-pod waitForCompletion
        const doneA = await podA.waitForCompletion(hA.id, {
          timeoutMs: 10_000,
          pollIntervalMs: 50,
        });
        expect(doneA.state).toBe('completed');
        expect(doneA.steps.compute?.result).toEqual({ y: 42 });
        expect(stepRuns).toBe(1);

        // Execution-level timeoutMs sweeps an unbounded waitFor across pods
        const runTimeout = await podA.start('pg-deadline', {}, { timeoutMs: 300 });
        const failed = await podB.waitForCompletion(runTimeout.id, {
          timeoutMs: 10_000,
          pollIntervalMs: 50,
        });
        expect(failed.state).toBe('failed');
        expect(failed.failureReason).toMatch(/timed out|deadline/i);
        expect(failed.rollbackStatus).toBe('completed');
        expect(compensated).toEqual(['alloc']);
      } finally {
        await Promise.allSettled([podA.close(true), podB.close(true), broker.close()]);
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'v1->v2 schema backfill sets needs_rollback=TRUE on legacy failed rows with meta IS NULL',
    async () => {
      const schemaName = `wf_v1_backfill_${Date.now()}_${crypto.randomUUID().slice(0, 8)}`.replace(
        /-/g,
        '_'
      );
      const sql = new SQL(postgresUrl!, { max: 1 });
      try {
        await sql.unsafe(`CREATE SCHEMA ${schemaName}`);
        await sql.unsafe(`SET search_path TO ${schemaName}`);
        // Create exact v1 schema (no needs_rollback/definition_hash/idempotency_key columns yet)
        await sql.unsafe(`
          CREATE TABLE bunqueue_workflow_schema_migrations (
            version INTEGER PRIMARY KEY,
            applied_at BIGINT NOT NULL
          );
          CREATE TABLE bunqueue_workflow_executions (
            namespace TEXT NOT NULL,
            id TEXT NOT NULL,
            workflow_name TEXT NOT NULL,
            state TEXT NOT NULL,
            input BYTEA,
            steps BYTEA NOT NULL,
            current_node_index INTEGER NOT NULL DEFAULT 0,
            resolved_steps BYTEA,
            signals BYTEA NOT NULL,
            meta BYTEA,
            parent_execution_id TEXT,
            wait_deadline_at BIGINT,
            lease_kind TEXT,
            lease_owner TEXT,
            lease_token TEXT,
            lease_node_index INTEGER,
            lease_until BIGINT,
            created_at BIGINT NOT NULL,
            updated_at BIGINT NOT NULL,
            PRIMARY KEY (namespace, id)
          );
          CREATE TABLE bunqueue_workflow_executions_archive (
            namespace TEXT NOT NULL,
            id TEXT NOT NULL,
            workflow_name TEXT NOT NULL,
            state TEXT NOT NULL,
            input BYTEA,
            steps BYTEA NOT NULL,
            current_node_index INTEGER NOT NULL DEFAULT 0,
            resolved_steps BYTEA,
            signals BYTEA NOT NULL,
            meta BYTEA,
            parent_execution_id TEXT,
            created_at BIGINT NOT NULL,
            updated_at BIGINT NOT NULL,
            archived_at BIGINT NOT NULL,
            PRIMARY KEY (namespace, id)
          );
          INSERT INTO bunqueue_workflow_schema_migrations (version, applied_at) VALUES (1, 1);
        `);

        const now = Date.now();
        // Insert legacy v1 failed row with meta = NULL (no rollbackStatus yet -> needs_rollback MUST be TRUE)
        await sql`
          INSERT INTO bunqueue_workflow_executions (
            namespace, id, workflow_name, state, input, steps, current_node_index,
            resolved_steps, signals, meta, created_at, updated_at
          ) VALUES (
            'legacy-ns', 'wf_legacy_null_meta', 'legacy-wf', 'failed',
            ${pack({})}, ${pack({})}, 1, NULL, ${pack({})}, NULL, ${now}, ${now}
          )
        `;

        await ensureWorkflowPostgresSchema(sql);

        const [row] = await sql<Array<{ needs_rollback: boolean }>>`
          SELECT needs_rollback
          FROM bunqueue_workflow_executions
          WHERE namespace = 'legacy-ns' AND id = 'wf_legacy_null_meta'
        `;
        expect(row?.needs_rollback).toBe(true);
      } finally {
        await sql.unsafe(`DROP SCHEMA IF EXISTS ${schemaName} CASCADE`).catch(() => undefined);
        await sql.close({ timeout: 5 });
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'PostgresWorkflowStore.recordSignal atomically refuses to resume a parked .sleep() execution without shouldResume',
    async () => {
      const namespace = ns('sleep-signal');
      const store = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      try {
        await store.ensureReady();
        const now = Date.now();
        await store.save({
          id: 'wf_pg_sleep_atomic',
          workflowName: 'sleep-wf',
          state: 'waiting',
          input: {},
          steps: {
            nap: { status: 'running', startedAt: now, wakeAt: now + 60_000 },
          },
          currentNodeIndex: 0,
          signals: {},
          createdAt: now,
          updatedAt: now,
        });

        const outcome = await store.recordSignal('wf_pg_sleep_atomic', 'approve', { ok: true });
        expect(outcome.found).toBe(true);
        expect(outcome.resumed).toBe(false);
        const reloaded = await store.get('wf_pg_sleep_atomic');
        expect(reloaded?.state).toBe('waiting');
        expect(reloaded?.signals).toEqual({ approve: { ok: true } });
      } finally {
        await store.close();
      }
    },
    15_000
  );
});
