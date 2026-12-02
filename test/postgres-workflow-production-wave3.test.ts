import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { Engine, Workflow } from '../src/client/workflow';
import { TcpBackend } from '../src/mcp/adapter';
import { HttpHandlerRegistry } from '../src/mcp/httpHandler';
import { createMcpServer } from '../src/mcp/serverFactory';
import { workflowToolsFromEnv } from '../src/mcp/workflow/config';
import { pack } from '../src/client/workflow/storeCodec';
import { packExecutionMeta } from '../src/client/workflow/storeExecutionCodec';
import type { Execution } from '../src/client/workflow/types';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function ns(label: string): string {
  const value = `test-wf-w3-${label}-${Date.now()}-${crypto.randomUUID()}`;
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

describe('Workflow Engine Wave 3 (PostgreSQL): auto-recovery sweeper, multi-version, health/stats, MCP PG', () => {
  test.skipIf(!postgresUrl)(
    'background recovery sweeper heals expired-lease running runs and interrupted compensations without manual recover()',
    async () => {
      const namespace = ns('auto-recover');
      const broker = await startTcpBroker();
      const connection = { host: '127.0.0.1', port: broker.port };
      const queueName = `wf_w3_rec_${Date.now()}`;
      const sql = new SQL(postgresUrl!, { max: 2 });
      const compensated: string[] = [];

      const runFlow = new Workflow('auto-rec-run').step('finish', async () => 'healed');
      const compFlow = new Workflow('auto-rec-comp')
        .step('charge', async () => ({ tx: 'tx-1' }), {
          compensate: async () => {
            compensated.push('charge');
          },
        })
        .step('fail', async () => {
          throw new Error('boom');
        });

      const pod = new Engine({
        connection,
        queueName,
        autoStart: false,
        postgres: {
          url: postgresUrl!,
          namespace,
          leaseDurationMs: 500,
          waitSweepIntervalMs: 100,
          recoverySweepIntervalMs: 100,
          orphanGraceMs: 250,
        },
      });
      pod.register(runFlow).register(compFlow);

      try {
        await pod.ready();
        const now = Date.now();

        // 1. Seed an orphaned `running` execution with an expired lease from a dead pod (no queue job!)
        const orphanedRunId = `wf_orphan_run_${Date.now()}`;
        await sql`
          INSERT INTO bunqueue_workflow_executions (
            namespace, id, workflow_name, state, input, steps, current_node_index,
            signals, meta, needs_rollback, definition_hash,
            lease_kind, lease_owner, lease_token, lease_node_index, lease_until,
            created_at, updated_at
          ) VALUES (
            ${namespace}, ${orphanedRunId}, 'auto-rec-run', 'running', ${pack({})}, ${pack({})}, 0,
            ${pack({})}, ${packExecutionMeta({
              id: orphanedRunId,
              workflowName: 'auto-rec-run',
              state: 'running',
              definitionHash: runFlow.seal(),
              input: {},
              steps: {},
              currentNodeIndex: 0,
              signals: {},
              createdAt: now - 5_000,
              updatedAt: now - 5_000,
            })}, FALSE, ${runFlow.seal()},
            'node', 'dead-pod', 'dead-token', 0, ${now - 1_000},
            ${now - 5_000}, ${now - 5_000}
          )
        `;

        // 2. Seed a `failed` execution whose pod died BEFORE running compensation (`needs_rollback = TRUE`)
        const orphanedCompId = `wf_orphan_comp_${Date.now()}`;
        const compExec: Execution = {
          id: orphanedCompId,
          workflowName: 'auto-rec-comp',
          state: 'failed',
          failureReason: 'boom',
          definitionHash: compFlow.seal(),
          input: {},
          steps: {
            charge: { status: 'completed', compensatable: true, result: { tx: 'tx-1' } },
          },
          currentNodeIndex: 1,
          signals: {},
          createdAt: now - 5_000,
          updatedAt: now - 5_000,
        };
        await sql`
          INSERT INTO bunqueue_workflow_executions (
            namespace, id, workflow_name, state, input, steps, current_node_index,
            signals, meta, needs_rollback, definition_hash, created_at, updated_at
          ) VALUES (
            ${namespace}, ${orphanedCompId}, 'auto-rec-comp', 'failed', ${pack({})},
            ${pack(compExec.steps)}, 1, ${pack({})}, ${packExecutionMeta(compExec)},
            TRUE, ${compFlow.seal()}, ${now - 5_000}, ${now - 5_000}
          )
        `;

        // NO manual recover() call — background recovery sweeper must heal both automatically!
        const healedRun = await pod.waitForCompletion(orphanedRunId, {
          timeoutMs: 10_000,
          pollIntervalMs: 40,
        });
        expect(healedRun.state).toBe('completed');
        expect(healedRun.steps.finish?.result).toBe('healed');

        const healedComp = await pod.waitForCompletion(orphanedCompId, {
          timeoutMs: 10_000,
          pollIntervalMs: 40,
        });
        expect(healedComp.state).toBe('failed');
        expect(healedComp.rollbackStatus).toBe('completed');
        expect(compensated).toEqual(['charge']);

        const health = await pod.getHealth();
        expect(health.healthy).toBe(true);
        expect(health.backend).toBe('postgres');
        expect(health.recoverySweeper.enabled).toBe(true);
        expect(health.recoverySweeper.processedCount).toBeGreaterThanOrEqual(2);
        expect(health.waitSweeper.enabled).toBe(true);

        const stats = await pod.getStatsAsync();
        expect(stats.completed).toBe(1);
        expect(stats.failed).toBe(1);
        expect(stats.needsRollback).toBe(0);
      } finally {
        await Promise.allSettled([pod.close(true), sql.close({ timeout: 5 })]);
        await broker.close();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'MCP workflow tools support PostgreSQL (list, get, signal) and reject SQLite+Postgres together',
    async () => {
      const namespace = ns('mcp-pg');
      const broker = await startTcpBroker();
      const connection = { host: '127.0.0.1', port: broker.port };
      const queueName = `wf_w3_mcp_${Date.now()}`;

      const flow = new Workflow('mcp-approval')
        .step('init', async () => 'ready')
        .waitFor('approved')
        .step('apply', async (ctx) => ({ approvedBy: ctx.signals.approved }));

      const pod = new Engine({
        connection,
        queueName,
        autoStart: false,
        postgres: { url: postgresUrl!, namespace, waitSweepIntervalMs: 100 },
      });
      pod.register(flow);

      const backend = new TcpBackend({ host: '127.0.0.1', port: broker.port });
      const handlers = new HttpHandlerRegistry();
      let client: Client | null = null;
      let closeServer: (() => Promise<void>) | null = null;

      try {
        await pod.ready();

        // Mutual exclusivity check
        expect(() =>
          workflowToolsFromEnv(
            {
              BUNQUEUE_MCP_WORKFLOW_DB: '/tmp/foo.db',
              BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL: postgresUrl!,
            },
            backend
          )
        ).toThrow(/mutually exclusive|both/i);

        const run = await pod.start('mcp-approval', { req: 7 });
        for (let i = 0; i < 100; i++) {
          if ((await pod.getExecutionAsync(run.id))?.state === 'waiting') break;
          await Bun.sleep(20);
        }

        const server = createMcpServer(backend, handlers, {
          env: {
            BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL: postgresUrl!,
            BUNQUEUE_MCP_WORKFLOW_POSTGRES_NAMESPACE: namespace,
            BUNQUEUE_MCP_WORKFLOW_QUEUE: queueName,
          },
        });
        const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
        await server.connect(serverTransport);
        client = new Client({ name: 'test-mcp-pg', version: '1.0.0' });
        await client.connect(clientTransport);
        closeServer = async () => {
          await client?.close();
          await server.close();
        };

        const { tools } = await client.listTools();
        // Exact 79 primary + 3 optional workflow tools = 82
        expect(tools).toHaveLength(82);

        const listed = await client.callTool({
          name: 'bunqueue_list_workflow_executions',
          arguments: { workflowName: 'mcp-approval', state: 'waiting' },
        });
        const listData = JSON.parse((listed.content as Array<{ text: string }>)[0]!.text);
        expect(listData.count).toBe(1);
        expect(listData.executions[0].id).toBe(run.id);

        const got = await client.callTool({
          name: 'bunqueue_get_workflow_execution',
          arguments: { executionId: run.id },
        });
        const detail = JSON.parse((got.content as Array<{ text: string }>)[0]!.text);
        expect(detail.id).toBe(run.id);
        expect(detail.state).toBe('waiting');

        const signalled = await client.callTool({
          name: 'bunqueue_signal_workflow',
          arguments: { executionId: run.id, event: 'approved', payload: 'alice' },
        });
        const sigData = JSON.parse((signalled.content as Array<{ text: string }>)[0]!.text);
        expect(sigData.recorded).toBe(true);
        expect(sigData.resumed).toBe(true);

        const done = await pod.waitForCompletion(run.id, { timeoutMs: 10_000, pollIntervalMs: 30 });
        expect(done.state).toBe('completed');
        expect(done.steps.apply?.result).toEqual({ approvedBy: 'alice' });
      } finally {
        await Promise.allSettled([
          closeServer?.(),
          pod.close(true),
          Promise.resolve(handlers.shutdown()),
          Promise.resolve(backend.shutdown()),
        ]);
        await broker.close();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'multi-pod rolling deploy finishes v1 runs with legacy registration while new runs use v2',
    async () => {
      const namespace = ns('rolling-pg');
      const broker = await startTcpBroker();
      const connection = { host: '127.0.0.1', port: broker.port };
      const queueName = `wf_w3_roll_${Date.now()}`;

      const v1 = new Workflow('deploy-order', { revision: 1 })
        .step('init', async () => 'v1-init')
        .waitFor('approve')
        .step('finish', async (ctx) => ({ ver: 'v1', by: ctx.signals.approve }));

      const v2 = new Workflow('deploy-order', { revision: 2 })
        .step('init', async () => 'v2-init')
        .step('audit', async () => 'audited')
        .waitFor('approve')
        .step('finish', async (ctx) => ({ ver: 'v2', by: ctx.signals.approve }));

      const pod1 = new Engine({
        connection,
        queueName,
        autoStart: false,
        postgres: { url: postgresUrl!, namespace, waitSweepIntervalMs: 100 },
      });
      pod1.register(v1);

      const pod2 = new Engine({
        connection,
        queueName,
        autoStart: false,
        postgres: { url: postgresUrl!, namespace, waitSweepIntervalMs: 100 },
      });
      pod2.register(v1, { legacy: true }).register(v2);

      try {
        await pod1.ready();
        const runV1 = await pod1.start('deploy-order', {});
        for (let i = 0; i < 100; i++) {
          if ((await pod1.getExecutionAsync(runV1.id))?.state === 'waiting') break;
          await Bun.sleep(20);
        }
        await pod1.close(true);

        // Pod 2 comes up with v2 primary + v1 legacy and drains v1 while starting v2
        await pod2.ready();
        const runV2 = await pod2.start('deploy-order', {});
        for (let i = 0; i < 100; i++) {
          if ((await pod2.getExecutionAsync(runV2.id))?.state === 'waiting') break;
          await Bun.sleep(20);
        }

        await pod2.signal(runV1.id, 'approve', 'ops-1');
        await pod2.signal(runV2.id, 'approve', 'ops-2');

        const [done1, done2] = await Promise.all([
          pod2.waitForCompletion(runV1.id, { timeoutMs: 10_000, pollIntervalMs: 30 }),
          pod2.waitForCompletion(runV2.id, { timeoutMs: 10_000, pollIntervalMs: 30 }),
        ]);

        expect(done1.state).toBe('completed');
        expect(done1.steps.finish?.result).toEqual({ ver: 'v1', by: 'ops-1' });
        expect(done1.steps.audit).toBeUndefined();

        expect(done2.state).toBe('completed');
        expect(done2.steps.audit?.result).toBe('audited');
        expect(done2.steps.finish?.result).toEqual({ ver: 'v2', by: 'ops-2' });
      } finally {
        await Promise.allSettled([pod1.close(true), pod2.close(true)]);
        await broker.close();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'MCP PostgresWorkflowDb fails closed on a schema without bunqueue_workflow_executions and never creates tables',
    async () => {
      const schemaName = `mcp_empty_${Date.now()}_${Math.floor(Math.random() * 10000)}`;
      const admin = new SQL(postgresUrl!, { max: 1 });
      try {
        await admin.unsafe(`CREATE SCHEMA ${schemaName}`);
        const u = new URL(postgresUrl!);
        u.searchParams.set('options', `-c search_path=${schemaName}`);
        const { PostgresWorkflowDb } = await import('../src/mcp/workflow/postgresWorkflowDb');
        const db = new PostgresWorkflowDb(u.toString(), 'default');
        await expect(db.list()).rejects.toThrow(/missing bunqueue_workflow_executions/i);

        const [check] = await admin<Array<{ exists: boolean }>>`
          SELECT to_regclass(${`${schemaName}.bunqueue_workflow_executions`}) IS NOT NULL AS exists
        `;
        expect(check?.exists).toBe(false);
      } finally {
        await admin.unsafe(`DROP SCHEMA IF EXISTS ${schemaName} CASCADE`).catch(() => undefined);
        await admin.close({ timeout: 5 });
      }
    },
    30_000
  );
});
