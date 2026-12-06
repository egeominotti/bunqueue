/**
 * Regression test: Workflow Engine internal step jobs (`__wf:steps`) must be
 * enqueued with `durable: true` so they commit synchronously to SQLite WAL
 * before `engine.start()` / `advanceWorkflowExecution()` returns.
 *
 * Without `durable: true`, `wf:step` jobs sit in the broker's in-memory 10 ms
 * `WriteBuffer` after `WorkflowStore` already durably persisted `state = 'running'`.
 * A broker `SIGKILL` during that window loses the queued step job while leaving
 * the workflow execution permanently wedged in `running`.
 */
import { afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import { spawnSqliteBroker, type SqliteBrokerHandle } from './support/sqlite-process-broker';
import { waitForWorkflowState } from './workflowTestUtils';

describe('Workflow Engine step job durability across SQLite broker crashes', () => {
  const dirs: string[] = [];
  const engines: Engine[] = [];
  const brokers: SqliteBrokerHandle[] = [];

  beforeAll(() => {
    shutdownManager();
  });

  afterEach(async () => {
    for (const engine of engines.splice(0)) {
      await engine.close(true).catch(() => undefined);
    }
    shutdownManager();
    for (const handle of brokers.splice(0)) {
      try {
        handle.proc.kill('SIGKILL');
      } catch {
        // Already exited.
      }
      await handle.proc.exited.catch(() => undefined);
    }
    for (const dir of dirs.splice(0)) {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  function makeDir(prefix: string): string {
    const dir = mkdtempSync(join(tmpdir(), prefix));
    dirs.push(dir);
    return dir;
  }

  test('engine.start() commits the wf:step job to SQLite WAL immediately before resolving', async () => {
    const dir = makeDir('bq-wf-durable-embedded-');
    const dataPath = join(dir, 'workflow.db');
    const queueName = `__wf:durable-embedded:${Bun.randomUUIDv7()}`;

    const wf = new Workflow<{ orderId: string }>('durable-embedded')
      .step('reserve', async (ctx) => ({ reserved: ctx.input.orderId }))
      .step('charge', async (ctx) => ({
        charged: (ctx.steps.reserve as { reserved: string }).reserved,
      }));

    const engine = new Engine({
      embedded: true,
      dataPath,
      queueName,
      autoStart: false,
    });
    engines.push(engine);
    engine.register(wf);

    const run = await engine.start('durable-embedded', { orderId: 'ord-1' });

    // Query SQLite directly without shutting down QueueManager: if the step job
    // is still trapped in the in-memory WriteBuffer, COUNT(*) is 0 and a crash
    // would orphan `run` in `running` forever.
    const db = new Database(dataPath, { readonly: true });
    const row = db
      .query<{ count: number }, [string]>('SELECT COUNT(*) AS count FROM jobs WHERE queue = ?')
      .get(queueName);
    db.close();
    expect(row?.count).toBe(1);

    await engine.ready();
    const completed = await waitForWorkflowState(engine, run.id, 'completed', 10_000);
    expect(completed?.state).toBe('completed');
    expect(completed?.steps.charge.result).toEqual({ charged: 'ord-1' });
  });

  test('TCP SQLite broker SIGKILL right after engine.start() does not orphan running workflows', async () => {
    const dir = makeDir('bq-wf-durable-tcp-kill-');
    const brokerDb = join(dir, 'broker.db');
    const wfDb = join(dir, 'wf.db');
    const queueName = `__wf:durable-tcp:${Bun.randomUUIDv7()}`;

    const broker1 = await spawnSqliteBroker({
      db: brokerDb,
      onTrack: (h) => brokers.push(h),
    });

    const wf = new Workflow<{ seq: number }>('durable-tcp')
      .step('step1', async (ctx) => ({ s1: ctx.input.seq }))
      .step('step2', async (ctx) => ({
        s2: (ctx.steps.step1 as { s1: number }).s1 * 2,
      }));

    const engine = new Engine({
      embedded: false,
      dataPath: wfDb,
      connection: { host: '127.0.0.1', port: broker1.port },
      queueName,
      concurrency: 4,
      autoStart: false,
    });
    engines.push(engine);
    engine.register(wf);

    // Start 6 workflows concurrently while worker is stopped, then immediately
    // SIGKILL the SQLite broker inside the default 10 ms WriteBuffer window.
    const runs = await Promise.all(
      Array.from({ length: 6 }, (_, i) => engine.start('durable-tcp', { seq: i + 1 }))
    );
    broker1.proc.kill('SIGKILL');
    await broker1.proc.exited;

    // Restart the SQLite broker on the same DB file and port, then start the worker.
    await spawnSqliteBroker({
      db: brokerDb,
      preferredPort: broker1.port,
      onTrack: (h) => brokers.push(h),
    });
    await engine.ready();

    const finals = await Promise.all(
      runs.map((run) => engine.waitForCompletion(run.id, { timeoutMs: 10_000, pollIntervalMs: 50 }))
    );
    for (let i = 0; i < finals.length; i++) {
      expect(finals[i].state).toBe('completed');
      expect(finals[i].steps.step2.result).toEqual({ s2: (i + 1) * 2 });
    }
  }, 30_000);
});
