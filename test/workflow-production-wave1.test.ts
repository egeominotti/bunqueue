import { afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import { WorkflowStore } from '../src/client/workflow/store';
import { pack } from '../src/client/workflow/storeCodec';
import { packExecutionMeta } from '../src/client/workflow/storeExecutionCodec';
import type { Execution } from '../src/client/workflow/types';

let tempDirs: string[] = [];
let engines: Engine[] = [];

function tempDbPath(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-wf-wave1-'));
  tempDirs.push(dir);
  return join(dir, 'workflow.db');
}

beforeAll(() => {
  shutdownManager();
});

afterEach(async () => {
  for (const engine of engines.splice(0)) {
    await engine.close(true);
  }
  shutdownManager();
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('Workflow Engine Wave 1 (SQLite): idempotent start, deadlines, waitForCompletion, schema v2', () => {
  test('start() with idempotencyKey deduplicates concurrent and sequential starts per workflow', async () => {
    let runs = 0;
    const flowA = new Workflow<{ n: number }>('idem-a').step('work', async (ctx) => {
      runs++;
      return { doubled: ctx.input.n * 2 };
    });
    const flowB = new Workflow<{ n: number }>('idem-b').step('work', async (ctx) => ({
      tripled: ctx.input.n * 3,
    }));

    const engine = new Engine({ embedded: true, dataPath: tempDbPath() });
    engines.push(engine);
    engine.register(flowA).register(flowB);

    const [first, second] = await Promise.all([
      engine.start('idem-a', { n: 21 }, { idempotencyKey: 'order-123' }),
      engine.start('idem-a', { n: 21 }, { idempotencyKey: 'order-123' }),
    ]);
    const third = await engine.start('idem-a', { n: 99 }, { idempotencyKey: 'order-123' });
    // Same key in a different workflow is independent.
    const other = await engine.start('idem-b', { n: 10 }, { idempotencyKey: 'order-123' });

    expect(first.id).toBe(second.id);
    expect(third.id).toBe(first.id);
    expect(third.deduplicated).toBe(true);
    expect([Boolean(first.deduplicated), Boolean(second.deduplicated)].sort()).toEqual([
      false,
      true,
    ]);
    expect(other.id).not.toBe(first.id);
    expect(other.deduplicated).toBeFalsy();

    const doneA = await engine.waitForCompletion(first.id, { timeoutMs: 5_000 });
    const doneB = await engine.waitForCompletion(other.id, { timeoutMs: 5_000 });
    expect(doneA.state).toBe('completed');
    expect(doneA.steps.work?.result).toEqual({ doubled: 42 });
    expect(doneA.idempotencyKey).toBe('order-123');
    expect(doneB.state).toBe('completed');
    expect(doneB.steps.work?.result).toEqual({ tripled: 30 });
    expect(runs).toBe(1);
  });

  test('start() validates custom executionId and idempotencyKey', async () => {
    const flow = new Workflow('custom-id-wf').step('s1', async () => 'ok');
    const engine = new Engine({ embedded: true, dataPath: tempDbPath() });
    engines.push(engine);
    engine.register(flow);

    await expect(engine.start('custom-id-wf', {}, { executionId: '' })).rejects.toThrow(
      /executionId/
    );
    await expect(engine.start('custom-id-wf', {}, { executionId: 'has space' })).rejects.toThrow(
      /executionId/
    );
    await expect(engine.start('custom-id-wf', {}, { idempotencyKey: '   ' })).rejects.toThrow(
      /idempotencyKey/
    );
    await expect(engine.start('custom-id-wf', {}, { timeoutMs: 0 })).rejects.toThrow(/timeoutMs/);

    const handle = await engine.start('custom-id-wf', {}, { executionId: 'order-exec-001' });
    expect(handle.id).toBe('order-exec-001');
    const done = await engine.waitForCompletion('order-exec-001', { timeoutMs: 5_000 });
    expect(done.state).toBe('completed');

    // Duplicate explicit executionId must fail loudly instead of silently overwriting.
    await expect(
      engine.start('custom-id-wf', {}, { executionId: 'order-exec-001' })
    ).rejects.toThrow();
  });

  test('start() with execution timeoutMs fails an unbounded waitFor and compensates prior steps', async () => {
    const compensated: string[] = [];
    const flow = new Workflow('deadline-wf')
      .step('reserve', async () => ({ reservationId: 'r-1' }), {
        compensate: async () => {
          compensated.push('reserve');
        },
      })
      .waitFor('never-arrives'); // deliberately no signal timeout

    const engine = new Engine({ embedded: true, dataPath: tempDbPath() });
    engines.push(engine);
    engine.register(flow);

    const run = await engine.start('deadline-wf', {}, { timeoutMs: 250 });
    const done = await engine.waitForCompletion(run.id, { timeoutMs: 5_000, pollIntervalMs: 25 });

    expect(done.state).toBe('failed');
    expect(done.failureReason).toMatch(/timed out|deadline/i);
    expect(done.rollbackStatus).toBe('completed');
    expect(compensated).toEqual(['reserve']);
  });

  test('waitForCompletion() resolves immediately for terminal runs and rejects on timeout', async () => {
    const flow = new Workflow('wait-comp-wf').step('fast', async () => 'done').waitFor('manual');

    const engine = new Engine({ embedded: true, dataPath: tempDbPath() });
    engines.push(engine);
    engine.register(flow);

    const run = await engine.start('wait-comp-wf', {});
    await expect(
      engine.waitForCompletion(run.id, { timeoutMs: 120, pollIntervalMs: 20 })
    ).rejects.toThrow(/timed out/i);

    await engine.signal(run.id, 'manual', { ok: true });
    const done = await engine.waitForCompletion(run.id, { timeoutMs: 5_000 });
    expect(done.state).toBe('completed');

    // Already terminal call returns immediately.
    const again = await engine.waitForCompletion(run.id, { timeoutMs: 100 });
    expect(again.state).toBe('completed');
  });

  test('SQLite migrates legacy v1 rows and backfills needs_rollback accurately', () => {
    const dbPath = tempDbPath();
    const raw = new Database(dbPath, { create: true });
    raw.run(`
      CREATE TABLE workflow_executions (
        id TEXT PRIMARY KEY,
        workflow_name TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT 'running',
        input BLOB,
        steps BLOB,
        current_node_index INTEGER NOT NULL DEFAULT 0,
        resolved_steps BLOB,
        signals BLOB,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        meta BLOB
      )
    `);
    raw.run(`
      CREATE TABLE workflow_executions_archive (
        id TEXT PRIMARY KEY,
        workflow_name TEXT NOT NULL,
        state TEXT NOT NULL,
        input BLOB,
        steps BLOB,
        current_node_index INTEGER NOT NULL DEFAULT 0,
        resolved_steps BLOB,
        signals BLOB,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        archived_at INTEGER NOT NULL,
        meta BLOB
      )
    `);
    const now = Date.now();
    const settledFailed: Execution = {
      id: 'wf_settled',
      workflowName: 'mig',
      state: 'failed',
      rollbackStatus: 'completed',
      definitionHash: 'hash-v1',
      input: {},
      steps: {},
      currentNodeIndex: 0,
      signals: {},
      createdAt: now,
      updatedAt: now,
    };
    const owedFailed: Execution = {
      id: 'wf_owed',
      workflowName: 'mig',
      state: 'failed',
      definitionHash: 'hash-v1',
      input: {},
      steps: {},
      currentNodeIndex: 0,
      signals: {},
      createdAt: now,
      updatedAt: now,
    };
    const insert = raw.prepare(`
      INSERT INTO workflow_executions
      (id, workflow_name, state, input, steps, current_node_index, resolved_steps, signals, created_at, updated_at, meta)
      VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?)
    `);
    for (const e of [settledFailed, owedFailed]) {
      insert.run(
        e.id,
        e.workflowName,
        e.state,
        pack(e.input),
        pack(e.steps),
        0,
        pack({}),
        now,
        now,
        packExecutionMeta(e)
      );
    }
    raw.close();

    const store = new WorkflowStore(dbPath);
    try {
      expect(store.listRecoverable().map((e) => e.id)).toEqual(['wf_owed']);
      expect(store.listActive('mig').map((e) => e.id)).toEqual(['wf_owed']);
    } finally {
      store.close();
    }
    const verify = new Database(dbPath, { readonly: true });
    try {
      const rows = verify
        .query(`SELECT id, needs_rollback, definition_hash FROM workflow_executions ORDER BY id`)
        .all() as Array<{ id: string; needs_rollback: number; definition_hash: string | null }>;
      expect(rows).toEqual([
        { id: 'wf_owed', needs_rollback: 1, definition_hash: 'hash-v1' },
        { id: 'wf_settled', needs_rollback: 0, definition_hash: 'hash-v1' },
      ]);
    } finally {
      verify.close();
    }
  });
});
