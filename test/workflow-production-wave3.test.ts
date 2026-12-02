import { afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow, WorkflowDefinitionMismatchError } from '../src/client/workflow';

let tempDirs: string[] = [];
let engines: Engine[] = [];

function tempDbPath(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-wf-wave3-'));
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

describe('Workflow Engine Wave 3 (SQLite): autoStart, multi-version rolling deploy, health/stats, retention', () => {
  test('autoStart: false defers worker startup until ready() and close() before ready() is safe', async () => {
    const flow = new Workflow('deferred-wf').step('s1', async () => 'ran');
    const engine = new Engine({ embedded: true, dataPath: tempDbPath(), autoStart: false });
    engines.push(engine);
    engine.register(flow);

    const beforeReady = await engine.getHealth();
    expect(beforeReady.workerRunning).toBe(false);
    expect(beforeReady.ready).toBe(false);
    expect(beforeReady.storageOk).toBe(true);
    expect(beforeReady.healthy).toBe(false);

    const run = await engine.start('deferred-wf', {});
    await Bun.sleep(100);
    // Worker has not started yet, so execution must remain uncompleted until ready().
    expect(engine.getExecution(run.id)?.state).toBe('running');

    await engine.ready();
    await engine.ready(); // idempotent

    const afterReady = await engine.getHealth();
    expect(afterReady.workerRunning).toBe(true);
    expect(afterReady.ready).toBe(true);
    expect(afterReady.healthy).toBe(true);

    const done = await engine.waitForCompletion(run.id, { timeoutMs: 5_000, pollIntervalMs: 20 });
    expect(done.state).toBe('completed');
    expect(done.steps.s1?.result).toBe('ran');

    // Closing an unstarted engine never hangs.
    const unused = new Engine({ embedded: true, autoStart: false });
    engines.push(unused);
    await unused.close();
    const closedHealth = await unused.getHealth();
    expect(closedHealth.closed).toBe(true);
    expect(closedHealth.healthy).toBe(false);
  });

  test('rolling deploy multi-version registration finishes v1 in-flight runs while new starts use v2', async () => {
    const dbPath = tempDbPath();
    const v1 = new Workflow('order', { revision: '1' })
      .step('prepare', async () => 'v1-prep')
      .waitFor('approve')
      .step('finish', async () => 'v1-done');

    const v2 = new Workflow('order', { revision: '2' })
      .step('prepare', async () => 'v2-prep')
      .step('enrich', async () => 'v2-enriched')
      .step('finish', async () => 'v2-done');

    const engine1 = new Engine({ embedded: true, dataPath: dbPath });
    engines.push(engine1);
    engine1.register(v1);

    const runV1 = await engine1.start('order', {});
    for (let i = 0; i < 100; i++) {
      if (engine1.getExecution(runV1.id)?.state === 'waiting') break;
      await Bun.sleep(15);
    }
    expect(engine1.getExecution(runV1.id)?.state).toBe('waiting');
    await engine1.close(true);
    shutdownManager();

    // Without legacy registration, deploying v2 alone still fails closed.
    const badEngine = new Engine({ embedded: true, dataPath: dbPath, autoStart: false });
    engines.push(badEngine);
    expect(() => badEngine.register(v2)).toThrow(WorkflowDefinitionMismatchError);
    await badEngine.close(true);
    shutdownManager();

    // Registering v1 as legacy + v2 as primary succeeds!
    const engine2 = new Engine({ embedded: true, dataPath: dbPath, autoStart: false });
    engines.push(engine2);
    engine2.register(v1, { legacy: true }).register(v2);
    await engine2.ready();

    // New starts use v2
    const runV2 = await engine2.start('order', {});
    const doneV2 = await engine2.waitForCompletion(runV2.id, {
      timeoutMs: 5_000,
      pollIntervalMs: 20,
    });
    expect(doneV2.state).toBe('completed');
    expect(doneV2.steps.enrich?.result).toBe('v2-enriched');
    expect(doneV2.steps.finish?.result).toBe('v2-done');

    // In-flight v1 run resumes and completes using v1 definition!
    await engine2.signal(runV1.id, 'approve', { ok: true });
    const doneV1 = await engine2.waitForCompletion(runV1.id, {
      timeoutMs: 5_000,
      pollIntervalMs: 20,
    });
    expect(doneV1.state).toBe('completed');
    expect(doneV1.steps.prepare?.result).toBe('v1-prep');
    expect(doneV1.steps.finish?.result).toBe('v1-done');
    expect(doneV1.steps.enrich).toBeUndefined();
  });

  test('getStats(), getStatsAsync(), getHealth(), and periodic retention work accurately', async () => {
    const okFlow = new Workflow('stats-ok').step('s', async () => 'ok');
    const waitFlow = new Workflow('stats-wait').waitFor('never');
    const failFlow = new Workflow('stats-fail').step(
      'boom',
      async () => {
        throw new Error('fail');
      },
      { retry: 1 }
    );

    const engine = new Engine({
      embedded: true,
      dataPath: tempDbPath(),
      retention: { intervalMs: 80, maxAgeMs: 0, mode: 'archive', states: ['completed'] },
    });
    engines.push(engine);
    engine.register(okFlow).register(waitFlow).register(failFlow);
    await engine.ready();

    const rOk = await engine.start('stats-ok', {});
    const rFail = await engine.start('stats-fail', {});
    const rWait = await engine.start('stats-wait', {});
    await engine.waitForCompletion(rOk.id, { timeoutMs: 5_000, pollIntervalMs: 20 });
    await engine.waitForCompletion(rFail.id, { timeoutMs: 5_000, pollIntervalMs: 20 });
    for (let i = 0; i < 100; i++) {
      if (engine.getExecution(rWait.id)?.state === 'waiting') break;
      await Bun.sleep(15);
    }

    // Periodic archive retention archives completed runs automatically
    for (let i = 0; i < 60; i++) {
      if (engine.getArchivedCount() >= 1) break;
      await Bun.sleep(25);
    }
    const stats = engine.getStats();
    const asyncStats = await engine.getStatsAsync();
    expect(asyncStats).toEqual(stats);
    expect(stats.archived).toBeGreaterThanOrEqual(1);
    expect(stats.failed).toBe(1);
    expect(stats.waiting).toBe(1);
    expect(stats.needsRollback).toBe(0);

    const filtered = await engine.getStatsAsync('stats-fail');
    expect(filtered.failed).toBe(1);
    expect(filtered.waiting).toBe(0);
    expect(filtered.total).toBe(1);
  });
});
