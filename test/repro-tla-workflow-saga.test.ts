/**
 * TLA+ Wave 5 regression tests: Workflow Engine & Saga Compensation/Recovery.
 * Covers P3-1, P3-2, P3-3 (loops + forEach), P3-4 (diagnostic clarity preserving I5),
 * P3-5 (signal event matching & timer retention), and P3-6 (parkForSignal guards).
 */
import { afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { closeAllSharedPools } from '../src/client';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import { WorkflowStore } from '../src/client/workflow/store';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const tempDirs: string[] = [];
const engines: Engine[] = [];
const cleanups: Array<() => void | Promise<void>> = [];

function makeTempDb(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-tla-${prefix}-`));
  tempDirs.push(dir);
  return join(dir, 'wf.db');
}

function createEngine(dataPath: string): Engine {
  const eng = new Engine({ embedded: true, dataPath });
  engines.push(eng);
  return eng;
}

async function waitUntil(predicate: () => Promise<boolean> | boolean, timeoutMs = 4_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await Bun.sleep(15);
  }
  throw new Error(`waitUntil timed out after ${timeoutMs}ms`);
}

beforeAll(() => {
  shutdownManager();
});

afterEach(async () => {
  while (engines.length > 0) await engines.pop()!.close(true);
  while (cleanups.length > 0) await cleanups.pop()?.();
  shutdownManager();
  closeAllSharedPools();
  while (tempDirs.length > 0) rmSync(tempDirs.pop()!, { recursive: true, force: true });
});

describe('TLA+ Wave 5: Workflow Engine & Saga Recovery', () => {
  test('P3-1: recover() drives running child whose parent parked in compensation-stuck so resumeCompensation succeeds', async () => {
    const dbPath = makeTempDb('p3-1');
    let childStarted!: () => void;
    const childStartedP = new Promise<void>((r) => (childStarted = r));
    let releaseChild!: () => void;
    const childBlockP = new Promise<void>((r) => (releaseChild = r));

    const childWf1 = new Workflow('child-slow').step('work', async () => {
      childStarted();
      await childBlockP;
      return { done: true };
    });
    let prepCompensated = false;
    const parentWf1 = new Workflow('parent-sub')
      .step('prep', async () => ({ ok: 1 }), {
        compensate: async () => {
          prepCompensated = true;
        },
      })
      .subWorkflow('child-slow', (ctx) => ctx.input, { timeout: 80, pollInterval: 15 });

    const eng1 = createEngine(dbPath);
    eng1.register(childWf1);
    eng1.register(parentWf1);
    const run = await eng1.start('parent-sub', {});
    await childStartedP;

    await waitUntil(() => eng1.getExecution(run.id)?.state === 'compensation-stuck');
    const childId = eng1.getExecution(run.id)!.steps['sub:child-slow']!.childExecutionId!;
    expect(eng1.getExecution(childId)?.state).toBe('running');

    await eng1.close(true);
    releaseChild();
    engines.pop();
    shutdownManager();

    // Restart and recover: child MUST be recovered and settle so resumeCompensation succeeds
    const eng2 = createEngine(dbPath);
    const childWf2 = new Workflow('child-slow').step('work', async () => ({ done: true }));
    const parentWf2 = new Workflow('parent-sub')
      .step('prep', async () => ({ ok: 1 }), {
        compensate: async () => {
          prepCompensated = true;
        },
      })
      .subWorkflow('child-slow', (ctx) => ctx.input, { timeout: 80, pollInterval: 15 });
    eng2.register(childWf2);
    eng2.register(parentWf2);

    const rec = await eng2.recover();
    expect(rec.running).toBeGreaterThanOrEqual(1);
    await waitUntil(() => eng2.getExecution(childId)?.state === 'completed');

    await eng2.resumeCompensation(run.id);
    const finalParent = eng2.getExecution(run.id)!;
    expect(finalParent.state).toBe('failed');
    expect(finalParent.rollbackStatus).toBe('completed');
    expect(prepCompensated).toBe(true);
  });

  test('P3-2: parent subWorkflow timeout while child is compensating awaits child settlement and unwinds cleanly', async () => {
    const dbPath = makeTempDb('p3-2');
    let compStarted!: () => void;
    const compStartedP = new Promise<void>((r) => (compStarted = r));
    let releaseComp!: () => void;
    const compBlockP = new Promise<void>((r) => (releaseComp = r));
    let parentPrepCompensated = false;

    const childWf = new Workflow('child-comp')
      .step('c1', async () => ({ ok: 1 }), {
        compensate: async () => {
          compStarted();
          await compBlockP;
        },
      })
      .step(
        'c2',
        async () => {
          throw new Error('child-boom');
        },
        { retry: 1 }
      );

    const parentWf = new Workflow('parent-comp')
      .step('p1', async () => ({ ok: 1 }), {
        compensate: async () => {
          parentPrepCompensated = true;
        },
      })
      .subWorkflow('child-comp', (ctx) => ctx.input, { timeout: 100, pollInterval: 15 });

    const eng = createEngine(dbPath);
    eng.register(childWf);
    eng.register(parentWf);
    const run = await eng.start('parent-comp', {});
    await compStartedP;

    // Wait past parent's 100ms timeout while child is actively compensating, then let child finish
    await Bun.sleep(160);
    releaseComp();

    await waitUntil(() => {
      const st = eng.getExecution(run.id)?.state;
      return st === 'failed' || st === 'compensation-stuck';
    });

    const pFinal = eng.getExecution(run.id)!;
    expect(pFinal.state).toBe('failed');
    expect(pFinal.rollbackStatus).toBe('completed');
    expect(parentPrepCompensated).toBe(true);
  });

  test('P3-3: doUntil crash after bare iteration-1 write does not re-execute completed iteration 1', async () => {
    const dbPath = makeTempDb('p3-3-loop');
    let iter1Runs = 0;

    const makeLoopWf = () =>
      new Workflow('loop-wf').doUntil(
        (ctx) => (ctx.steps.charge as { n?: number })?.n === 2,
        (w) =>
          w.step('charge', async (ctx) => {
            const prev = (ctx.steps.charge as { n?: number })?.n ?? 0;
            const next = prev + 1;
            if (next === 2) iter1Runs++;
            return { n: next };
          })
      );

    const eng1 = createEngine(dbPath);
    eng1.register(makeLoopWf());

    // Abort terminal transitions inside SQLite so the row stays `running` after iteration 1
    // finishes, then remove `charge:1` on disk to construct the legacy crash window.
    const db = (eng1 as unknown as { sqliteStore: WorkflowStore }).sqliteStore.getDatabase();
    db.run(`
      CREATE TEMP TRIGGER _tla_p3_3_loop_crash
      BEFORE UPDATE ON workflow_executions
      WHEN NEW.state IN ('completed', 'failed')
      BEGIN
        SELECT RAISE(ABORT, 'SIMULATED_CRASH');
      END;
    `);

    const run = await eng1.start('loop-wf', {});
    await waitUntil(
      () => iter1Runs === 1 && eng1.getExecution(run.id)?.steps['charge:1']?.status === 'completed'
    );
    await eng1.close(true);
    engines.pop();
    shutdownManager();

    const legacyStore = new WorkflowStore(dbPath);
    try {
      const persisted = legacyStore.get(run.id)!;
      expect(persisted.state).toBe('running');
      expect(persisted.steps.charge?.occurrence).toBe(1);
      expect(persisted.steps.charge?.status).toBe('completed');
      delete persisted.steps['charge:1'];
      if (persisted.decisions) delete persisted.decisions['doUntil:charge:2'];
      legacyStore.update(persisted);
    } finally {
      legacyStore.close();
    }

    const eng2 = createEngine(dbPath);
    eng2.register(makeLoopWf());
    await eng2.recover();
    await waitUntil(() => eng2.getExecution(run.id)?.state === 'completed');

    expect(iter1Runs).toBe(1);
    expect(eng2.getExecution(run.id)?.steps['charge:1']?.status).toBe('completed');
  });

  test('P3-3: forEach crash recovery preserves loopItem and loopIndex for compensation', async () => {
    const dbPath = makeTempDb('p3-3-foreach');
    const compensated: Array<{ item: unknown; index: unknown }> = [];

    const makeWf = () =>
      new Workflow('fe-wf')
        .forEach(
          () => ['alpha', 'beta'],
          'reserve',
          async (ctx) => ({ reserved: ctx.steps.__item }),
          {
            compensate: async (ctx) => {
              compensated.push({ item: ctx.steps.__item, index: ctx.steps.__index });
            },
          }
        )
        .step(
          'boom',
          async () => {
            throw new Error('trigger-rollback');
          },
          { retry: 1 }
        );

    const eng1 = createEngine(dbPath);
    eng1.register(makeWf());
    // Allow writes 1 (items decision), 2 (reserve:0 start), 3 (reserve:0 completed),
    // then abort write 4+ inside SQLite so reserve:1 never starts and the row stays running.
    const db = (eng1 as unknown as { sqliteStore: WorkflowStore }).sqliteStore.getDatabase();
    db.run('CREATE TEMP TABLE _tla_fe_writes (n INTEGER NOT NULL)');
    db.run('INSERT INTO _tla_fe_writes (n) VALUES (0)');
    db.run(`
      CREATE TEMP TRIGGER _tla_p3_3_fe_crash
      BEFORE UPDATE ON workflow_executions
      WHEN (SELECT n FROM _tla_fe_writes LIMIT 1) >= 3
      BEGIN
        SELECT RAISE(ABORT, 'SIMULATED_CRASH');
      END;
    `);
    db.run(`
      CREATE TEMP TRIGGER _tla_p3_3_fe_count
      AFTER UPDATE ON workflow_executions
      BEGIN
        UPDATE _tla_fe_writes SET n = n + 1;
      END;
    `);

    const run = await eng1.start('fe-wf', {});
    await waitUntil(() => eng1.getExecution(run.id)?.steps['reserve:0']?.status === 'completed');
    await eng1.close(true);
    engines.pop();
    shutdownManager();

    // Strip loopItem/loopIndex on disk to represent the pre-fix crash snapshot.
    const legacyStore = new WorkflowStore(dbPath);
    try {
      const persisted = legacyStore.get(run.id)!;
      expect(persisted.state).toBe('running');
      expect(persisted.steps['reserve:0']?.status).toBe('completed');
      delete persisted.steps['reserve:0'].loopItem;
      delete persisted.steps['reserve:0'].loopIndex;
      legacyStore.update(persisted);
    } finally {
      legacyStore.close();
    }

    const eng2 = createEngine(dbPath);
    eng2.register(makeWf());
    await eng2.recover();
    await waitUntil(() => eng2.getExecution(run.id)?.state === 'failed');

    expect(compensated).toEqual([
      { item: 'beta', index: 1 },
      { item: 'alpha', index: 0 },
    ]);
  });

  test('P3-4: retry:1 interrupted step preserves cumulative retry budget with clear diagnostic error', async () => {
    const dbPath = makeTempDb('p3-4');
    const eng1 = createEngine(dbPath);
    let started!: () => void;
    const startedP = new Promise<void>((r) => (started = r));

    eng1.register(
      new Workflow('r1-wf').step(
        'once',
        async () => {
          started();
          await new Promise(() => {});
        },
        { retry: 1 }
      )
    );
    const run = await eng1.start('r1-wf', {});
    await startedP;
    await waitUntil(() => eng1.getExecution(run.id)?.steps.once?.status === 'running');
    await eng1.close(true);
    engines.pop();
    shutdownManager();

    let recoveryCalls = 0;
    const eng2 = createEngine(dbPath);
    eng2.register(
      new Workflow('r1-wf').step(
        'once',
        async () => {
          recoveryCalls++;
          return { ok: true };
        },
        { retry: 1 }
      )
    );
    await eng2.recover();
    await waitUntil(() => eng2.getExecution(run.id)?.state === 'failed');

    const finalExec = eng2.getExecution(run.id)!;
    // Intentional I5 cumulative retry budget preserved (0 extra calls)
    expect(recoveryCalls).toBe(0);
    expect(finalExec.state).toBe('failed');
    expect(finalExec.steps.once?.error).toMatch(/interrupted.*retry budget/i);
  });

  test('P3-5: failed signal enqueue preserves timeout timer and unrelated event does not wake gate', async () => {
    const dbPath = makeTempDb('p3-5');
    const qm = new QueueManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    let rejectPush = false;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) =>
        rejectPush && cmd === 'PUSH'
          ? { reply: { ok: false, error: 'TRANSIENT_QUEUE_ADD_FAILURE' } }
          : 'forward',
    });
    cleanups.push(() => {
      proxy.stop();
      server.stop();
      qm.shutdown();
    });

    const eng = new Engine({
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port },
      dataPath: dbPath,
      queueName: `__wf:tla-p3-5:${Bun.randomUUIDv7()}`,
    });
    engines.push(eng);
    eng.register(
      new Workflow('sig-wf')
        .waitFor('approve', { timeout: 250 })
        .step('finish', async () => ({ done: true }))
    );

    const run = await eng.start('sig-wf', {});
    await waitUntil(() => eng.getExecution(run.id)?.state === 'waiting');

    // 1. Signaling an unrelated event must NOT wake the gate or clear its timer
    await eng.signal(run.id, 'unrelated-event', { ok: true });
    expect(eng.getExecution(run.id)?.state).toBe('waiting');
    const timersMap = (eng as unknown as { executor: { timeoutTimers: Map<string, unknown> } })
      .executor.timeoutTimers;
    expect(timersMap.has(run.id)).toBe(true);

    // 2. Transient TCP PUSH failure on the matching signal must NOT drop the timeout timer
    rejectPush = true;
    try {
      await expect(eng.signal(run.id, 'approve', { ok: true })).rejects.toThrow(
        /TRANSIENT_QUEUE_ADD_FAILURE/
      );
    } finally {
      rejectPush = false;
    }

    expect(timersMap.has(run.id)).toBe(true);
    // Because signal 'approve' was persisted before PUSH failed, when the timer fires
    // WaitExpiry sees the recorded signal and advances the execution (never hanging forever!)
    await waitUntil(() => {
      const st = eng.getExecution(run.id)?.state;
      return st === 'completed' || st === 'failed';
    });
    expect(eng.getExecution(run.id)?.state).toBe('completed');
  });

  test('P3-6: parkForSignal rejects stale calls on completed or advanced executions', async () => {
    const dbPath = makeTempDb('p3-6');
    const eng = createEngine(dbPath);
    eng.register(
      new Workflow('park-wf')
        .waitFor('go', { timeout: 5_000 })
        .step('done', async () => ({ ok: true }))
    );

    const run = await eng.start('park-wf', {});
    await waitUntil(() => eng.getExecution(run.id)?.state === 'waiting');
    await eng.signal(run.id, 'go', { yes: 1 });
    await waitUntil(() => eng.getExecution(run.id)?.state === 'completed');

    const store = (
      eng as unknown as {
        store: {
          parkForSignal(
            id: string,
            event: string,
            options?: { nodeIndex?: number }
          ): { signalPresent: boolean; parked: boolean };
        };
      }
    ).store;
    const outcome = store.parkForSignal(run.id, 'go', { nodeIndex: 0 });
    expect(outcome.signalPresent).toBe(false);
    expect(outcome.parked).toBe(false);
  });
});
