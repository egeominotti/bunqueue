/**
 * TLA+ Wave 5 regression tests: Workflow Engine & Saga Compensation/Recovery.
 * Covers P3-1, P3-2, P3-3 (loops + forEach), P3-4 (diagnostic clarity preserving I5),
 * P3-5 (signal event matching & timer retention), and P3-6 (parkForSignal guards).
 */
import { afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import type { Execution } from '../src/client/workflow';

const tempDirs: string[] = [];
const engines: Engine[] = [];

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
  shutdownManager();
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

    // Simulate a persisted bare 'charge' (occ=1, completed) without 'charge:1' (legacy crash window)
    const store = (
      eng1 as unknown as {
        store: {
          get(id: string): Execution | null;
          update(exec: Execution): void;
        };
      }
    ).store;
    const origUpdate = store.update.bind(store);
    let stopped = false;
    store.update = (exec: Execution) => {
      if (
        !stopped &&
        exec.steps.charge?.occurrence === 1 &&
        exec.steps.charge?.status === 'completed'
      ) {
        stopped = true;
        // Persist bare key WITHOUT charge:1 to exercise recovery preservation
        const snapshot: Execution = {
          ...exec,
          state: 'running',
          steps: { ...exec.steps },
        };
        delete snapshot.steps['charge:1'];
        origUpdate(snapshot);
        throw new Error('SIMULATED_CRASH');
      }
      origUpdate(exec);
    };

    const run = await eng1.start('loop-wf', {});
    await waitUntil(() => stopped);
    await eng1.close(true);
    engines.pop();
    shutdownManager();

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
    const store = (
      eng1 as unknown as {
        store: {
          get(id: string): Execution | null;
          update(exec: Execution): void;
        };
      }
    ).store;
    const origUpdate = store.update.bind(store);
    let crashed = false;
    store.update = (exec: Execution) => {
      if (!crashed && exec.steps['reserve:0']?.status === 'completed') {
        crashed = true;
        // Simulate pre-fix crash where reserve:0 completed without loopItem/loopIndex
        const copy: Execution = { ...exec, state: 'running', steps: { ...exec.steps } };
        copy.steps['reserve:0'] = { ...exec.steps['reserve:0'] };
        delete copy.steps['reserve:0'].loopItem;
        delete copy.steps['reserve:0'].loopIndex;
        origUpdate(copy);
        throw new Error('SIMULATED_CRASH');
      }
      origUpdate(exec);
    };

    const run = await eng1.start('fe-wf', {});
    await waitUntil(() => crashed);
    await eng1.close(true);
    engines.pop();
    shutdownManager();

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
    const eng = createEngine(dbPath);
    eng.register(
      new Workflow('sig-wf')
        .waitFor('approve', { timeout: 150 })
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

    // 2. Transient queue.add failure on the matching signal must NOT drop the timeout timer
    const queue = (eng as unknown as { queue: { add: (...args: unknown[]) => Promise<unknown> } })
      .queue;
    const origAdd = queue.add.bind(queue);
    queue.add = async () => {
      throw new Error('TRANSIENT_QUEUE_ADD_FAILURE');
    };
    try {
      await expect(eng.signal(run.id, 'approve', { ok: true })).rejects.toThrow(
        /TRANSIENT_QUEUE_ADD_FAILURE/
      );
    } finally {
      queue.add = origAdd;
    }

    expect(timersMap.has(run.id)).toBe(true);
    // Because signal 'approve' was persisted before queue.add threw, when the timer fires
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
