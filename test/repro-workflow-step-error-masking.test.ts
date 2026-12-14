/**
 * REPRO — a store that refuses the failure write replaces the step's real error, so the
 * only account of what went wrong is destroyed.
 *
 * `executeStepWithRetry` builds the `failed` record, calls `updateFn(exec)` and then
 * throws `finalError`. That write was unguarded, so a `SQLITE_BUSY` propagated INSTEAD of
 * the step's own error. Measured on a step that failed with `warehouse rejected`:
 *
 *     surfaced   Error: SQLITE_BUSY: database is locked
 *
 * `executor.ts` writes whatever surfaces into `failureReason`, which is the field an
 * operator reads to find out what happened. They get the name of the database's problem
 * and no trace of the warehouse's.
 *
 * Found one frame BELOW the same defect in `loops.ts`. The loops were hardened and the
 * writer they call was not, so the property those fixes and their changelog entries claim
 * was still false for every step, loop or not. Worth recording as its own lesson: a fix
 * applied at the call site is not a fix of the behaviour, and the second reviewer found it
 * by attacking the claim rather than the diff.
 *
 * The rule, applied identically in all three places now: the step's own error is the
 * cause, a write that fails while reporting it is downstream, and with no step error to
 * protect a write failure must still surface rather than be swallowed.
 */

import { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import { WorkflowStore } from '../src/client/workflow/store';
import { executeStepWithRetry } from '../src/client/workflow/runner';
import type { Execution, StepContext, StepDefinition } from '../src/client/workflow/types';

function runningExec(id: string): Execution {
  return {
    id,
    workflowName: 'mask',
    state: 'running',
    input: {},
    steps: {},
    currentNodeIndex: 0,
    signals: {},
    createdAt: 0,
    updatedAt: 0,
  };
}

const ctx = (exec: Execution): StepContext => ({
  input: {},
  steps: {},
  signals: {},
  executionId: exec.id,
  idempotencyKey: 'k',
});

describe("a write failure never replaces the step's own error", () => {
  const stores: WorkflowStore[] = [];
  const lockDbs: Database[] = [];
  const tempDirs: string[] = [];

  afterEach(() => {
    while (lockDbs.length > 0) {
      const db = lockDbs.pop()!;
      try {
        db.run('ROLLBACK');
      } catch {
        // Already rolled back or no active transaction
      }
      db.close();
    }
    while (stores.length > 0) stores.pop()?.close();
    while (tempDirs.length > 0) rmSync(tempDirs.pop()!, { recursive: true, force: true });
  });

  function openTempStore(prefix: string): { store: WorkflowStore; dbPath: string } {
    const dir = mkdtempSync(join(tmpdir(), `bq-wf-mask-${prefix}-`));
    tempDirs.push(dir);
    const dbPath = join(dir, 'wf.db');
    const store = new WorkflowStore(dbPath);
    store.getDatabase().run('PRAGMA busy_timeout = 0');
    stores.push(store);
    return { store, dbPath };
  }

  test('a step that failed reports its failure, not the database that could not record it', async () => {
    const { store, dbPath } = openTempStore('step-err');
    const lockDb = new Database(dbPath);
    lockDbs.push(lockDb);

    const exec = runningExec('mask-1');
    store.save(exec);

    const def: StepDefinition = {
      name: 'reserve',
      handler: async () => {
        // Write 1 (START) already committed; hold a real SQLite write lock so Write 2
        // (the failure record) hits a genuine SQLITE_BUSY error.
        lockDb.run('BEGIN IMMEDIATE');
        throw new Error('warehouse rejected the reservation');
      },
      retry: 1,
      timeout: 0,
      compensate: async () => {},
    } as StepDefinition;

    let surfaced = '';
    try {
      await executeStepWithRetry(def, ctx(exec), exec, {
        emitter: null,
        updateFn: (e) => store.update(e),
      });
    } catch (error) {
      surfaced = String((error as Error).message);
    } finally {
      lockDb.run('ROLLBACK');
    }

    expect(surfaced, "the database's problem replaced the warehouse's").toContain(
      'warehouse rejected'
    );
    // The record itself is still built in memory, which is what the unwind reads: the
    // reservation really was taken, so it stays eligible for reversal.
    expect(exec.steps.reserve?.status).toBe('failed');
    expect(exec.steps.reserve?.compensatable).toBe(true);
    // Prove Write 2 genuinely failed at SQLite: disk still holds the START record.
    expect(store.get(exec.id)?.steps.reserve?.status).toBe('running');
  });

  test('a write failure with no step error behind it still surfaces', async () => {
    const { store, dbPath } = openTempStore('write-err');
    const lockDb = new Database(dbPath);
    lockDbs.push(lockDb);

    const exec = runningExec('mask-2');
    store.save(exec);

    const def: StepDefinition = {
      name: 'ok',
      handler: async () => {
        lockDb.run('BEGIN IMMEDIATE');
        return { done: true };
      },
      retry: 1,
      timeout: 0,
    } as StepDefinition;

    let caught: unknown;
    try {
      await executeStepWithRetry(def, ctx(exec), exec, {
        emitter: null,
        updateFn: (e) => store.update(e),
      });
    } catch (error) {
      caught = error;
    } finally {
      lockDb.run('ROLLBACK');
    }
    expect(caught, 'a step that succeeded has no error to protect').toBeDefined();
    expect((caught as { code?: string }).code).toBe('SQLITE_BUSY');
    expect(String((caught as Error).message)).toContain('database is locked');
  });

  test('a healthy store reports the step error unchanged', async () => {
    const { store } = openTempStore('healthy');
    const exec = runningExec('mask-3');
    store.save(exec);

    const def: StepDefinition = {
      name: 'plain',
      handler: async () => {
        throw new Error('provider said no');
      },
      retry: 1,
      timeout: 0,
    } as StepDefinition;

    let surfaced = '';
    try {
      await executeStepWithRetry(def, ctx(exec), exec, {
        emitter: null,
        updateFn: (e) => store.update(e),
      });
    } catch (error) {
      surfaced = String((error as Error).message);
    }
    expect(surfaced).toContain('provider said no');
  });
});

describe("a sub-workflow's own failure survives a store that cannot record it", () => {
  let engine: Engine | undefined;
  let tempDir: string | undefined;

  afterEach(async () => {
    await engine?.close(true).catch(() => {});
    engine = undefined;
    shutdownManager();
    if (tempDir) {
      rmSync(tempDir, { recursive: true, force: true });
      tempDir = undefined;
    }
  });

  test("the parent reports the child's failure, not the database's", async () => {
    // The FOURTH site of this same defect, and the one this change-set introduced: the
    // write that settles the parent's `sub:` record `failed` sits one line before
    // `throw error` in `runSubWorkflow`'s catch.
    //
    // Unlike the others, this one does not self-heal. The next write succeeds, persists
    // the wrong diagnostic, and the run compensates and goes terminal carrying it. The
    // errors it destroyed are exactly the ones the rollback guide's field table is about,
    // `... timed out` and `... is parked mid-rollback; resolve it with resumeCompensation
    // or abandonCompensation`, so the operator loses the pointer to the child.
    //
    // Worth recording how it was found: three sites had been fixed and the property was
    // still false, because a fix at a call site is not a fix of the behaviour. It turned
    // up by asking "where else is a write on a throwing path" rather than by re-reading
    // the diff.
    shutdownManager();
    tempDir = mkdtempSync(join(tmpdir(), 'bq-wf-sub-mask-'));
    const dataPath = join(tempDir, 'wf.db');
    const parentId = `mask-parent-${Bun.randomUUIDv7()}`;
    let triggerArmed = false;

    engine = new Engine({ embedded: true, dataPath });
    engine.register(
      new Workflow('mask-child').step(
        'boom',
        async () => {
          // Wait until the parent has durably persisted its running `sub:mask-child` claim,
          // then arm a real SQLite BEFORE UPDATE trigger that fails the parent's next
          // `state = 'running'` write (which is `settleFailedChild`), while allowing the
          // subsequent `state = 'failed'` / `compensating` writes to succeed.
          for (let i = 0; i < 200; i++) {
            if (engine?.getExecution(parentId)?.steps['sub:mask-child']?.status === 'running') {
              break;
            }
            await Bun.sleep(5);
          }
          const db = (
            engine as unknown as { sqliteStore: WorkflowStore }
          ).sqliteStore.getDatabase();
          db.run(`
            CREATE TEMP TRIGGER _wf_fail_settle_failed_child
            BEFORE UPDATE ON workflow_executions
            WHEN NEW.id = '${parentId.replaceAll("'", "''")}' AND NEW.state = 'running'
            BEGIN
              SELECT RAISE(ABORT, 'SQLITE_BUSY: database is locked');
            END;
          `);
          triggerArmed = true;
          throw new Error('CHILD CARD DECLINED');
        },
        { retry: 1 }
      )
    );
    engine.register(
      new Workflow('mask-parent')
        .step('prep', async () => ({}), { retry: 1, compensate: async () => {} })
        .subWorkflow('mask-child', () => ({}))
    );

    const run = await engine.start('mask-parent', {}, { executionId: parentId });

    for (let i = 0; i < 400; i++) {
      const state = engine.getExecution(run.id)?.state;
      if (state === 'failed' || state === 'compensation-stuck') break;
      await Bun.sleep(20);
    }

    expect(triggerArmed).toBe(true);
    const reason = engine.getExecution(run.id)?.failureReason ?? '(none)';
    expect(reason, "the store's problem replaced the child's").not.toContain('SQLITE_BUSY');
    expect(reason).toContain('mask-child');
    expect(engine.getExecution(run.id)?.steps['sub:mask-child']?.status).toBe('failed');
  }, 60_000);
});
