/**
 * REPRO — a second `resumeCompensation()` re-runs a reversal that ALREADY SUCCEEDED.
 *
 * `resumeCompensation` snapshots `exec.steps` with `structuredClone` and, when
 * `runCompensation` throws, hands the whole snapshot back via `restoreParked`. That
 * restore is indiscriminate: it also erases the outcomes settled DURING the aborted
 * attempt. The run goes back to `compensation-stuck` looking as if nothing had been
 * undone, so the operator resumes again and the provider is refunded twice.
 *
 * The snapshot exists for a real reason: `clearFailedCompensation` mutates each
 * `StepRecord` in place, so without a real copy a restore gives back the
 * already-mutated object. The bug is not the snapshot, it is restoring it wholesale
 * instead of merging only what the attempt left unsettled.
 *
 * The trigger has to come from OUTSIDE the unwind loop's try/catch, since handler
 * throws (`compensator.ts`) and emitter listener throws are both swallowed. That
 * leaves `store.update`: SQLITE_BUSY past the busy_timeout, a full disk, or
 * `Engine.close()` closing the database under an in-flight resume. Here it is injected
 * directly, which is the same failure the engine would see from any of those.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import type { WorkflowStore } from '../src/client/workflow/store';
import { waitForWorkflowState } from './workflowTestUtils';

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

describe('resumeCompensation does not replay a settled reversal', () => {
  test('a reversal that succeeded during a failed resume is not run again', async () => {
    const undoA: string[] = [];
    let refuseB = true;

    // Unwind order is reverse START order: 'b' first, then 'a'.
    const flow = new Workflow('replay')
      .step('a', async () => ({ ok: 'a' }), {
        retry: 1,
        compensate: async () => {
          undoA.push('refund-a');
        },
      })
      .step('b', async () => ({ ok: 'b' }), {
        retry: 1,
        compensate: async () => {
          if (refuseB) throw new Error('provider refused the reversal');
        },
      })
      .step(
        'boom',
        async () => {
          throw new Error('run failed');
        },
        { retry: 1 }
      );

    shutdownManager();
    tempDir = mkdtempSync(join(tmpdir(), 'bq-wf-resume-replay-'));
    engine = new Engine({ embedded: true, dataPath: join(tempDir, 'wf.db') });
    engine.register(flow);

    const run = await engine.start('replay');
    expect(await waitForWorkflowState(engine, run.id, 'compensation-stuck')).toBeTruthy();
    // 'b' refused, so the unwind stopped before reaching 'a'.
    expect(undoA).toEqual([]);

    // The provider is back. The operator resumes, but persistence fails on the final
    // terminal transition (write 4, NEW.state = 'failed') after 'b' and 'a' both settled
    // and persisted under state = 'compensating'.
    refuseB = false;
    const db = (engine as unknown as { sqliteStore: WorkflowStore }).sqliteStore.getDatabase();
    db.run(`
      CREATE TEMP TRIGGER _wf_fail_resume_final
      BEFORE UPDATE ON workflow_executions
      WHEN NEW.id = '${run.id.replaceAll("'", "''")}' AND NEW.state = 'failed'
      BEGIN
        SELECT RAISE(ABORT, 'SQLITE_BUSY: database is locked');
      END;
    `);
    try {
      await expect(engine.resumeCompensation(run.id)).rejects.toThrow(/SQLITE_BUSY/);
    } finally {
      db.run('DROP TRIGGER IF EXISTS temp._wf_fail_resume_final');
    }

    expect(undoA, 'the reversal of "a" should have run during the failed resume').toEqual([
      'refund-a',
    ]);

    // Second resume / recovery. Anything already undone must NOT be undone again.
    await engine.resumeCompensation(run.id).catch(() => {});
    await engine.recover();

    expect(undoA, 'the reversal of "a" ran twice: the provider was refunded twice').toEqual([
      'refund-a',
    ]);
    expect(engine.getExecution(run.id)?.state).toBe('failed');
    expect(engine.getExecution(run.id)?.rollbackStatus).toBe('completed');
  }, 40_000);
});
