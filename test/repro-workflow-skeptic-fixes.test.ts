import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, test } from 'bun:test';
import { shutdownManager } from '../src/client/manager';
import { Engine } from '../src/client/workflow/engine';
import { WorkflowStore } from '../src/client/workflow/store';
import { SqliteWorkflowStoreAdapter } from '../src/client/workflow/storeBackend';
import { Workflow } from '../src/client/workflow/workflow';
import { resumeCompensation } from '../src/client/workflow/rollbackControl';
import { acquireCompensationClaim } from '../src/client/workflow/compensationClaim';
import { describeSignalImpact } from '../src/mcp/workflow/signal';
import { cleanupExecutions, archiveExecutions } from '../src/client/workflow/storeMaintenance';
import { WorkflowDb } from '../src/mcp/workflow/workflowDb';
import type { Execution } from '../src/client/workflow/types';

describe('REPRO: Skeptic workflow hardening fixes', () => {
  test('resumeCompensation returns cleanly when concurrent driver finishes a cancelled compensation-stuck run', async () => {
    const store = new WorkflowStore();
    try {
      const wf = new Workflow('cancel-stuck-wf').step('s1', () => ({ ok: 1 }), {
        retry: 1,
        compensate: () => undefined,
      });
      const now = Date.now();
      const exec: Execution = {
        id: 'wf_cancel_stuck_concurrent',
        workflowName: 'cancel-stuck-wf',
        state: 'compensation-stuck',
        cancelled: true,
        rollbackStatus: 'stuck',
        failureReason: 'Cancelled by user',
        input: {},
        steps: {
          s1: {
            status: 'completed',
            compensatable: true,
            startedAt: now,
            completedAt: now,
            compensation: { status: 'compensation-failed', at: now, error: 'transient' },
          },
        },
        currentNodeIndex: 1,
        signals: {},
        createdAt: now,
        updatedAt: now,
      };
      store.save(exec);

      // Hold the local compensation claim under a DIFFERENT owner so resumeCompensation awaits outcome.settled
      const otherOwner = { id: 'other-driver' };
      const claim = acquireCompensationClaim(exec.id, otherOwner);
      expect(claim.kind).toBe('acquired');
      if (claim.kind !== 'acquired') return;

      const workflows = new Map([[wf.name, wf]]);
      const backend = new SqliteWorkflowStoreAdapter(store);
      const resumePromise = resumeCompensation(
        { store: backend, emitter: null, workflows, assertActive: () => undefined },
        exec.id
      );

      // Give resumeCompensation a tick to park on outcome.settled, then settle as 'cancelled' + 'completed'
      await Bun.sleep(25);
      store.update({ ...exec, state: 'cancelled', rollbackStatus: 'completed' });
      claim.release();

      await expect(resumePromise).resolves.toBeUndefined();
    } finally {
      store.close();
    }
  });

  test('SignalCoordinator.record atomically refuses to resume a parked .sleep() execution even without shouldResume', () => {
    const store = new WorkflowStore();
    try {
      const now = Date.now();
      const exec: Execution = {
        id: 'wf_sleep_atomic_guard',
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
      };
      store.save(exec);

      const outcome = store.recordSignal(exec.id, 'approve', { ok: true });
      expect(outcome.found).toBe(true);
      expect(outcome.resumed).toBe(false);
      expect(store.get(exec.id)?.state).toBe('waiting');
      expect(store.get(exec.id)?.signals).toEqual({ approve: { ok: true } });
    } finally {
      store.close();
    }
  });

  test('MCP describeSignalImpact accurately reports a sleeping execution without claiming it will resume', async () => {
    const now = Date.now();
    const wakeAt = now + 60_000;
    const sleepingExec: Execution = {
      id: 'wf_mcp_sleep_desc',
      workflowName: 'sleep-wf',
      state: 'waiting',
      input: {},
      steps: {
        nap: { status: 'running', startedAt: now, wakeAt },
      },
      currentNodeIndex: 0,
      signals: {},
      createdAt: now,
      updatedAt: now,
    };
    const dir = mkdtempSync(join(tmpdir(), 'bq-wf-mcp-sleep-desc-'));
    const dataPath = join(dir, 'wf.db');
    const store = new WorkflowStore(dataPath);
    try {
      store.save(sleepingExec);
      const db = new WorkflowDb(dataPath);

      const text = await describeSignalImpact(db, {
        executionId: sleepingExec.id,
        event: 'approve',
        payload: { ok: true },
      });
      expect(text).toContain('sleeping until');
      expect(text).toContain('without waking the sleep timer');
      expect(text).not.toContain('parked at a waitFor');
    } finally {
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('SQLite storeMaintenance cleanupExecutions and archiveExecutions include cancelled by default', () => {
    const store = new WorkflowStore();
    try {
      const old = Date.now() - 10_000;
      const base = (id: string): Execution => ({
        id,
        workflowName: 'c-wf',
        state: 'cancelled',
        cancelled: true,
        rollbackStatus: 'completed',
        input: {},
        steps: {},
        currentNodeIndex: 0,
        signals: {},
        createdAt: old,
        updatedAt: old,
      });
      store.save(base('wf_cancel_archive'));
      const db = (store as unknown as { db: Parameters<typeof archiveExecutions>[0] }).db;
      expect(archiveExecutions(db, 1_000)).toBe(1);

      store.save(base('wf_cancel_cleanup'));
      expect(cleanupExecutions(db, 1_000)).toBe(1);
    } finally {
      store.close();
    }
  });

  test('recover() drives owed compensation for a cancelled child adopted by a post-pivot parent', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-wf-cancel-child-repro-'));
    const dataPath = join(dir, 'wf.db');
    const compensated: string[] = [];

    const makeFlows = () => {
      const child = new Workflow('cancelled-child-wf')
        .step('reserve', () => ({ token: 'r1' }), {
          retry: 1,
          compensate: () => {
            compensated.push('reserve');
          },
        })
        .waitFor('never');

      const parent = new Workflow('post-pivot-parent-wf')
        .step('init', () => ({ ok: true }))
        .pivot()
        .subWorkflow('cancelled-child-wf', () => ({}), { timeout: 5_000, pollInterval: 20 });

      return { child, parent };
    };

    // Seed durable state representing a crash right after cancelExecution marked child cancelled
    // (rollbackStatus undefined, needs_rollback = 1) while the post-pivot parent is still running.
    const seedStore = new WorkflowStore(dataPath);
    const now = Date.now();
    try {
      seedStore.save({
        id: 'wf_parent_post_pivot',
        workflowName: 'post-pivot-parent-wf',
        state: 'running',
        committedAt: now,
        input: {},
        steps: {
          init: { status: 'completed', result: { ok: true }, startedAt: now, completedAt: now },
          'sub:cancelled-child-wf': {
            status: 'running',
            childExecutionId: 'wf_child_cancelled_uncomp',
            startedAt: now,
          },
        },
        currentNodeIndex: 2,
        signals: {},
        createdAt: now,
        updatedAt: now,
      });
      seedStore.save({
        id: 'wf_child_cancelled_uncomp',
        workflowName: 'cancelled-child-wf',
        parentExecutionId: 'wf_parent_post_pivot',
        state: 'cancelled',
        cancelled: true,
        failureReason: 'Cancelled before unwind',
        input: {},
        steps: {
          reserve: {
            status: 'completed',
            result: { token: 'r1' },
            compensatable: true,
            startedAt: now,
            completedAt: now,
          },
        },
        currentNodeIndex: 1,
        signals: {},
        createdAt: now,
        updatedAt: now,
      });
    } finally {
      seedStore.close();
    }

    shutdownManager();
    const engine = new Engine({ embedded: true, dataPath, autoStart: false });
    const { child, parent } = makeFlows();
    engine.register(child).register(parent);
    try {
      await engine.ready();
      await engine.recover();

      const settledParent = await engine.waitForCompletion('wf_parent_post_pivot', {
        timeoutMs: 5_000,
        pollIntervalMs: 25,
      });
      expect(settledParent.state).toBe('failed');
      expect(settledParent.rollbackStatus).toBe('not-applicable');

      const settledChild = await engine.getExecutionAsync('wf_child_cancelled_uncomp');
      expect(settledChild?.state).toBe('cancelled');
      expect(settledChild?.rollbackStatus).toBe('completed');
      expect(compensated).toEqual(['reserve']);
    } finally {
      await engine.close(true);
      shutdownManager();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
