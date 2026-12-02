/** One checkpointed compensation pass. */

import { compensationContext, settle } from './compensationSupport';
import { unwindChild, type ChildUnwind, type WorkflowResolver } from './compensationChild';
import type { WorkflowEmitter } from './emitter';
import { describeError } from './identity';
import { buildContext, findStepDef, runWithTimeout } from './runner';
import {
  isWorkflowExecutionInterrupted,
  type StoreResult,
  type WorkflowStoreBackend,
} from './storeBackend';
import type { Execution, StepRecord } from './types';
import { decideUnwindAction } from './unwindPlan';
import type { Workflow } from './workflow';

export interface UnwindPass {
  exec: Execution;
  wf: Workflow;
  store: WorkflowStoreBackend;
  updateFn: (exec: Execution, releaseLease?: boolean) => StoreResult<void>;
  leaseSignal?: AbortSignal;
  emitter: WorkflowEmitter | null;
  eligible: [string, StepRecord][];
  workflows?: Map<string, Workflow>;
  resolveWorkflow?: WorkflowResolver;
  retryFailed?: boolean;
  assertActive: () => void;
}

export async function unwind(pass: UnwindPass, runChild: ChildUnwind): Promise<void> {
  const {
    exec,
    wf,
    store,
    updateFn,
    emitter,
    eligible,
    workflows,
    resolveWorkflow,
    retryFailed,
    assertActive,
  } = pass;
  const baseCtx = buildContext(exec);
  let haltedAt: string | null = null;
  let writeFailure: unknown;

  assertActive();
  exec.state = 'compensating';
  try {
    const writeRes = updateFn(exec);
    if (writeRes instanceof Promise) await writeRes;
    assertActive();
  } catch (error) {
    if (isWorkflowExecutionInterrupted(error)) throw error;
    // Nothing ran, so park the owed unwind and retain the original store error.
    writeFailure = error;
    haltedAt = '(the compensating transition)';
  }
  if (writeFailure === undefined) {
    emitter?.emitWorkflow('workflow:compensating', exec.id, exec.workflowName, 'compensating');
    assertActive();
  }

  for (const [name, record] of eligible) {
    assertActive();
    if (writeFailure !== undefined) break;

    const action = decideUnwindAction(wf, name, record, haltedAt !== null, retryFailed);
    if (action.kind === 'stop') break;
    if (action.kind === 'skip') continue;
    if (action.kind === 'halt-failed') {
      haltedAt = name;
      continue;
    }
    if (action.kind === 'halt-vanished') {
      haltedAt = name;
      settle(record, 'compensation-failed', action.error);
      emitter?.emitStep('compensation:failed', exec.id, exec.workflowName, name, {
        error: action.error,
      });
      assertActive();
      continue;
    }

    emitter?.emitStep('compensation:started', exec.id, exec.workflowName, name);
    assertActive();
    try {
      if (action.kind === 'unwind-child') {
        await unwindChild({
          parentId: exec.id,
          record,
          store,
          emitter,
          workflows,
          resolveWorkflow,
          runChild,
          retryFailed,
          assertActive,
        });
      } else {
        if (pass.leaseSignal?.aborted) throw pass.leaseSignal.reason;
        const def = findStepDef(wf, name);
        const controller = new AbortController();
        const forwardLeaseAbort = (): void => controller.abort(pass.leaseSignal?.reason);
        pass.leaseSignal?.addEventListener('abort', forwardLeaseAbort, { once: true });
        const context = {
          ...compensationContext(exec, baseCtx, name, record),
          signal: controller.signal,
        };
        try {
          await runWithTimeout(def?.compensate?.(context), action.timeoutMs, controller);
        } finally {
          pass.leaseSignal?.removeEventListener('abort', forwardLeaseAbort);
        }
        if (pass.leaseSignal?.aborted) throw pass.leaseSignal.reason;
      }
      settle(record, 'compensated');
      emitter?.emitStep('compensation:completed', exec.id, exec.workflowName, name);
    } catch (error) {
      if (isWorkflowExecutionInterrupted(error)) throw error;
      const message = describeError(error);
      settle(record, 'compensation-failed', message);
      emitter?.emitStep('compensation:failed', exec.id, exec.workflowName, name, {
        error: message,
      });
      haltedAt = name;
    }

    try {
      await updateFn(exec);
      assertActive();
    } catch (error) {
      if (isWorkflowExecutionInterrupted(error)) throw error;
      // An unpersisted reversal could run twice on recovery; stop immediately.
      writeFailure = error;
      haltedAt = name;
      break;
    }
  }

  if (haltedAt !== null) {
    exec.state = 'compensation-stuck';
    exec.rollbackStatus = 'stuck';
  } else {
    exec.state = exec.cancelled ? 'cancelled' : 'failed';
    exec.rollbackStatus = 'completed';
  }
  try {
    await updateFn(exec, true);
  } catch (error) {
    if (isWorkflowExecutionInterrupted(error)) throw error;
    if (writeFailure === undefined) throw error;
  }
  if (writeFailure !== undefined) throw writeFailure;
}
