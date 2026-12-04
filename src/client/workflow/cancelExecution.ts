/**
 * Execution cancellation orchestration across SQLite and PostgreSQL backends.
 *
 * Atomically transitions a live (`running` / `waiting`) execution to `cancelled`,
 * preserves any active PostgreSQL node lease until the remote pod fails renewal/write
 * and unwinds, aborts local in-flight step signals, and runs saga compensation by default.
 */

import { clock, type TimerHandle } from './clock';
import { unwindSet } from './compensationSupport';
import type { UnwindOutcome } from './compensator';
import type { WorkflowEmitter } from './emitter';
import {
  isWorkflowExecutionInterrupted,
  WorkflowExecutionCancelledError,
  type WorkflowStoreBackend,
} from './storeBackend';
import type { CancelOptions, CancelResult, Execution } from './types';
import type { Workflow } from './workflow';

export interface CancelDeps {
  store: WorkflowStoreBackend;
  emitter: WorkflowEmitter | null;
  timers: Map<string, TimerHandle>;
  resolveWorkflow: (exec: Execution) => Workflow | undefined;
  abortLocalExecution: (executionId: string, reason: Error) => void;
  compensate: (exec: Execution, wf: Workflow) => Promise<UnwindOutcome | void>;
  assertActive: () => void;
}

export async function cancelWorkflowExecution(
  deps: CancelDeps,
  executionId: string,
  options: CancelOptions = {}
): Promise<CancelResult> {
  deps.assertActive();
  await deps.store.ensureReady();
  deps.assertActive();

  const reason = options.reason ?? 'Cancelled by caller';
  const shouldCompensate = options.compensate ?? true;

  const outcome = await deps.store.cancelExecution(executionId, reason, (exec) => {
    if (!shouldCompensate) return false;
    const wf = deps.resolveWorkflow(exec);
    if (!wf) return false;
    return unwindSet(exec, wf).length > 0;
  });
  deps.assertActive();

  if (!outcome.found) {
    throw new Error(`Execution "${executionId}" not found`);
  }
  if (!outcome.cancelled || !outcome.exec) {
    return { cancelled: false, state: outcome.state };
  }

  const timer = deps.timers.get(executionId);
  if (timer) {
    clock().clearTimeout(timer);
    deps.timers.delete(executionId);
  }
  deps.abortLocalExecution(executionId, new WorkflowExecutionCancelledError(executionId, reason));
  deps.emitter?.emitWorkflow(
    'workflow:cancelled',
    executionId,
    outcome.exec.workflowName,
    'cancelled'
  );

  if (outcome.willCompensate) {
    const wf = deps.resolveWorkflow(outcome.exec);
    if (wf) {
      try {
        const unwind = await deps.compensate(outcome.exec, wf);
        if (
          unwind &&
          typeof unwind === 'object' &&
          unwind.kind === 'claim-lost' &&
          unwind.remoteActive
        ) {
          await unwind.settled;
          deps.assertActive();
          await deps.compensate(outcome.exec, wf);
        }
      } catch (err) {
        if (!isWorkflowExecutionInterrupted(err)) throw err;
      }
    }
    const latest = await deps.store.get(executionId);
    return { cancelled: true, state: latest?.state ?? outcome.exec.state };
  }

  return { cancelled: true, state: 'cancelled' };
}
