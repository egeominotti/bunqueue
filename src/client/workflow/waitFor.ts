/**
 * waitFor node execution — parking a run for a human/external signal and expiring
 * timed-out gates atomically via the store backend.
 *
 * Split out of the executor because parking has a genuinely concurrent counterpart
 * (`signal()`), so every transition is expressed as an atomic store claim.
 */

import type { Workflow } from './workflow';
import {
  isWorkflowExecutionInterrupted,
  runWorkflowStoreOp,
  type StoreResult,
  type WorkflowStoreBackend,
} from './storeBackend';
import type { WorkflowEmitter } from './emitter';
import type { Execution, WorkflowNode } from './types';
import { WaitExpiryCompensationError, WaitForSignalError } from './compensator';
import { unwindSet } from './compensationSupport';
import { hasSignal } from './storeSignals';
import { clock } from './clock';

export { clearTimers, scheduleTimeoutCheck, type TimerDeps } from './executorQueue';

export interface WaitForDeps {
  store: WorkflowStoreBackend;
  emitter: WorkflowEmitter | null;
  advance: (exec: Execution, nextIdx: number, wf: Workflow) => Promise<void>;
  compensate: (exec: Execution, wf: Workflow) => Promise<void>;
  scheduleTimeoutCheck: (execId: string, workflowName: string, nodeIdx: number, ms: number) => void;
  updateFn: (exec: Execution) => StoreResult<void>;
  leaseToken?: string;
  onLeaseReleased?: () => void;
  assertActive: () => void;
}

/**
 * Execute a `waitFor` node: advance if the signal is already there, fail if the wait
 * has expired, otherwise park the run and throw the sentinel so processStep
 * short-circuits without treating the pause as an error.
 */
export async function runWaitFor(
  deps: WaitForDeps,
  exec: Execution,
  node: Extract<WorkflowNode, { type: 'waitFor' }>,
  idx: number,
  wf: Workflow
): Promise<void> {
  deps.assertActive();
  if (hasSignal(exec.signals, node.event)) {
    await deps.advance(exec, idx + 1, wf);
    return;
  }

  const waitKey = `__waitFor:${node.event}`;
  const storeNow = deps.store.now;
  const now = storeNow
    ? await runWorkflowStoreOp('store.now', () => storeNow.call(deps.store))
    : clock().now();
  deps.assertActive();
  let remaining: number | null = null;
  let waitDeadlineAt: number | null = null;
  let wroteWaitRecord = false;
  if (exec.deadlineAt !== undefined && now >= exec.deadlineAt) {
    const waitingSince =
      (exec.steps[waitKey] as { startedAt?: number } | undefined)?.startedAt ?? now;
    await expireGate(deps, exec, wf, {
      node,
      idx,
      waitingSince,
      now,
      reason: `Workflow execution "${exec.id}" timed out after deadline`,
    });
    return;
  }
  if (node.timeout !== undefined) {
    const existing = exec.steps[waitKey] as { startedAt?: number } | undefined;
    const waitingSince = existing?.startedAt ?? now;
    if (!existing) {
      exec.steps[waitKey] = { status: 'running', startedAt: waitingSince };
      wroteWaitRecord = true;
    }

    const elapsed = now - waitingSince;
    if (!Number.isFinite(elapsed) || elapsed >= node.timeout) {
      const reason = Number.isFinite(elapsed)
        ? undefined
        : `Signal "${node.event}" wait has an invalid start time (${String(waitingSince)}); ` +
          `its ${node.timeout}ms budget cannot be measured`;
      await expireGate(deps, exec, wf, { node, idx, waitingSince, now, reason });
      return;
    }
    remaining = node.timeout - elapsed;
    const computedDeadline = waitingSince + node.timeout;
    waitDeadlineAt = Number.isSafeInteger(computedDeadline) ? computedDeadline : null;
  }
  if (exec.deadlineAt !== undefined && Number.isSafeInteger(exec.deadlineAt)) {
    const execRemaining = Math.max(0, exec.deadlineAt - now);
    remaining = remaining === null ? execRemaining : Math.min(remaining, execRemaining);
    waitDeadlineAt =
      waitDeadlineAt === null ? exec.deadlineAt : Math.min(waitDeadlineAt, exec.deadlineAt);
  }

  // Park transactionally so a signal landing between the check above and the write
  // is never missed.
  deps.assertActive();
  const park = await runWorkflowStoreOp('store.parkForSignal', () =>
    deps.store.parkForSignal(exec.id, node.event, {
      nodeIndex: idx,
      ...(wroteWaitRecord ? { steps: exec.steps } : {}),
      waitDeadlineAt,
      ...(deps.leaseToken ? { leaseToken: deps.leaseToken } : {}),
    })
  );
  deps.assertActive();
  if (park.signalPresent) {
    exec.signals = park.signals;
    await deps.advance(exec, idx + 1, wf);
    return;
  }
  if (!park.parked) {
    throw new WaitForSignalError(node.event);
  }
  deps.onLeaseReleased?.();

  exec.state = 'waiting';
  if (remaining !== null) {
    deps.assertActive();
    deps.scheduleTimeoutCheck(exec.id, exec.workflowName, idx, remaining);
  }
  deps.assertActive();
  deps.emitter?.emitWorkflow('workflow:waiting', exec.id, exec.workflowName, 'waiting');
  throw new WaitForSignalError(node.event);
}

/** The gate whose wait budget is spent. */
interface ExpiredGate {
  node: Extract<WorkflowNode, { type: 'waitFor' }>;
  idx: number;
  waitingSince: number;
  now: number;
  /** Overrides the timeout reason (a budget that cannot be measured). */
  reason?: string;
}

/**
 * Fail a gate whose budget is spent, unless its signal won the race.
 *
 * The signal check and the failing write are ONE atomic claim (`expireWait`):
 * - `expired`: the row is durably `failed` (and any PostgreSQL node lease cleared).
 * - `signalled`: nothing was written; advance immediately.
 * - `moved`: another driver already advanced or finished this run; stand down.
 */
async function expireGate(
  deps: WaitForDeps,
  exec: Execution,
  wf: Workflow,
  gate: ExpiredGate
): Promise<void> {
  const { node, idx, waitingSince } = gate;
  const timeoutReason = gate.reason ?? `Signal "${node.event}" timed out after ${node.timeout}ms`;
  const noEligible = unwindSet(exec, wf).length === 0;
  const failed: Execution = {
    ...exec,
    state: 'failed',
    failureReason: timeoutReason,
    ...(noEligible ? { rollbackStatus: 'not-applicable' as const } : {}),
    steps: {
      ...exec.steps,
      [`__waitFor:${node.event}`]: {
        status: 'failed',
        startedAt: waitingSince,
        completedAt: gate.now,
        error: timeoutReason,
      },
    },
  };
  deps.assertActive();
  const expiry = await runWorkflowStoreOp('store.expireWait', () =>
    deps.store.expireWait(
      failed,
      node.event,
      idx,
      deps.leaseToken ? { leaseToken: deps.leaseToken } : undefined
    )
  );
  deps.assertActive();
  if (expiry.kind === 'moved') throw new WaitForSignalError(node.event);
  if (expiry.kind === 'signalled') {
    deps.assertActive();
    exec.signals = expiry.signals;
    await deps.advance(exec, idx + 1, wf);
    return;
  }

  deps.onLeaseReleased?.();
  exec.state = failed.state;
  exec.steps = failed.steps;
  exec.failureReason = failed.failureReason;
  if (failed.rollbackStatus !== undefined) exec.rollbackStatus = failed.rollbackStatus;
  exec.updatedAt = failed.updatedAt;
  deps.assertActive();
  deps.emitter?.emitSignal('signal:timeout', exec.id, exec.workflowName, node.event);
  // Compensate here, then throw WaitForSignalError so processStep returns null
  // instead of re-failing or re-compensating the already-failed row.
  deps.assertActive();
  if (exec.rollbackStatus === undefined) {
    try {
      await deps.compensate(exec, wf);
    } catch (compErr) {
      if (isWorkflowExecutionInterrupted(compErr)) throw compErr;
      throw new WaitExpiryCompensationError(compErr);
    }
  }
  deps.assertActive();
  deps.emitter?.emitWorkflow('workflow:failed', exec.id, exec.workflowName, 'failed');
  throw new WaitForSignalError(node.event);
}
