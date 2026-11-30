/**
 * Recovery logic for orphaned workflow executions after crash/restart
 *
 * Handles three states:
 * - 'running': re-enqueue the step at currentNodeIndex
 * - 'waiting': re-arm timeout timer or resume if signal already arrived
 * - 'compensating': re-run compensation from the beginning (must be idempotent)
 */

import type { Queue } from '../queue/queue';
import type { Workflow } from './workflow';
import { isWorkflowLeaseLost, type WorkflowStoreBackend } from './storeBackend';
import type { WorkflowEmitter } from './emitter';
import type { Execution, RecoverResult, WorkflowNode } from './types';
import { runCompensation, type UnwindOutcome } from './compensator';
import { hasSignal } from './storeSignals';
import { clock, type TimerHandle } from './clock';
import { decideAdmission } from './admission';
import { bindExecutionDefinition } from './definitionGuard';
import { enqueueWorkflowStep } from './executorQueue';
import { parentDrivesChild } from './storeExecutionCodec';

export interface RecoverDeps {
  store: WorkflowStoreBackend;
  queue: Queue;
  workflows: Map<string, Workflow>;
  emitter: WorkflowEmitter | null;
  timeoutTimers: Map<string, TimerHandle>;
  scheduleTimeoutCheck: (id: string, wfName: string, nodeIdx: number, ms: number) => void;
  /**
   * Nodes this engine is executing right now. Recovery consults it for the same reason
   * the `compensating` branch consults the unwind claim: re-enqueueing a node that is
   * already in flight produces a job the admission check will reject, and counting it
   * as a recovery reports work that did not happen. A step running without a bound is
   * the ordinary way to reach this.
   */
  nodesInFlight: ReadonlySet<string>;
  assertActive: () => void;
}

export async function recoverExecutions(deps: RecoverDeps): Promise<RecoverResult> {
  const { store, workflows } = deps;
  deps.assertActive();
  await store.ensureReady();
  deps.assertActive();
  const executions = await store.listRecoverable({ includeOwnedWaits: true });
  deps.assertActive();
  const result: RecoverResult = { running: 0, waiting: 0, compensating: 0, total: 0 };

  for (const snapshot of executions) {
    deps.assertActive();
    const wf = workflows.get(snapshot.workflowName);
    if (!wf) continue;

    // Re-read before driving it. The list above is a single snapshot taken before the
    // loop, and each iteration awaits: driving a parent runs its sub-workflow's unwind
    // and settles the CHILD's records in the store, but this loop still holds the
    // child's pre-unwind copy. Using that copy, every `if (record.compensation)`
    // guard reads an unsettled snapshot and dispatches the same handlers a second
    // time, issuing a duplicate refund and leaving no trace: both rows end `failed`
    // with `rollbackStatus: 'completed'`. The in-flight `inFlight` claim does not
    // help here, because the two unwinds are sequential, not concurrent.
    const exec = await store.get(snapshot.id);
    deps.assertActive();
    if (!exec) continue;
    const node = wf.nodes[exec.currentNodeIndex] as WorkflowNode | undefined;
    const parent =
      exec.parentExecutionId !== undefined ? await store.get(exec.parentExecutionId) : null;
    deps.assertActive();
    if (parent !== null && parentDrivesChild(parent, exec)) continue;
    const owned = parent !== null;
    if (owned && exec.state === 'waiting') {
      // Only the gate belongs to recovery. The parent owns forward execution
      // and unwind, including if the child moved on since the snapshot.
      if (node?.type !== 'waitFor') continue;
      if (
        !hasSignal(exec.signals, node.event) &&
        (node.timeout === undefined || deps.timeoutTimers.has(exec.id))
      )
        continue;
    }
    if (exec.state === 'running') {
      const bound = await bindForRecovery(exec, wf, node, store);
      deps.assertActive();
      if (!bound) continue;
      const admission = decideAdmission(exec, exec.currentNodeIndex, deps.nodesInFlight);
      // Only `already-in-flight` is reachable here: the state is `running` by the
      // branch and the index is the execution's own cursor.
      if (admission.kind === 'run') {
        await enqueueWorkflowStep(deps.queue, exec, deps.assertActive);
        deps.assertActive();
        result.running++;
      }
    } else if (exec.state === 'waiting') {
      const bound = await bindForRecovery(exec, wf, node, store);
      deps.assertActive();
      if (!bound) continue;
      if (await recoverWaiting(exec, node, deps, owned)) {
        deps.assertActive();
        result.waiting++;
      }
    } else if (
      exec.state === 'compensating' ||
      (exec.state === 'failed' && exec.rollbackStatus === undefined)
    ) {
      // `runNode` persists the failure before it starts the unwind. A hard kill in
      // between leaves a terminal-looking row with rollback still owed. Such rows are
      // recoverable until runCompensation writes an explicit rollbackStatus.
      // A lost claim means another driver owns this unwind, so nothing happened here
      // and counting it as a recovery would overstate what recover() did.
      if (await recoverExecutionCompensation(exec.id, wf, deps)) {
        deps.assertActive();
        result.compensating++;
      }
    }
  }

  result.total = result.running + result.waiting + result.compensating;
  return result;
}

export interface CompensationRecoveryDeps {
  store: WorkflowStoreBackend;
  workflows: Map<string, Workflow>;
  emitter: WorkflowEmitter | null;
  assertActive: () => void;
}

export async function recoverExecutionCompensation(
  executionId: string,
  wf: Workflow,
  deps: CompensationRecoveryDeps
): Promise<boolean> {
  while (true) {
    deps.assertActive();
    const exec = await deps.store.get(executionId);
    deps.assertActive();
    if (
      !exec ||
      (exec.state !== 'compensating' &&
        !(exec.state === 'failed' && exec.rollbackStatus === undefined))
    ) {
      return false;
    }
    let outcome: UnwindOutcome;
    try {
      outcome = await runCompensation(exec, wf, deps.store, deps.emitter, deps.workflows, {
        bindDefinition: true,
        assertActive: deps.assertActive,
      });
    } catch (err) {
      if (isWorkflowLeaseLost(err)) {
        // Another pod took over this execution's compensation lease. Stand down
        // for this row without aborting the rest of recover() or stranding a
        // forward parent adopting a compensating child.
        deps.assertActive();
        return false;
      }
      throw err;
    }
    deps.assertActive();
    if (outcome === 'ran') return true;
    if (outcome === 'already-settled') return false;

    // A live unwind owned by this executor or by another live pod is not orphaned.
    // Waiting here would deadlock callers that hold the handler open until recover()
    // returns, and would make a health-time recovery call wait for user code.
    if (outcome.sameOwner || outcome.remoteActive) return false;

    // A force-closed Engine can leave its JavaScript compensation handler alive
    // briefly after its store is closed. A replacement Engine has a different store
    // identity, so it waits for that owner, then re-reads the durable row: it may have
    // finished, or this engine must resume the owed unwind.
    await outcome.settled;
    deps.assertActive();
  }
}

async function bindForRecovery(
  exec: Execution,
  wf: Workflow,
  node: WorkflowNode | undefined,
  store: WorkflowStoreBackend
): Promise<boolean> {
  let changed = false;
  if (exec.state === 'waiting' && node?.type === 'waitFor' && node.timeout !== undefined) {
    const key = `__waitFor:${node.event}`;
    const record = exec.steps[key];
    // Legacy gates have only updatedAt. Persist the original start and any
    // missing definition hash together before either write can move updatedAt.
    if (record?.startedAt === undefined) {
      exec.steps[key] = { ...record, status: 'running', startedAt: exec.updatedAt };
      changed = true;
    }
  }
  bindExecutionDefinition(exec, wf, () => {
    changed = true;
  });
  if (!changed) return true;
  return await store.updateIfUnleased(exec, exec.state, exec.currentNodeIndex);
}

async function wakeWaiting(exec: Execution, deps: RecoverDeps, owned: boolean): Promise<boolean> {
  deps.assertActive();
  if (owned) {
    // Preserve the parked row until publication succeeds. An independent
    // running child cannot be picked up again if its parent is already stuck.
    deps.scheduleTimeoutCheck(exec.id, exec.workflowName, exec.currentNodeIndex, 0);
    return true;
  }
  const woken = await deps.store.wakeWaiting(exec, exec.currentNodeIndex);
  deps.assertActive();
  if (!woken) return false;
  await enqueueWorkflowStep(deps.queue, exec, deps.assertActive);
  deps.assertActive();
  return true;
}

async function recoverWaiting(
  exec: Execution,
  node: WorkflowNode | undefined,
  deps: RecoverDeps,
  owned: boolean
): Promise<boolean> {
  if (node?.type !== 'waitFor') {
    await enqueueWorkflowStep(deps.queue, exec, deps.assertActive);
    deps.assertActive();
    return true;
  }

  // The signal may have been persisted before the crash, or accepted after this
  // engine was recreated but before recover() reached the row. Key presence, not
  // value: a payload-less signal records the key with an `undefined` value.
  if (hasSignal(exec.signals, node.event)) {
    return await wakeWaiting(exec, deps, owned);
  }

  // Re-arm timeout if configured
  if (node.timeout !== undefined) {
    if (deps.timeoutTimers.has(exec.id)) return true;

    const waitKey = `__waitFor:${node.event}`;
    const waitingSince = exec.steps[waitKey]?.startedAt ?? exec.updatedAt;
    const elapsed = clock().now() - waitingSince;
    const remaining = node.timeout - elapsed;

    // A remaining budget that is not a finite number (a corrupted start time) cannot be
    // armed; the node re-runs now and runWaitFor fails the gate cleanly.
    if (!Number.isFinite(remaining) || remaining <= 0) {
      return await wakeWaiting(exec, deps, owned);
    } else {
      deps.assertActive();
      deps.scheduleTimeoutCheck(exec.id, exec.workflowName, exec.currentNodeIndex, remaining);
    }
  }
  return true;
}
