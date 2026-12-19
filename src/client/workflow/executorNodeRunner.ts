/**
 * Claimed workflow node execution, step-job lease orchestration, and per-execution
 * local AbortController tracking, split from `executor.ts`.
 */

import { claimKey } from './admission';
import { clock } from './clock';
import { unwindSet } from './compensationSupport';
import { WaitExpiryCompensationError, WaitForSignalError } from './compensator';
import { bindExecutionDefinition } from './definitionGuard';
import type { WorkflowEmitter } from './emitter';
import { executeWorkflowNode } from './executorNodes';
import { describeError } from './identity';
import { isTransientWorkflowPgError } from './postgresConfig';
import {
  isWorkflowExecutionInterrupted,
  isWorkflowStoreTransientError,
  runWorkflowStoreOp,
  type NodeExecutionLease,
  type StoreResult,
  type WorkflowStoreBackend,
} from './storeBackend';
import type { Execution, StepJobData, WorkflowNode } from './types';
import type { Workflow } from './workflow';

const TRANSIENT_STORE_RETRY_MS = 250;

/** Tracks active in-process AbortControllers per execution for local cancel() and force-close. */
export class ExecutionAbortRegistry {
  private readonly byExecution = new Map<string, Set<AbortController>>();

  track(executionId: string, controller: AbortController): void {
    const set = this.byExecution.get(executionId) ?? new Set<AbortController>();
    set.add(controller);
    this.byExecution.set(executionId, set);
  }

  untrack(executionId: string, controller: AbortController): void {
    const set = this.byExecution.get(executionId);
    if (!set) return;
    set.delete(controller);
    if (set.size === 0) this.byExecution.delete(executionId);
  }

  abortExecution(executionId: string, reason: Error): void {
    for (const controller of this.byExecution.get(executionId) ?? []) {
      controller.abort(reason);
    }
  }

  abortAll(): void {
    for (const controllers of this.byExecution.values()) {
      for (const controller of controllers) controller.abort();
    }
    this.byExecution.clear();
  }
}

export interface StepJobRunnerDeps {
  store: WorkflowStoreBackend;
  emitter: WorkflowEmitter | null;
  nodesInFlight: Set<string>;
  aborts: ExecutionAbortRegistry;
  resolveWorkflow: (exec: Execution) => Workflow | undefined;
  isActive: () => boolean;
  assertActive: () => void;
  createNodeDeps: (
    lease: NodeExecutionLease,
    updateFn: (exec: Execution) => StoreResult<void>,
    abortSignal: AbortSignal
  ) => Parameters<typeof executeWorkflowNode>[0];
  compensate: (exec: Execution, wf: Workflow) => Promise<void>;
  scheduleTimeoutCheck: (execId: string, wfName: string, nodeIdx: number, ms: number) => void;
}

/** Claim a step job lease, bridge lease/cancel aborts, execute the node, and release. */
export async function executeWorkflowStepJob(
  deps: StepJobRunnerDeps,
  data: StepJobData
): Promise<unknown> {
  if (!deps.isActive()) return null;
  const claim = claimKey(data.executionId, data.nodeIndex);
  if (deps.nodesInFlight.has(claim)) return null;
  deps.nodesInFlight.add(claim);
  const localAbort = new AbortController();
  deps.aborts.track(data.executionId, localAbort);
  try {
    try {
      await runWorkflowStoreOp('store.ensureReady', () => deps.store.ensureReady());
      if (!deps.isActive() || localAbort.signal.aborted) return null;
      const claimed = await runWorkflowStoreOp('store.acquireNodeClaim', () =>
        deps.store.acquireNodeClaim(data.executionId, data.nodeIndex)
      );
      if (claimed.kind === 'reject') return null;
      const forwardLeaseAbort = (): void => localAbort.abort(claimed.lease.signal?.reason);
      if (claimed.lease.signal?.aborted) forwardLeaseAbort();
      else claimed.lease.signal?.addEventListener('abort', forwardLeaseAbort, { once: true });
      let bodyResult: Awaited<ReturnType<typeof runClaimedWorkflowNode>> | null = null;
      let bodyFailed = false;
      let bodyError: unknown;
      try {
        if (deps.isActive() && !localAbort.signal.aborted) {
          bodyResult = await runClaimedWorkflowNode(
            deps,
            data,
            claimed.exec,
            claimed.lease,
            localAbort.signal
          );
        }
      } catch (err) {
        bodyFailed = true;
        bodyError = err;
      } finally {
        claimed.lease.signal?.removeEventListener('abort', forwardLeaseAbort);
      }
      try {
        await claimed.lease.release();
      } catch (releaseErr) {
        if (!bodyFailed && !isTransientWorkflowPgError(releaseErr)) throw releaseErr;
      }
      if (bodyFailed) throw bodyError;
      return bodyResult;
    } catch (err) {
      if (!deps.isActive() || isWorkflowExecutionInterrupted(err) || localAbort.signal.aborted) {
        return null;
      }
      if (isWorkflowStoreTransientError(err)) {
        deps.scheduleTimeoutCheck(
          data.executionId,
          data.workflowName,
          data.nodeIndex,
          TRANSIENT_STORE_RETRY_MS
        );
        return null;
      }
      throw err;
    }
  } finally {
    deps.aborts.untrack(data.executionId, localAbort);
    deps.nodesInFlight.delete(claim);
  }
}

async function runClaimedWorkflowNode(
  deps: StepJobRunnerDeps,
  data: StepJobData,
  exec: Execution,
  lease: NodeExecutionLease,
  abortSignal: AbortSignal
): Promise<unknown> {
  const wf = deps.resolveWorkflow(exec);
  if (!wf) throw new Error(`Workflow "${exec.workflowName}" not registered`);

  const updateFn = (e: Execution): StoreResult<void> => {
    deps.assertActive();
    if (abortSignal.aborted) throw abortSignal.reason;
    return runWorkflowStoreOp('lease.update', () => lease.update(e));
  };
  await runWorkflowStoreOp('bindExecutionDefinition', () =>
    bindExecutionDefinition(exec, wf, updateFn)
  );
  deps.assertActive();
  if (exec.state === 'waiting') exec.state = 'running';

  const node = wf.nodes[data.nodeIndex] as WorkflowNode | undefined;
  if (!node) {
    deps.assertActive();
    exec.state = 'completed';
    await runWorkflowStoreOp('lease.advanceAndRelease', () => lease.advanceAndRelease(exec));
    deps.emitter?.emitWorkflow('workflow:completed', exec.id, exec.workflowName, 'completed');
    return null;
  }

  try {
    if (exec.deadlineAt !== undefined && node.type !== 'waitFor') {
      const storeNow = deps.store.now;
      const now = storeNow
        ? await runWorkflowStoreOp('store.now', () => storeNow.call(deps.store))
        : clock().now();
      deps.assertActive();
      if (now >= exec.deadlineAt) {
        throw new Error(`Workflow execution "${exec.id}" timed out after deadline`);
      }
    }
    await executeWorkflowNode(
      deps.createNodeDeps(lease, updateFn, abortSignal),
      exec,
      node,
      data.nodeIndex,
      wf
    );
  } catch (err) {
    if (!deps.isActive() || isWorkflowExecutionInterrupted(err) || abortSignal.aborted) {
      return null;
    }
    if (isWorkflowStoreTransientError(err)) {
      if (deps.isActive()) {
        deps.scheduleTimeoutCheck(
          exec.id,
          exec.workflowName,
          data.nodeIndex,
          TRANSIENT_STORE_RETRY_MS
        );
      }
      return null;
    }
    if (err instanceof WaitForSignalError) return null;
    if (err instanceof WaitExpiryCompensationError) throw err.cause;

    deps.assertActive();
    exec.state = 'failed';
    exec.failureReason = describeError(err);
    if (unwindSet(exec, wf).length === 0) exec.rollbackStatus = 'not-applicable';
    try {
      const writeRes = runWorkflowStoreOp('lease.failAndRelease', () => lease.failAndRelease(exec));
      if (writeRes instanceof Promise) await writeRes;
    } catch (writeErr) {
      if (!deps.isActive() || isWorkflowExecutionInterrupted(writeErr)) return null;
      throw writeErr;
    }
    deps.emitter?.emitWorkflow('workflow:failed', exec.id, exec.workflowName, 'failed');
    if (!deps.isActive()) return null;
    if (exec.rollbackStatus === undefined) await deps.compensate(exec, wf);
    throw err;
  }
  return null;
}
