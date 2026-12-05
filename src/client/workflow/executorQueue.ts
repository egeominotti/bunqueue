/** Durable workflow-node advancement, publication, and timeout re-check timers. */

import { clampTimerDelay } from '../../shared/timers';
import type { Queue } from '../queue/queue';
import { clock, type TimerHandle } from './clock';
import type { WorkflowEmitter } from './emitter';
import {
  isWorkflowExecutionInterrupted,
  runWorkflowStoreOp,
  type NodeExecutionLease,
  type StoreResult,
  type WorkflowStoreBackend,
} from './storeBackend';
import type { SleepNodeDeps } from './sleepNode';
import type { Execution, RunHandle, StepJobData } from './types';
import type { WaitForDeps } from './waitFor';
import type { Workflow } from './workflow';

const TIMEOUT_ENQUEUE_RETRY_MS = 5_000;
const POST_ADVANCE_ENQUEUE_RETRY_MS = 250;

export interface TimerDeps {
  queue: Queue;
  timers: Map<string, TimerHandle>;
  assertActive: () => void;
  isActive: () => boolean;
}

/**
 * Publish one node without a deterministic job ID. The cursor and in-flight guards
 * discard overlapping duplicates, while queue-level dedup could suppress a legitimate
 * re-enqueue after recovery and wedge the execution permanently.
 */
export async function enqueueWorkflowStep(
  queue: Queue,
  exec: Execution,
  assertActive: () => void
): Promise<void> {
  assertActive();
  const jobData: StepJobData = {
    executionId: exec.id,
    workflowName: exec.workflowName,
    nodeIndex: exec.currentNodeIndex,
  };
  await queue.add('wf:step', jobData);
}

export interface AdvanceContext {
  lease: NodeExecutionLease;
  queue: Queue;
  emitter: WorkflowEmitter | null;
  assertActive: () => void;
  scheduleTimeoutCheck?: (execId: string, wfName: string, nodeIdx: number, ms: number) => void;
}

/** Persist the next cursor (or terminal completion), release the node lease, and publish. */
export async function advanceWorkflowExecution(
  exec: Execution,
  nextIdx: number,
  wf: Workflow,
  ctx: AdvanceContext
): Promise<void> {
  ctx.assertActive();
  const prevIdx = exec.currentNodeIndex;
  const prevState = exec.state;
  exec.currentNodeIndex = nextIdx;
  if (nextIdx >= wf.nodes.length) {
    exec.state = 'completed';
    try {
      await runWorkflowStoreOp('lease.advanceAndRelease', () => ctx.lease.advanceAndRelease(exec));
    } catch (err) {
      exec.currentNodeIndex = prevIdx;
      exec.state = prevState;
      throw err;
    }
    ctx.emitter?.emitWorkflow('workflow:completed', exec.id, exec.workflowName, 'completed');
  } else {
    try {
      await runWorkflowStoreOp('lease.advanceAndRelease', () => ctx.lease.advanceAndRelease(exec));
    } catch (err) {
      exec.currentNodeIndex = prevIdx;
      exec.state = prevState;
      throw err;
    }
    try {
      await enqueueWorkflowStep(ctx.queue, exec, ctx.assertActive);
    } catch (err) {
      if (isWorkflowExecutionInterrupted(err)) throw err;
      ctx.scheduleTimeoutCheck?.(
        exec.id,
        exec.workflowName,
        nextIdx,
        POST_ADVANCE_ENQUEUE_RETRY_MS
      );
    }
  }
}

/**
 * Arm the timer that re-enters a parked node once its wait budget elapses.
 * Clamping (`clampTimerDelay`) prevents 32-bit `setTimeout` overflow on long waits.
 */
export function scheduleTimeoutCheck(
  deps: TimerDeps,
  execId: string,
  workflowName: string,
  nodeIdx: number,
  ms: number
): void {
  const arm = (requestedDelay: number): void => {
    deps.assertActive();
    const delay = requestedDelay > 0 ? clampTimerDelay(requestedDelay) : 0;
    const previous = deps.timers.get(execId);
    if (previous) clock().clearTimeout(previous);

    const timer = clock().setTimeout(() => {
      if (!deps.isActive()) {
        if (deps.timers.get(execId) === timer) deps.timers.delete(execId);
        return;
      }
      const jobData: StepJobData = { executionId: execId, workflowName, nodeIndex: nodeIdx };
      const published = (): void => {
        if (deps.timers.get(execId) === timer) deps.timers.delete(execId);
      };
      const failed = (): void => {
        if (deps.timers.get(execId) !== timer) return;
        if (!deps.isActive()) {
          deps.timers.delete(execId);
          return;
        }
        arm(TIMEOUT_ENQUEUE_RETRY_MS);
      };

      try {
        deps.queue
          .add('wf:step', jobData as unknown as Record<string, unknown>)
          .then(published, failed);
      } catch {
        failed();
      }
    }, delay);
    timer.unref?.();
    deps.timers.set(execId, timer);
  };

  arm(ms);
}

/** Cancel every armed wait timer when the engine closes. */
export function clearTimers(timers: Map<string, TimerHandle>): void {
  for (const timer of timers.values()) clock().clearTimeout(timer);
  timers.clear();
}

export interface NodeDepsBuilderInput {
  store: WorkflowStoreBackend;
  queue: Queue;
  emitter: WorkflowEmitter | null;
  lease: NodeExecutionLease;
  updateFn: (exec: Execution) => StoreResult<void>;
  assertActive: () => void;
  start: (name: string, input: unknown, parentId: string) => Promise<RunHandle>;
  compensate: (exec: Execution, wf: Workflow) => Promise<void>;
  recoverChildCompensation: (child: Execution) => Promise<void>;
  scheduleTimeoutCheck: (execId: string, wfName: string, nodeIdx: number, ms: number) => void;
  abortSignal?: AbortSignal;
}

/** Assemble per-node execution dependencies bound to one acquired execution lease. */
export function buildExecutorNodeDeps(input: NodeDepsBuilderInput) {
  const advance = (exec: Execution, nextIdx: number, wf: Workflow) =>
    advanceWorkflowExecution(exec, nextIdx, wf, {
      lease: input.lease,
      queue: input.queue,
      emitter: input.emitter,
      assertActive: input.assertActive,
      scheduleTimeoutCheck: input.scheduleTimeoutCheck,
    });
  const sharedPark = {
    store: input.store,
    emitter: input.emitter,
    advance,
    updateFn: input.updateFn,
    ...(input.lease.token ? { leaseToken: input.lease.token } : {}),
    onLeaseReleased: () => input.lease.markReleased?.(),
    assertActive: input.assertActive,
    scheduleTimeoutCheck: input.scheduleTimeoutCheck,
  };
  const waitFor: WaitForDeps = { ...sharedPark, compensate: input.compensate };
  const sleep: SleepNodeDeps = sharedPark;
  return {
    store: input.store,
    emitter: input.emitter,
    updateFn: input.updateFn,
    advance,
    start: input.start,
    enqueue: (exec: Execution) => enqueueWorkflowStep(input.queue, exec, input.assertActive),
    recoverChildCompensation: input.recoverChildCompensation,
    waitFor,
    sleep,
    abortSignal: input.abortSignal,
    assertActive: input.assertActive,
  };
}
