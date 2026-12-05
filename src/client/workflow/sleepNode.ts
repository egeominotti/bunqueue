/**
 * Durable `.sleep()` and `.sleepUntil()` node execution.
 *
 * Parks the execution in `state = 'waiting'` with an indexed `wait_deadline_at`
 * and releases the Worker concurrency slot and PostgreSQL lease until the wake
 * time arrives. Survives process restarts (via `recover()`) and Kubernetes pod
 * evictions (via `PostgresWaitSweeper`).
 */

import { clock } from './clock';
import { WaitForSignalError } from './compensator';
import type { WorkflowEmitter } from './emitter';
import { runWorkflowStoreOp, type StoreResult, type WorkflowStoreBackend } from './storeBackend';
import type { Execution, SleepResult, WorkflowNode } from './types';
import type { Workflow } from './workflow';
import { resolveDecision } from './workflowDecisions';

export interface SleepNodeDeps {
  store: WorkflowStoreBackend;
  emitter: WorkflowEmitter | null;
  advance: (exec: Execution, nextIdx: number, wf: Workflow) => Promise<void>;
  scheduleTimeoutCheck: (execId: string, workflowName: string, nodeIdx: number, ms: number) => void;
  updateFn: (exec: Execution) => StoreResult<void>;
  leaseToken?: string;
  onLeaseReleased?: () => void;
  assertActive: () => void;
}

type SleepNode = Extract<WorkflowNode, { type: 'sleep' | 'sleepUntil' }>;

function sleepDecisionKey(idx: number, name: string): string {
  return `sleep:${idx}:${name}`;
}

function normalizeWakeTimestamp(raw: unknown, name: string): number {
  const value = raw instanceof Date ? raw.getTime() : raw;
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new Error(
      `sleepUntil("${name}") must resolve to a valid Date or finite epoch timestamp (got ${String(raw)})`
    );
  }
  return Math.floor(value);
}

export async function runSleepNode(
  deps: SleepNodeDeps,
  exec: Execution,
  node: SleepNode,
  idx: number,
  wf: Workflow,
  buildCtx: (
    exec: Execution
  ) => Parameters<Extract<WorkflowNode, { type: 'sleepUntil' }>['target']>[0]
): Promise<void> {
  deps.assertActive();
  const existing = exec.steps[node.name];
  if (existing?.status === 'completed') {
    await deps.advance(exec, idx + 1, wf);
    return;
  }

  const storeNow = deps.store.now;
  const now = storeNow
    ? await runWorkflowStoreOp('store.now', () => storeNow.call(deps.store))
    : clock().now();
  deps.assertActive();
  if (exec.deadlineAt !== undefined && now >= exec.deadlineAt) {
    throw new Error(`Workflow execution "${exec.id}" timed out after deadline`);
  }

  const startedAt = existing?.startedAt ?? now;
  let wakeAt: number;
  if (node.type === 'sleep') {
    wakeAt = existing?.wakeAt ?? startedAt + node.durationMs;
  } else {
    const resolved = await resolveDecision(
      exec,
      sleepDecisionKey(idx, node.name),
      () => normalizeWakeTimestamp(node.target(buildCtx(exec)), node.name),
      deps.updateFn,
      deps.assertActive
    );
    wakeAt = existing?.wakeAt ?? normalizeWakeTimestamp(resolved, node.name);
  }

  const currentNow =
    node.type === 'sleepUntil'
      ? storeNow
        ? await runWorkflowStoreOp('store.now', () => storeNow.call(deps.store))
        : clock().now()
      : now;
  deps.assertActive();
  if (exec.deadlineAt !== undefined && currentNow >= exec.deadlineAt) {
    throw new Error(`Workflow execution "${exec.id}" timed out after deadline`);
  }

  if (currentNow >= wakeAt) {
    const result: SleepResult = {
      sleptMs: Math.max(0, currentNow - startedAt),
      wakeAt,
    };
    exec.steps[node.name] = {
      status: 'completed',
      compensatable: false,
      startedAt,
      completedAt: currentNow,
      wakeAt,
      result,
    };
    await deps.updateFn(exec);
    deps.assertActive();
    deps.emitter?.emitStep('step:completed', exec.id, exec.workflowName, node.name, { result });
    await deps.advance(exec, idx + 1, wf);
    return;
  }

  const firstPark = existing === undefined;
  exec.steps[node.name] = {
    status: 'running',
    compensatable: false,
    startedAt,
    wakeAt,
  };
  const effectiveDeadline =
    exec.deadlineAt !== undefined && Number.isSafeInteger(exec.deadlineAt)
      ? Math.min(wakeAt, exec.deadlineAt)
      : wakeAt;
  const remaining = Math.max(0, effectiveDeadline - currentNow);

  deps.assertActive();
  const parked = await runWorkflowStoreOp('store.parkForSleep', () =>
    deps.store.parkForSleep(exec.id, {
      nodeIndex: idx,
      steps: exec.steps,
      waitDeadlineAt: Number.isSafeInteger(effectiveDeadline) ? effectiveDeadline : null,
      ...(deps.leaseToken ? { leaseToken: deps.leaseToken } : {}),
    })
  );
  deps.assertActive();
  if (!parked) {
    throw new WaitForSignalError(`__sleep:${node.name}`);
  }
  deps.onLeaseReleased?.();

  exec.state = 'waiting';
  if (firstPark) {
    deps.emitter?.emitStep('step:started', exec.id, exec.workflowName, node.name);
  }
  deps.assertActive();
  deps.scheduleTimeoutCheck(exec.id, exec.workflowName, idx, remaining);
  deps.assertActive();
  deps.emitter?.emitWorkflow('workflow:waiting', exec.id, exec.workflowName, 'waiting');
  throw new WaitForSignalError(`__sleep:${node.name}`);
}
