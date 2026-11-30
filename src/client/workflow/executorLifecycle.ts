/** Durable start and signal publication for WorkflowExecutor. */

import type { Queue } from '../queue/queue';
import { clock, type TimerHandle } from './clock';
import type { WorkflowEmitter } from './emitter';
import { toWorkflowStoreBackend, type WorkflowStoreLike } from './storeBackend';
import type { Execution, RunHandle, StepJobData } from './types';
import type { Workflow } from './workflow';
import { unusableEventName } from './workflow';
import { newExecutionId } from './identity';

interface LifecycleDeps {
  store: WorkflowStoreLike;
  queue: Queue;
  workflows: ReadonlyMap<string, Workflow>;
  emitter: WorkflowEmitter | null;
  timers: Map<string, TimerHandle>;
  enqueue: (exec: Execution) => Promise<void>;
  verifyWorkflow?: (workflowName: string) => Promise<void>;
  assertActive: () => void;
}

export async function startExecution(
  deps: LifecycleDeps,
  workflowName: string,
  input: unknown,
  parentExecutionId?: string
): Promise<RunHandle> {
  deps.assertActive();
  const store = toWorkflowStoreBackend(deps.store);
  const wf = deps.workflows.get(workflowName);
  if (!wf) throw new Error(`Workflow "${workflowName}" not registered`);
  if (wf.nodes.length === 0) throw new Error(`Workflow "${workflowName}" has no steps`);
  await store.ensureReady();
  deps.assertActive();
  if (deps.verifyWorkflow) {
    await deps.verifyWorkflow(workflowName);
    deps.assertActive();
  }

  const now = clock().now();
  const id = newExecutionId();
  const exec: Execution = {
    id,
    workflowName,
    state: 'running',
    input,
    steps: {},
    currentNodeIndex: 0,
    signals: {},
    definitionHash: wf.seal(),
    ...(parentExecutionId ? { parentExecutionId } : {}),
    createdAt: now,
    updatedAt: now,
  };
  deps.assertActive();
  await store.save(exec);
  deps.assertActive();

  try {
    deps.emitter?.emitWorkflow('workflow:started', id, workflowName, 'running', { input });
    deps.assertActive();
    await deps.enqueue(exec);
    deps.assertActive();
  } catch (error) {
    // start() cannot return an id when publication fails. Removing the row keeps both
    // top-level starts and sub-workflow starts from creating an unreachable orphan.
    let failure = error;
    try {
      deps.assertActive();
    } catch (closedError) {
      failure = closedError;
    }
    try {
      await store.remove(id);
    } catch {
      // If shutdown already closed the store, recovery owns the still-running row.
    }
    throw failure;
  }
  return { id, workflowName };
}

export async function signalExecution(
  deps: LifecycleDeps,
  executionId: string,
  event: string,
  payload: unknown
): Promise<void> {
  deps.assertActive();
  const store = toWorkflowStoreBackend(deps.store);
  const bad = unusableEventName(event);
  if (bad) throw new Error(`Cannot signal an event ${bad}`);
  await store.ensureReady();
  deps.assertActive();

  // recordSignal owns the read/check/write transaction. In particular it rejects a
  // duplicate key before writing, so concurrent deliveries are first-writer-wins.
  const outcome = await store.recordSignal(
    executionId,
    event,
    payload,
    (workflowName, currentNodeIndex) => {
      const node = deps.workflows.get(workflowName)?.nodes[currentNodeIndex];
      return !node || (node.type === 'waitFor' && node.event === event);
    }
  );
  deps.assertActive();
  if (!outcome.found) throw new Error(`Execution "${executionId}" not found`);

  deps.emitter?.emitSignal('signal:received', executionId, outcome.workflowName, event, payload);
  if (!outcome.resumed) return;

  try {
    deps.assertActive();
    const timer = deps.timers.get(executionId);
    await deps.queue.add('wf:step', {
      executionId,
      workflowName: outcome.workflowName,
      nodeIndex: outcome.currentNodeIndex,
    } satisfies StepJobData);
    if (timer && deps.timers.get(executionId) === timer) {
      clock().clearTimeout(timer);
      deps.timers.delete(executionId);
    }
    deps.assertActive();
  } catch (error) {
    // Preserve the accepted payload but release the publication claim. Recovery sees
    // a waiting execution with its signal present and republishes the same node.
    let failure = error;
    try {
      deps.assertActive();
    } catch (closedError) {
      failure = closedError;
    }
    try {
      await store.restoreSignalWait(executionId, event, outcome.currentNodeIndex);
    } catch {
      // A closed store leaves a recoverable running row with its signal preserved.
    }
    throw failure;
  }
}
