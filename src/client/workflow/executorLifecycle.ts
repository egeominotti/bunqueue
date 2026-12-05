/** Durable start and signal publication for WorkflowExecutor. */

import type { Queue } from '../queue/queue';
import { clock, type TimerHandle } from './clock';
import type { WorkflowEmitter } from './emitter';
import {
  runWorkflowEnqueueOp,
  toWorkflowStoreBackend,
  type WorkflowStoreLike,
} from './storeBackend';
import type { Execution, RunHandle, StartOptions, StepJobData } from './types';
import type { WorkflowResolver } from './compensationChild';
import type { Workflow } from './workflow';
import { unusableEventName } from './workflow';
import { newExecutionId } from './identity';

interface LifecycleDeps {
  store: WorkflowStoreLike;
  queue: Queue;
  workflows: ReadonlyMap<string, Workflow>;
  resolveWorkflow?: WorkflowResolver;
  emitter: WorkflowEmitter | null;
  timers: Map<string, TimerHandle>;
  enqueue: (exec: Execution) => Promise<void>;
  verifyWorkflow?: (workflowName: string) => Promise<void>;
  assertActive: () => void;
}

function validateStartOptions(options?: StartOptions): {
  executionId?: string;
  idempotencyKey?: string;
  timeoutMs?: number;
} {
  if (!options) return {};
  let executionId: string | undefined;
  if (options.executionId !== undefined) {
    if (
      typeof options.executionId !== 'string' ||
      options.executionId.length === 0 ||
      options.executionId.length > 128 ||
      /\s/.test(options.executionId)
    ) {
      throw new RangeError('StartOptions.executionId must be 1 to 128 non-whitespace characters');
    }
    executionId = options.executionId;
  }
  let idempotencyKey: string | undefined;
  if (options.idempotencyKey !== undefined) {
    if (
      typeof options.idempotencyKey !== 'string' ||
      options.idempotencyKey.trim().length === 0 ||
      options.idempotencyKey.length > 256
    ) {
      throw new RangeError(
        'StartOptions.idempotencyKey must be a non-empty string of at most 256 characters'
      );
    }
    idempotencyKey = options.idempotencyKey;
  }
  let timeoutMs: number | undefined;
  if (options.timeoutMs !== undefined) {
    if (!Number.isFinite(options.timeoutMs) || options.timeoutMs <= 0) {
      throw new RangeError('StartOptions.timeoutMs must be a finite number greater than 0');
    }
    timeoutMs = options.timeoutMs;
  }
  return { executionId, idempotencyKey, timeoutMs };
}

export async function startExecution(
  deps: LifecycleDeps,
  workflowName: string,
  input: unknown,
  parentExecutionId?: string,
  options?: StartOptions
): Promise<RunHandle> {
  deps.assertActive();
  const validated = validateStartOptions(options);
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

  const now = store.now ? await store.now() : clock().now();
  deps.assertActive();
  const id = validated.executionId ?? newExecutionId();
  const deadlineAt = validated.timeoutMs !== undefined ? now + validated.timeoutMs : undefined;
  const exec: Execution = {
    id,
    workflowName,
    state: 'running',
    input,
    steps: {},
    currentNodeIndex: 0,
    signals: {},
    definitionHash: wf.seal(),
    ...(validated.idempotencyKey !== undefined ? { idempotencyKey: validated.idempotencyKey } : {}),
    ...(deadlineAt !== undefined ? { deadlineAt } : {}),
    ...(parentExecutionId ? { parentExecutionId } : {}),
    createdAt: now,
    updatedAt: now,
  };
  deps.assertActive();
  if (validated.idempotencyKey !== undefined) {
    const saved = await store.saveIdempotent(exec);
    deps.assertActive();
    if (saved.deduplicated) {
      return { id: saved.id, workflowName, deduplicated: true };
    }
  } else {
    await store.save(exec);
    deps.assertActive();
  }

  let enqueued = false;
  try {
    deps.emitter?.emitWorkflow('workflow:started', id, workflowName, 'running', { input });
    deps.assertActive();
    await deps.enqueue(exec);
    enqueued = true;
    deps.assertActive();
  } catch (error) {
    // start() cannot return an id when publication fails. Removing the row keeps both
    // top-level starts and sub-workflow starts from creating an unreachable orphan,
    // unless enqueue already published the step for another pod to claim.
    let failure = error;
    try {
      deps.assertActive();
    } catch (closedError) {
      failure = closedError;
    }
    if (!enqueued) {
      try {
        await store.remove(id);
      } catch {
        // If shutdown already closed the store, recovery owns the still-running row.
      }
    }
    throw failure;
  }
  return { id, workflowName };
}

/** Start a child sub-workflow, classifying broker enqueue errors as transient store errors. */
export async function startSubWorkflowExecution(
  deps: LifecycleDeps,
  workflowName: string,
  input: unknown,
  parentExecutionId: string
): Promise<RunHandle> {
  return await startExecution(
    {
      ...deps,
      enqueue: (exec) => runWorkflowEnqueueOp('subWorkflow.enqueue', () => deps.enqueue(exec)),
    },
    workflowName,
    input,
    parentExecutionId
  );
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
    (workflowName, currentNodeIndex, definitionHash) => {
      const wf =
        deps.resolveWorkflow?.({ workflowName, definitionHash }) ??
        deps.workflows.get(workflowName);
      const node = wf?.nodes[currentNodeIndex];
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
