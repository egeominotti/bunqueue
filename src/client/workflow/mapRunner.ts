import { clock } from './clock';
import type { WorkflowEmitter } from './emitter';
import { assertWorkflowActive } from './executionFence';
import { describeError } from './identity';
import { buildContext } from './runner';
import {
  isWorkflowExecutionInterrupted,
  isWorkflowStoreTransientError,
  type ExecutionUpdateFn,
} from './storeBackend';
import type { Execution, MapDefinition } from './types';

/** Execute a map node with the same durable lifecycle signals as a regular step. */
export async function executeMap(
  def: MapDefinition,
  exec: Execution,
  emitter: WorkflowEmitter | null,
  updateFn: ExecutionUpdateFn,
  assertActive: () => void = assertWorkflowActive,
  abortSignal?: AbortSignal
): Promise<void> {
  assertActive();
  if (exec.steps[def.name]?.status === 'completed') return;

  const startedAt = clock().now();
  exec.steps[def.name] = { status: 'running', startedAt };
  await updateFn(exec);
  assertActive();
  emitter?.emitStep('step:started', exec.id, exec.workflowName, def.name);
  assertActive();

  let result: unknown;
  try {
    if (abortSignal?.aborted) {
      throw abortSignal.reason ?? new Error(`Map step "${def.name}" aborted`);
    }
    const ctx = buildContext(exec);
    result = await def.transform(abortSignal ? { ...ctx, signal: abortSignal } : ctx);
    if (abortSignal?.aborted && isWorkflowExecutionInterrupted(abortSignal.reason)) {
      throw abortSignal.reason;
    }
    assertActive();
  } catch (error) {
    if (isWorkflowExecutionInterrupted(error) || isWorkflowStoreTransientError(error)) throw error;
    assertActive();
    const failure = error instanceof Error ? error : new Error(describeError(error));
    exec.steps[def.name] = {
      status: 'failed',
      error: describeError(failure),
      startedAt,
      completedAt: clock().now(),
    };
    try {
      await updateFn(exec);
      assertActive();
    } catch (writeError) {
      if (isWorkflowExecutionInterrupted(writeError)) throw writeError;
      // Preserve the transform failure; generic workflow failure handling retries the write.
    }
    emitter?.emitStep('step:failed', exec.id, exec.workflowName, def.name, {
      error: describeError(failure),
    });
    throw failure;
  }

  // A completed transform whose write fails must stay completed in memory. Reclassifying
  // that infrastructure failure as a transform failure would discard a valid result.
  exec.steps[def.name] = {
    status: 'completed',
    result,
    startedAt,
    completedAt: clock().now(),
  };
  await updateFn(exec);
  assertActive();
  emitter?.emitStep('step:completed', exec.id, exec.workflowName, def.name, { result });
}
