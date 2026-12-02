import type { Execution, ExecutionState, StepRecord } from './types';
import { pack, unpack } from './storeCodec';

export interface ExecutionMeta {
  rollbackStatus?: Execution['rollbackStatus'];
  failureReason?: string;
  committedAt?: number;
  parentExecutionId?: string;
  decisions?: Record<string, unknown>;
  definitionHash?: string;
  idempotencyKey?: string;
  deadlineAt?: number;
  cancelled?: boolean;
}

/** True when a failed or cancelled run still owes saga compensation. */
export function executionNeedsRollback(exec: Pick<Execution, 'state' | 'rollbackStatus'>): boolean {
  return (
    (exec.state === 'failed' || exec.state === 'cancelled') && exec.rollbackStatus === undefined
  );
}

export function packExecutionMeta(exec: Execution): Uint8Array | null {
  const meta: ExecutionMeta = {};
  if (exec.rollbackStatus !== undefined) meta.rollbackStatus = exec.rollbackStatus;
  if (exec.failureReason !== undefined) meta.failureReason = exec.failureReason;
  if (exec.committedAt !== undefined) meta.committedAt = exec.committedAt;
  if (exec.parentExecutionId !== undefined) meta.parentExecutionId = exec.parentExecutionId;
  if (exec.decisions !== undefined) meta.decisions = exec.decisions;
  if (exec.definitionHash !== undefined) meta.definitionHash = exec.definitionHash;
  if (exec.idempotencyKey !== undefined) meta.idempotencyKey = exec.idempotencyKey;
  if (exec.deadlineAt !== undefined) meta.deadlineAt = exec.deadlineAt;
  if (exec.cancelled !== undefined) meta.cancelled = exec.cancelled;
  return Object.keys(meta).length > 0 ? pack(meta) : null;
}

export function decodeExecution(row: Record<string, unknown>): Execution {
  const meta = (unpack(row.meta as Uint8Array | null) as ExecutionMeta | null) ?? {};
  const idempotencyKey =
    meta.idempotencyKey ??
    (typeof row.idempotency_key === 'string' ? row.idempotency_key : undefined);
  const definitionHash =
    meta.definitionHash ??
    (typeof row.definition_hash === 'string' ? row.definition_hash : undefined);
  return {
    id: row.id as string,
    workflowName: row.workflow_name as string,
    state: row.state as ExecutionState,
    input: unpack(row.input as Uint8Array | null),
    steps: (unpack(row.steps as Uint8Array | null) as Record<string, StepRecord> | null) ?? {},
    currentNodeIndex: row.current_node_index as number,
    resolvedSteps: row.resolved_steps
      ? (unpack(row.resolved_steps as Uint8Array | null) as string[])
      : undefined,
    signals: (unpack(row.signals as Uint8Array | null) as Record<string, unknown> | null) ?? {},
    createdAt: row.created_at as number,
    updatedAt: row.updated_at as number,
    ...meta,
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    ...(definitionHash !== undefined ? { definitionHash } : {}),
  };
}

/**
 * Whether an existing parent execution is in a state that drives this child's
 * forward progress or unwind during recovery.
 */
export function parentDrivesChild(parent: Execution | null, child: Execution): boolean {
  if (!parent) return false;
  if (child.state === 'running') return parent.state === 'running';
  if (child.state === 'compensating' || executionNeedsRollback(child)) {
    return (
      parent.state === 'running' ||
      parent.state === 'compensating' ||
      executionNeedsRollback(parent)
    );
  }
  return false;
}
