/**
 * Row codec shared across PostgreSQL workflow store modules.
 *
 * PostgreSQL returns BIGINT columns as `number | string | bigint` depending on value
 * range and driver settings; every numeric timestamp and cursor is normalized safely.
 */

import { pack, unpack } from './storeCodec';
import type { ExecutionMeta } from './storeExecutionCodec';
import type { Execution, ExecutionState, StepRecord } from './types';

export interface PostgresExecutionRow {
  namespace?: string;
  id: string;
  workflow_name: string;
  state: ExecutionState;
  input: Uint8Array | null;
  steps: Uint8Array | null;
  current_node_index: number | string | bigint;
  resolved_steps: Uint8Array | null;
  signals: Uint8Array | null;
  meta: Uint8Array | null;
  parent_execution_id: string | null;
  wait_deadline_at?: number | string | bigint | null;
  lease_kind?: string | null;
  lease_owner?: string | null;
  lease_token?: string | null;
  lease_node_index?: number | string | bigint | null;
  lease_until?: number | string | bigint | null;
  needs_rollback?: boolean | null;
  idempotency_key?: string | null;
  definition_hash?: string | null;
  created_at: number | string | bigint;
  updated_at: number | string | bigint;
}

export function pgInt(value: number | string | bigint | null | undefined): number | null {
  if (value === null || value === undefined) return null;
  const converted = Number(value);
  if (!Number.isSafeInteger(converted)) {
    throw new Error(`PostgreSQL integer is outside safe range: ${String(value)}`);
  }
  return converted;
}

export function pgRequiredInt(value: number | string | bigint | null | undefined): number {
  const parsed = pgInt(value);
  if (parsed === null) throw new Error('Expected non-null PostgreSQL integer column');
  return parsed;
}

export function packNullable(value: unknown): Uint8Array | null {
  return value !== undefined && value !== null ? pack(value) : null;
}

export function decodePostgresExecution(row: PostgresExecutionRow): Execution {
  const meta = (unpack(row.meta) as ExecutionMeta | null) ?? {};
  const parentExecutionId = meta.parentExecutionId ?? row.parent_execution_id ?? undefined;
  const idempotencyKey = meta.idempotencyKey ?? row.idempotency_key ?? undefined;
  const definitionHash = meta.definitionHash ?? row.definition_hash ?? undefined;
  return {
    id: row.id,
    workflowName: row.workflow_name,
    state: row.state,
    input: unpack(row.input),
    steps: (unpack(row.steps) as Record<string, StepRecord> | null) ?? {},
    currentNodeIndex: pgRequiredInt(row.current_node_index),
    resolvedSteps: row.resolved_steps ? (unpack(row.resolved_steps) as string[]) : undefined,
    signals: (unpack(row.signals) as Record<string, unknown> | null) ?? {},
    createdAt: pgRequiredInt(row.created_at),
    updatedAt: pgRequiredInt(row.updated_at),
    ...meta,
    ...(parentExecutionId !== undefined ? { parentExecutionId } : {}),
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    ...(definitionHash !== undefined ? { definitionHash } : {}),
  };
}
