/**
 * Write mutations for PostgreSQL workflow executions (insert, idempotent insert,
 * and plain updates). Kept separate from `postgresStore.ts` so the store stays a
 * focused facade under the 300-line module limit.
 */

import type { SQL } from 'bun';
import { isLive } from './admission';
import { clock, isRealClock } from './clock';
import { resolvePgRowNow } from './postgresClock';
import {
  decodePostgresExecution,
  packNullable,
  pgInt,
  pgRequiredInt,
  type PostgresExecutionRow,
} from './postgresCodec';
import { runWorkflowPgTx } from './postgresConfig';
import { archivedPostgresExecutionCount } from './postgresMaintenance';
import { pack } from './storeCodec';
import type { StoreCancelOutcome } from './storeControls';
import { executionNeedsRollback, packExecutionMeta } from './storeExecutionCodec';
import type { Execution, ExecutionState, WorkflowEngineStats } from './types';

function assertFreshExecution(exec: Execution): void {
  if (Object.keys(exec.signals).length > 0) {
    throw new Error(
      'WorkflowStore.save() is for new executions only; it would overwrite delivered signals. Use update().'
    );
  }
}

export async function savePostgresExecution(
  sql: SQL,
  namespace: string,
  exec: Execution
): Promise<void> {
  assertFreshExecution(exec);
  await sql`
    INSERT INTO bunqueue_workflow_executions (
      namespace, id, workflow_name, state, input, steps, current_node_index,
      resolved_steps, signals, meta, parent_execution_id, needs_rollback,
      idempotency_key, definition_hash, created_at, updated_at
    ) VALUES (
      ${namespace}, ${exec.id}, ${exec.workflowName}, ${exec.state},
      ${pack(exec.input)}, ${pack(exec.steps)}, ${exec.currentNodeIndex},
      ${packNullable(exec.resolvedSteps)}, ${pack(exec.signals)}, ${packExecutionMeta(exec)},
      ${exec.parentExecutionId ?? null}, ${executionNeedsRollback(exec)},
      ${exec.idempotencyKey ?? null}, ${exec.definitionHash ?? null},
      ${exec.createdAt}, ${exec.updatedAt}
    )
  `;
}

/**
 * Atomically insert a new execution carrying `idempotencyKey`, or return the existing
 * execution ID when another pod already created `(namespace, workflowName, idempotencyKey)`.
 */
export async function saveIdempotentPostgresExecution(
  sql: SQL,
  namespace: string,
  exec: Execution
): Promise<{ id: string; deduplicated: boolean }> {
  assertFreshExecution(exec);
  const key = exec.idempotencyKey;
  if (!key) {
    await savePostgresExecution(sql, namespace, exec);
    return { id: exec.id, deduplicated: false };
  }
  return await runWorkflowPgTx(sql, async (tx) => {
    const inserted = await tx<Array<{ id: string }>>`
      INSERT INTO bunqueue_workflow_executions (
        namespace, id, workflow_name, state, input, steps, current_node_index,
        resolved_steps, signals, meta, parent_execution_id, needs_rollback,
        idempotency_key, definition_hash, created_at, updated_at
      ) VALUES (
        ${namespace}, ${exec.id}, ${exec.workflowName}, ${exec.state},
        ${pack(exec.input)}, ${pack(exec.steps)}, ${exec.currentNodeIndex},
        ${packNullable(exec.resolvedSteps)}, ${pack(exec.signals)}, ${packExecutionMeta(exec)},
        ${exec.parentExecutionId ?? null}, ${executionNeedsRollback(exec)},
        ${key}, ${exec.definitionHash ?? null}, ${exec.createdAt}, ${exec.updatedAt}
      )
      ON CONFLICT (namespace, workflow_name, idempotency_key)
      WHERE idempotency_key IS NOT NULL
      DO NOTHING
      RETURNING id
    `;
    if (inserted.length === 1) {
      return { id: inserted[0]!.id, deduplicated: false };
    }
    const [existing] = await tx<Array<{ id: string }>>`
      SELECT id
      FROM bunqueue_workflow_executions
      WHERE namespace = ${namespace}
        AND workflow_name = ${exec.workflowName}
        AND idempotency_key = ${key}
      LIMIT 1
    `;
    if (!existing) {
      throw new Error(
        `Idempotent start conflict for "${exec.workflowName}" key "${key}" but existing row vanished`
      );
    }
    return { id: existing.id, deduplicated: true };
  });
}

export async function updatePostgresExecution(
  sql: SQL,
  namespace: string,
  exec: Execution
): Promise<void> {
  const clearDeadline = exec.state !== 'waiting';
  const stepsBlob = pack(exec.steps);
  const resolvedBlob = packNullable(exec.resolvedSteps);
  const metaBlob = packExecutionMeta(exec);
  const parentId = exec.parentExecutionId ?? null;
  const needsRollback = executionNeedsRollback(exec);
  const defHash = exec.definitionHash ?? null;

  if (isRealClock()) {
    const rows = await sql<Array<{ id: string; updated_at: number | string | bigint }>>`
      UPDATE bunqueue_workflow_executions
      SET state = ${exec.state}, steps = ${stepsBlob}, current_node_index = ${exec.currentNodeIndex},
          resolved_steps = ${resolvedBlob}, meta = ${metaBlob}, parent_execution_id = ${parentId},
          needs_rollback = ${needsRollback}, definition_hash = ${defHash},
          wait_deadline_at = CASE WHEN ${clearDeadline} THEN NULL ELSE wait_deadline_at END,
          updated_at = FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
      WHERE namespace = ${namespace} AND id = ${exec.id}
      RETURNING id, updated_at
    `;
    if (rows.length === 1) exec.updatedAt = pgRequiredInt(rows[0]!.updated_at);
    return;
  }

  exec.updatedAt = clock().now();
  await sql`
    UPDATE bunqueue_workflow_executions
    SET state = ${exec.state}, steps = ${stepsBlob}, current_node_index = ${exec.currentNodeIndex},
        resolved_steps = ${resolvedBlob}, meta = ${metaBlob}, parent_execution_id = ${parentId},
        needs_rollback = ${needsRollback}, definition_hash = ${defHash},
        wait_deadline_at = CASE WHEN ${clearDeadline} THEN NULL ELSE wait_deadline_at END,
        updated_at = ${exec.updatedAt}
    WHERE namespace = ${namespace} AND id = ${exec.id}
  `;
}

/**
 * Atomically cancel a live PostgreSQL workflow execution, preserving an active node
 * lease until the remote pod fails renewal/write and unwinds (and clearing idle/expired leases).
 */
export async function cancelPostgresExecution(
  sql: SQL,
  namespace: string,
  id: string,
  reason: string,
  willCompensateFn: (exec: Execution) => boolean
): Promise<StoreCancelOutcome> {
  return await runWorkflowPgTx(sql, async (tx) => {
    const [row] = await tx<Array<PostgresExecutionRow & { __now_ms?: number | string | bigint }>>`
      WITH locked AS MATERIALIZED (
        SELECT *
        FROM bunqueue_workflow_executions
        WHERE namespace = ${namespace} AND id = ${id}
        FOR UPDATE
      )
      SELECT locked.*, FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS __now_ms
      FROM locked
    `;
    if (!row) return { found: false, cancelled: false, state: 'failed', willCompensate: false };
    const exec = decodePostgresExecution(row);
    if (!isLive(exec.state)) {
      return { found: true, cancelled: false, state: exec.state, willCompensate: false };
    }
    const willCompensate = willCompensateFn(exec);
    const now = resolvePgRowNow(row);
    const currentUntil = pgInt(row.lease_until);
    const hasActiveNodeLease =
      row.lease_kind === 'node' && currentUntil !== null && currentUntil > now;
    exec.state = 'cancelled';
    exec.cancelled = true;
    exec.failureReason = reason;
    exec.rollbackStatus = willCompensate ? undefined : 'not-applicable';
    exec.updatedAt = now;
    if (hasActiveNodeLease) {
      // Preserve active node lease until the remote pod fails renewal/write and unwinds.
      await tx`
        UPDATE bunqueue_workflow_executions
        SET state = 'cancelled', meta = ${packExecutionMeta(exec)},
            needs_rollback = ${willCompensate}, wait_deadline_at = NULL,
            updated_at = ${exec.updatedAt}
        WHERE namespace = ${namespace} AND id = ${id}
      `;
    } else {
      await tx`
        UPDATE bunqueue_workflow_executions
        SET state = 'cancelled', meta = ${packExecutionMeta(exec)},
            needs_rollback = ${willCompensate}, wait_deadline_at = NULL,
            lease_kind = NULL, lease_owner = NULL, lease_token = NULL,
            lease_node_index = NULL, lease_until = NULL, updated_at = ${exec.updatedAt}
        WHERE namespace = ${namespace} AND id = ${id}
      `;
    }
    return { found: true, cancelled: true, state: 'cancelled', willCompensate, exec };
  });
}

export async function getPostgresWorkflowStats(
  sql: SQL,
  namespace: string,
  workflowName?: string
): Promise<WorkflowEngineStats> {
  const rows =
    workflowName !== undefined
      ? await sql<
          Array<{ state: ExecutionState; needs_rollback: boolean; cnt: number | string | bigint }>
        >`
          SELECT state, needs_rollback, COUNT(*) AS cnt
          FROM bunqueue_workflow_executions
          WHERE namespace = ${namespace} AND workflow_name = ${workflowName}
          GROUP BY state, needs_rollback
        `
      : await sql<
          Array<{ state: ExecutionState; needs_rollback: boolean; cnt: number | string | bigint }>
        >`
          SELECT state, needs_rollback, COUNT(*) AS cnt
          FROM bunqueue_workflow_executions
          WHERE namespace = ${namespace}
          GROUP BY state, needs_rollback
        `;

  let archived: number;
  if (workflowName !== undefined) {
    const [archRow] = await sql<Array<{ cnt: number | string | bigint }>>`
      SELECT COUNT(*) AS cnt
      FROM bunqueue_workflow_executions_archive
      WHERE namespace = ${namespace} AND workflow_name = ${workflowName}
    `;
    archived = pgRequiredInt(archRow?.cnt ?? 0);
  } else {
    archived = await archivedPostgresExecutionCount(sql, namespace);
  }

  const stats: WorkflowEngineStats = {
    running: 0,
    waiting: 0,
    completed: 0,
    failed: 0,
    cancelled: 0,
    compensating: 0,
    compensationStuck: 0,
    needsRollback: 0,
    archived,
    total: 0,
  };

  for (const row of rows) {
    const count = pgRequiredInt(row.cnt);
    stats.total += count;
    if (row.needs_rollback) stats.needsRollback += count;
    switch (row.state) {
      case 'running':
        stats.running += count;
        break;
      case 'waiting':
        stats.waiting += count;
        break;
      case 'completed':
        stats.completed += count;
        break;
      case 'failed':
        stats.failed += count;
        break;
      case 'cancelled':
        stats.cancelled += count;
        break;
      case 'compensating':
        stats.compensating += count;
        break;
      case 'compensation-stuck':
        stats.compensationStuck += count;
        break;
    }
  }
  return stats;
}

export async function pingPostgresWorkflowStore(sql: SQL): Promise<void> {
  const [row] = await sql<Array<{ writable: boolean }>>`
    SELECT (NOT pg_is_in_recovery() AND current_setting('transaction_read_only') <> 'on') AS writable
  `;
  if (!row?.writable) {
    throw new Error('PostgreSQL workflow store is read-only (standby or read-only session)');
  }
}
