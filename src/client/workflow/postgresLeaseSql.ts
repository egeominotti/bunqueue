/** Low-level PostgreSQL lease mutation and renewal queries. */

import type { SQL } from 'bun';
import { clock, isRealClock } from './clock';
import { packNullable, pgInt, pgRequiredInt } from './postgresCodec';
import { runWorkflowPgStatement } from './postgresConfig';
import { WorkflowLeaseLostError, type NodeExecutionLease } from './storeBackend';
import { pack } from './storeCodec';
import { executionNeedsRollback, packExecutionMeta } from './storeExecutionCodec';
import type { Execution } from './types';

export async function updateExecutionFenced(
  sql: SQL,
  namespace: string,
  exec: Execution,
  token: string,
  clearLease: boolean
): Promise<void> {
  const stepsBlob = pack(exec.steps);
  const resolvedBlob = packNullable(exec.resolvedSteps);
  const metaBlob = packExecutionMeta(exec);
  const parentId = exec.parentExecutionId ?? null;
  const clearDeadline = exec.state !== 'waiting';
  const needsRollback = executionNeedsRollback(exec);
  const defHash = exec.definitionHash ?? null;

  const updatedAt = await runWorkflowPgStatement(async () => {
    if (isRealClock()) {
      const rows = await sql<Array<{ id: string; updated_at: number | string | bigint }>>`
        UPDATE bunqueue_workflow_executions
        SET state = ${exec.state}, steps = ${stepsBlob}, current_node_index = ${exec.currentNodeIndex},
            resolved_steps = ${resolvedBlob}, meta = ${metaBlob}, parent_execution_id = ${parentId},
            needs_rollback = ${needsRollback}, definition_hash = ${defHash},
            wait_deadline_at = CASE WHEN ${clearDeadline} THEN NULL ELSE wait_deadline_at END,
            lease_kind = CASE WHEN ${clearLease} THEN NULL ELSE lease_kind END,
            lease_owner = CASE WHEN ${clearLease} THEN NULL ELSE lease_owner END,
            lease_token = CASE WHEN ${clearLease} THEN NULL ELSE lease_token END,
            lease_node_index = CASE WHEN ${clearLease} THEN NULL ELSE lease_node_index END,
            lease_until = CASE WHEN ${clearLease} THEN NULL ELSE lease_until END,
            updated_at = FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
        WHERE namespace = ${namespace} AND id = ${exec.id} AND lease_token = ${token}
          AND (lease_kind = 'compensation' OR state IN ('running', 'waiting'))
        RETURNING id, updated_at
      `;
      if (rows.length !== 1) throw new WorkflowLeaseLostError(exec.id);
      return pgRequiredInt(rows[0]!.updated_at);
    }
    const now = clock().now();
    const rows = await sql<Array<{ id: string }>>`
      UPDATE bunqueue_workflow_executions
      SET state = ${exec.state}, steps = ${stepsBlob}, current_node_index = ${exec.currentNodeIndex},
          resolved_steps = ${resolvedBlob}, meta = ${metaBlob}, parent_execution_id = ${parentId},
          needs_rollback = ${needsRollback}, definition_hash = ${defHash},
          wait_deadline_at = CASE WHEN ${clearDeadline} THEN NULL ELSE wait_deadline_at END,
          lease_kind = CASE WHEN ${clearLease} THEN NULL ELSE lease_kind END,
          lease_owner = CASE WHEN ${clearLease} THEN NULL ELSE lease_owner END,
          lease_token = CASE WHEN ${clearLease} THEN NULL ELSE lease_token END,
          lease_node_index = CASE WHEN ${clearLease} THEN NULL ELSE lease_node_index END,
          lease_until = CASE WHEN ${clearLease} THEN NULL ELSE lease_until END,
          updated_at = ${now}
      WHERE namespace = ${namespace} AND id = ${exec.id} AND lease_token = ${token}
        AND (lease_kind = 'compensation' OR state IN ('running', 'waiting'))
      RETURNING id
    `;
    if (rows.length !== 1) throw new WorkflowLeaseLostError(exec.id);
    return now;
  });
  exec.updatedAt = updatedAt;
}

/**
 * Mark an execution failed after its node lease was already released by advance(),
 * succeeding only while no other pod has claimed the newly advanced cursor.
 */
export async function failReleasedExecution(
  sql: SQL,
  namespace: string,
  exec: Execution,
  expectedUpdatedAt: number
): Promise<void> {
  const stepsBlob = pack(exec.steps);
  const resolvedBlob = packNullable(exec.resolvedSteps);
  const metaBlob = packExecutionMeta(exec);
  const parentId = exec.parentExecutionId ?? null;
  const needsRollback = executionNeedsRollback(exec);
  const defHash = exec.definitionHash ?? null;

  const updatedAt = await runWorkflowPgStatement(async () => {
    if (isRealClock()) {
      const rows = await sql<Array<{ id: string; updated_at: number | string | bigint }>>`
        UPDATE bunqueue_workflow_executions
        SET state = ${exec.state}, steps = ${stepsBlob}, current_node_index = ${exec.currentNodeIndex},
            resolved_steps = ${resolvedBlob}, meta = ${metaBlob}, parent_execution_id = ${parentId},
            needs_rollback = ${needsRollback}, definition_hash = ${defHash},
            wait_deadline_at = NULL, lease_kind = NULL, lease_owner = NULL,
            lease_token = NULL, lease_node_index = NULL, lease_until = NULL,
            updated_at = FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
        WHERE namespace = ${namespace} AND id = ${exec.id} AND state = 'running'
          AND current_node_index = ${exec.currentNodeIndex}
          AND lease_token IS NULL AND updated_at = ${expectedUpdatedAt}
        RETURNING id, updated_at
      `;
      if (rows.length !== 1) throw new WorkflowLeaseLostError(exec.id);
      return pgRequiredInt(rows[0]!.updated_at);
    }
    const now = clock().now();
    const rows = await sql<Array<{ id: string }>>`
      UPDATE bunqueue_workflow_executions
      SET state = ${exec.state}, steps = ${stepsBlob}, current_node_index = ${exec.currentNodeIndex},
          resolved_steps = ${resolvedBlob}, meta = ${metaBlob}, parent_execution_id = ${parentId},
          needs_rollback = ${needsRollback}, definition_hash = ${defHash},
          wait_deadline_at = NULL, lease_kind = NULL, lease_owner = NULL,
          lease_token = NULL, lease_node_index = NULL, lease_until = NULL,
          updated_at = ${now}
      WHERE namespace = ${namespace} AND id = ${exec.id} AND state = 'running'
        AND current_node_index = ${exec.currentNodeIndex}
        AND lease_token IS NULL AND updated_at = ${expectedUpdatedAt}
      RETURNING id
    `;
    if (rows.length !== 1) throw new WorkflowLeaseLostError(exec.id);
    return now;
  });
  exec.updatedAt = updatedAt;
}

export async function readLeaseActive(
  sql: SQL,
  namespace: string,
  executionId: string
): Promise<{ exists: boolean; active: boolean }> {
  if (isRealClock()) {
    const [row] = await sql<Array<{ active: boolean }>>`
      SELECT (
        lease_until IS NOT NULL
        AND lease_until > FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
      ) AS active
      FROM bunqueue_workflow_executions
      WHERE namespace = ${namespace} AND id = ${executionId}
    `;
    return row ? { exists: true, active: Boolean(row.active) } : { exists: false, active: false };
  }
  const [row] = await sql<Array<{ lease_until: number | string | bigint | null }>>`
    SELECT lease_until
    FROM bunqueue_workflow_executions
    WHERE namespace = ${namespace} AND id = ${executionId}
  `;
  if (!row) return { exists: false, active: false };
  const until = pgInt(row.lease_until);
  return { exists: true, active: until !== null && until > clock().now() };
}

export interface PostgresNodeLeaseDeps {
  sql: SQL;
  namespace: string;
  executionId: string;
  token: string;
  startRenewal: (isReleased: () => boolean, onLeaseLost: () => void) => () => void;
  releaseToken: () => Promise<void>;
}

/** Per-node lease with serialized fenced writes and immediate abort on lease loss. */
export function createPostgresNodeLease(deps: PostgresNodeLeaseDeps): NodeExecutionLease {
  const { sql, namespace, executionId, token } = deps;
  let released = false;
  let dbLeaseCleared = false;
  let advancedUpdatedAt: number | null = null;
  let writeTail: Promise<void> = Promise.resolve();
  const leaseAbort = new AbortController();

  let stopHeartbeat: () => void = () => undefined;

  const finalizeReleased = (): void => {
    if (released) return;
    released = true;
    stopHeartbeat();
  };

  const handleLeaseLost = (): void => {
    finalizeReleased();
    if (!leaseAbort.signal.aborted) {
      leaseAbort.abort(new WorkflowLeaseLostError(executionId));
    }
  };

  stopHeartbeat = deps.startRenewal(() => released, handleLeaseLost);

  const enqueueWrite = (op: () => Promise<void>): Promise<void> => {
    const run = writeTail.then(op, op);
    writeTail = run.then(
      () => undefined,
      () => undefined
    );
    return run;
  };

  return {
    token,
    signal: leaseAbort.signal,
    update: (exec: Execution) =>
      enqueueWrite(async () => {
        if (released) throw new WorkflowLeaseLostError(executionId);
        try {
          await updateExecutionFenced(sql, namespace, exec, token, false);
        } catch (err) {
          if (err instanceof WorkflowLeaseLostError) handleLeaseLost();
          throw err;
        }
      }),
    advanceAndRelease: (exec: Execution) =>
      enqueueWrite(async () => {
        if (released) throw new WorkflowLeaseLostError(executionId);
        try {
          await updateExecutionFenced(sql, namespace, exec, token, true);
          advancedUpdatedAt = exec.updatedAt;
          dbLeaseCleared = true;
          finalizeReleased();
        } catch (err) {
          if (err instanceof WorkflowLeaseLostError) handleLeaseLost();
          throw err;
        }
      }),
    failAndRelease: (exec: Execution) =>
      enqueueWrite(async () => {
        if (!released) {
          try {
            await updateExecutionFenced(sql, namespace, exec, token, true);
            dbLeaseCleared = true;
            finalizeReleased();
            return;
          } catch (err) {
            if (err instanceof WorkflowLeaseLostError) handleLeaseLost();
            throw err;
          }
        }
        if (leaseAbort.signal.aborted || advancedUpdatedAt === null) {
          throw new WorkflowLeaseLostError(executionId);
        }
        await failReleasedExecution(sql, namespace, exec, advancedUpdatedAt);
      }),
    markReleased: () => {
      dbLeaseCleared = true;
      finalizeReleased();
    },
    release: () =>
      enqueueWrite(async () => {
        finalizeReleased();
        if (dbLeaseCleared) return;
        try {
          await deps.releaseToken();
        } finally {
          dbLeaseCleared = true;
        }
      }),
  };
}

export async function renewLeaseToken(
  sql: SQL,
  namespace: string,
  executionId: string,
  token: string,
  leaseDurationMs: number
): Promise<boolean> {
  const rows = isRealClock()
    ? await sql<Array<{ id: string }>>`
        UPDATE bunqueue_workflow_executions
        SET lease_until = FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT + ${leaseDurationMs}
        WHERE namespace = ${namespace} AND id = ${executionId} AND lease_token = ${token}
          AND (lease_kind = 'compensation' OR state IN ('running', 'waiting'))
        RETURNING id
      `
    : await sql<Array<{ id: string }>>`
        UPDATE bunqueue_workflow_executions
        SET lease_until = ${clock().now() + leaseDurationMs}
        WHERE namespace = ${namespace} AND id = ${executionId} AND lease_token = ${token}
          AND (lease_kind = 'compensation' OR state IN ('running', 'waiting'))
        RETURNING id
      `;
  return rows.length === 1;
}

export async function clearLeaseToken(
  sql: SQL,
  namespace: string,
  executionId: string,
  token: string
): Promise<void> {
  await sql`
    UPDATE bunqueue_workflow_executions
    SET lease_kind = NULL, lease_owner = NULL, lease_token = NULL,
        lease_node_index = NULL, lease_until = NULL
    WHERE namespace = ${namespace} AND id = ${executionId} AND lease_token = ${token}
  `;
}
