/** Low-level PostgreSQL lease mutation and renewal queries. */

import type { SQL } from 'bun';
import { clock } from './clock';
import { packNullable, pgInt } from './postgresCodec';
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
  exec.updatedAt = clock().now();
  const stepsBlob = pack(exec.steps);
  const resolvedBlob = packNullable(exec.resolvedSteps);
  const metaBlob = packExecutionMeta(exec);
  const parentId = exec.parentExecutionId ?? null;
  const clearDeadline = exec.state !== 'waiting';
  const needsRollback = executionNeedsRollback(exec);
  const defHash = exec.definitionHash ?? null;

  const rows = clearLease
    ? await sql<Array<{ id: string }>>`
        UPDATE bunqueue_workflow_executions
        SET state = ${exec.state},
            steps = ${stepsBlob},
            current_node_index = ${exec.currentNodeIndex},
            resolved_steps = ${resolvedBlob},
            meta = ${metaBlob},
            parent_execution_id = ${parentId},
            needs_rollback = ${needsRollback},
            definition_hash = ${defHash},
            wait_deadline_at = CASE WHEN ${clearDeadline} THEN NULL ELSE wait_deadline_at END,
            lease_kind = NULL,
            lease_owner = NULL,
            lease_token = NULL,
            lease_node_index = NULL,
            lease_until = NULL,
            updated_at = ${exec.updatedAt}
        WHERE namespace = ${namespace}
          AND id = ${exec.id}
          AND lease_token = ${token}
        RETURNING id
      `
    : await sql<Array<{ id: string }>>`
        UPDATE bunqueue_workflow_executions
        SET state = ${exec.state},
            steps = ${stepsBlob},
            current_node_index = ${exec.currentNodeIndex},
            resolved_steps = ${resolvedBlob},
            meta = ${metaBlob},
            parent_execution_id = ${parentId},
            needs_rollback = ${needsRollback},
            definition_hash = ${defHash},
            wait_deadline_at = CASE WHEN ${clearDeadline} THEN NULL ELSE wait_deadline_at END,
            updated_at = ${exec.updatedAt}
        WHERE namespace = ${namespace}
          AND id = ${exec.id}
          AND lease_token = ${token}
        RETURNING id
      `;

  if (rows.length !== 1) throw new WorkflowLeaseLostError(exec.id);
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
  exec.updatedAt = clock().now();
  const now = exec.updatedAt;
  const needsRollback = executionNeedsRollback(exec);
  const defHash = exec.definitionHash ?? null;
  const rows = await sql<Array<{ id: string }>>`
    UPDATE bunqueue_workflow_executions
    SET state = ${exec.state},
        steps = ${pack(exec.steps)},
        current_node_index = ${exec.currentNodeIndex},
        resolved_steps = ${packNullable(exec.resolvedSteps)},
        meta = ${packExecutionMeta(exec)},
        parent_execution_id = ${exec.parentExecutionId ?? null},
        needs_rollback = ${needsRollback},
        definition_hash = ${defHash},
        wait_deadline_at = NULL,
        lease_kind = NULL,
        lease_owner = NULL,
        lease_token = NULL,
        lease_node_index = NULL,
        lease_until = NULL,
        updated_at = ${now}
    WHERE namespace = ${namespace}
      AND id = ${exec.id}
      AND state = 'running'
      AND current_node_index = ${exec.currentNodeIndex}
      AND lease_token IS NULL
      AND updated_at = ${expectedUpdatedAt}
    RETURNING id
  `;
  if (rows.length !== 1) throw new WorkflowLeaseLostError(exec.id);
}

export async function readLeaseUntil(
  sql: SQL,
  namespace: string,
  executionId: string
): Promise<{ exists: boolean; until: number | null }> {
  const [row] = await sql<Array<{ lease_until: number | string | bigint | null }>>`
    SELECT lease_until
    FROM bunqueue_workflow_executions
    WHERE namespace = ${namespace} AND id = ${executionId}
  `;
  if (!row) return { exists: false, until: null };
  return { exists: true, until: pgInt(row.lease_until) };
}

export interface PostgresNodeLeaseDeps {
  sql: SQL;
  namespace: string;
  executionId: string;
  token: string;
  startRenewal: (isReleased: () => boolean, onLeaseLost: () => void) => () => void;
  releaseToken: () => Promise<void>;
}

/**
 * Create a per-node lease whose mutations are strictly serialized in arrival order,
 * preventing concurrent parallel branches from committing out-of-order snapshots,
 * aborting `signal` immediately when lease ownership is lost, and keeping the lease
 * active until fenced writes succeed or lose ownership.
 */
export function createPostgresNodeLease(deps: PostgresNodeLeaseDeps): NodeExecutionLease {
  const { sql, namespace, executionId, token } = deps;
  let released = false;
  let advancedUpdatedAt: number | null = null;
  let writeTail: Promise<void> = Promise.resolve();
  const leaseAbort = new AbortController();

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

  const stopHeartbeat = deps.startRenewal(() => released, handleLeaseLost);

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
    markReleased: finalizeReleased,
    release: () =>
      enqueueWrite(async () => {
        if (released) return;
        finalizeReleased();
        await deps.releaseToken();
      }),
  };
}

export async function renewLeaseToken(
  sql: SQL,
  namespace: string,
  executionId: string,
  token: string,
  nextUntil: number
): Promise<boolean> {
  const rows = await sql<Array<{ id: string }>>`
    UPDATE bunqueue_workflow_executions
    SET lease_until = ${nextUntil}
    WHERE namespace = ${namespace}
      AND id = ${executionId}
      AND lease_token = ${token}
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
    SET lease_kind = NULL,
        lease_owner = NULL,
        lease_token = NULL,
        lease_node_index = NULL,
        lease_until = NULL
    WHERE namespace = ${namespace}
      AND id = ${executionId}
      AND lease_token = ${token}
  `;
}
