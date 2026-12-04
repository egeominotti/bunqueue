/**
 * Distributed sweeper claim queries for PostgreSQL workflow executions:
 * expired wait/sleep deadlines, orphaned running executions, and orphaned compensations.
 */

import type { SQL } from 'bun';
import { workflowPgNow } from './postgresClock';
import { decodePostgresExecution, pgRequiredInt, type PostgresExecutionRow } from './postgresCodec';
import { runWorkflowPgTx } from './postgresConfig';
import type { ExpiredWaitCandidate } from './storeBackendTypes';
import { parentDrivesChild } from './storeExecutionCodec';
import type { Execution } from './types';

export async function claimExpiredPostgresWaits(
  sql: SQL,
  namespace: string,
  workflowNames: readonly string[],
  recheckDelayMs: number,
  limit: number
): Promise<ExpiredWaitCandidate[]> {
  if (workflowNames.length === 0 || limit <= 0) return [];
  const rows = await runWorkflowPgTx(sql, async (tx) => {
    const now = await workflowPgNow(tx);
    const nextRecheckAt = now + recheckDelayMs;
    return await tx<
      Array<{ id: string; workflow_name: string; current_node_index: number | string | bigint }>
    >`
      WITH due AS (
        SELECT id
        FROM bunqueue_workflow_executions
        WHERE namespace = ${namespace}
          AND state = 'waiting'
          AND wait_deadline_at IS NOT NULL
          AND wait_deadline_at <= ${now}
          AND workflow_name = ANY(${tx.array([...workflowNames], 'TEXT')})
          AND (lease_until IS NULL OR lease_until <= ${now})
        ORDER BY wait_deadline_at ASC, id ASC
        LIMIT ${limit}
        FOR UPDATE SKIP LOCKED
      )
      UPDATE bunqueue_workflow_executions e
      SET wait_deadline_at = ${nextRecheckAt}
      FROM due
      WHERE e.namespace = ${namespace} AND e.id = due.id
      RETURNING e.id, e.workflow_name, e.current_node_index
    `;
  });
  return rows.map((row) => ({
    executionId: row.id,
    workflowName: row.workflow_name,
    nodeIndex: pgRequiredInt(row.current_node_index),
  }));
}

/**
 * Atomically claim expired-lease or unleased-past-grace `running` executions using
 * `FOR UPDATE SKIP LOCKED`, clearing stale lease metadata and bumping `updated_at`
 * so concurrent pods do not double-enqueue while any worker can claim the job immediately.
 */
export async function claimOrphanedRunningPostgresExecutions(
  sql: SQL,
  namespace: string,
  workflowNames: readonly string[],
  orphanGraceMs: number,
  limit: number
): Promise<ExpiredWaitCandidate[]> {
  if (workflowNames.length === 0 || limit <= 0) return [];
  const rows = await runWorkflowPgTx(sql, async (tx) => {
    const now = await workflowPgNow(tx);
    const orphanCutoff = now - orphanGraceMs;
    return await tx<
      Array<{ id: string; workflow_name: string; current_node_index: number | string | bigint }>
    >`
      WITH due AS (
        SELECT id
        FROM bunqueue_workflow_executions
        WHERE namespace = ${namespace}
          AND state = 'running'
          AND workflow_name = ANY(${tx.array([...workflowNames], 'TEXT')})
          AND (
            (lease_until IS NOT NULL AND lease_until <= ${now})
            OR (lease_until IS NULL AND updated_at <= ${orphanCutoff})
          )
        ORDER BY updated_at ASC, id ASC
        LIMIT ${limit}
        FOR UPDATE SKIP LOCKED
      )
      UPDATE bunqueue_workflow_executions e
      SET lease_kind = NULL,
          lease_owner = NULL,
          lease_token = NULL,
          lease_node_index = NULL,
          lease_until = NULL,
          updated_at = ${now}
      FROM due
      WHERE e.namespace = ${namespace} AND e.id = due.id
      RETURNING e.id, e.workflow_name, e.current_node_index
    `;
  });
  return rows.map((row) => ({
    executionId: row.id,
    workflowName: row.workflow_name,
    nodeIndex: pgRequiredInt(row.current_node_index),
  }));
}

/**
 * List unleased/expired-lease executions that still owe compensation (`compensating`,
 * or `failed`/`cancelled` with `needs_rollback = TRUE`), excluding children actively
 * driven by their parent.
 */
export async function listOrphanedCompensationPostgresExecutions(
  sql: SQL,
  namespace: string,
  workflowNames: readonly string[],
  orphanGraceMs: number,
  limit: number,
  getById: (id: string) => Promise<Execution | null>
): Promise<Execution[]> {
  if (workflowNames.length === 0 || limit <= 0) return [];
  const now = await workflowPgNow(sql);
  const orphanCutoff = now - orphanGraceMs;
  const rows = await sql<PostgresExecutionRow[]>`
    SELECT * FROM bunqueue_workflow_executions
    WHERE namespace = ${namespace}
      AND workflow_name = ANY(${sql.array([...workflowNames], 'TEXT')})
      AND (
        state = 'compensating'
        OR (state IN ('failed', 'cancelled') AND needs_rollback = TRUE)
      )
      AND (
        (lease_until IS NOT NULL AND lease_until <= ${now})
        OR (lease_until IS NULL AND updated_at <= ${orphanCutoff})
      )
    ORDER BY updated_at ASC, id ASC
    LIMIT ${limit}
  `;
  const candidates = rows.map(decodePostgresExecution);
  const result: Execution[] = [];
  for (const exec of candidates) {
    if (!exec.parentExecutionId) {
      result.push(exec);
      continue;
    }
    const parent = await getById(exec.parentExecutionId);
    if (!parentDrivesChild(parent, exec)) result.push(exec);
  }
  return result;
}
