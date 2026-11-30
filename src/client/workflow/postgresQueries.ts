/** Read and recovery listing queries for PostgreSQL workflow executions. */

import type { SQL } from 'bun';
import { clock } from './clock';
import { decodePostgresExecution, type PostgresExecutionRow } from './postgresCodec';
import { pack } from './storeCodec';
import { packExecutionMeta, parentDrivesChild } from './storeExecutionCodec';
import { pageBounds } from './storeListing';
import type { Execution, ExecutionListOptions, ExecutionState } from './types';

export async function listPostgresExecutions(
  sql: SQL,
  namespace: string,
  workflowName?: string,
  state?: ExecutionState,
  options: ExecutionListOptions = {}
): Promise<Execution[]> {
  const { limit, offset } = pageBounds(options);
  let rows: PostgresExecutionRow[];
  if (workflowName !== undefined && state !== undefined) {
    rows = await sql<PostgresExecutionRow[]>`
      SELECT * FROM bunqueue_workflow_executions
      WHERE namespace = ${namespace}
        AND workflow_name = ${workflowName}
        AND state = ${state}
      ORDER BY created_at DESC, id DESC
      LIMIT ${limit} OFFSET ${offset}
    `;
  } else if (workflowName !== undefined) {
    rows = await sql<PostgresExecutionRow[]>`
      SELECT * FROM bunqueue_workflow_executions
      WHERE namespace = ${namespace}
        AND workflow_name = ${workflowName}
      ORDER BY created_at DESC, id DESC
      LIMIT ${limit} OFFSET ${offset}
    `;
  } else if (state !== undefined) {
    rows = await sql<PostgresExecutionRow[]>`
      SELECT * FROM bunqueue_workflow_executions
      WHERE namespace = ${namespace}
        AND state = ${state}
      ORDER BY created_at DESC, id DESC
      LIMIT ${limit} OFFSET ${offset}
    `;
  } else {
    rows = await sql<PostgresExecutionRow[]>`
      SELECT * FROM bunqueue_workflow_executions
      WHERE namespace = ${namespace}
      ORDER BY created_at DESC, id DESC
      LIMIT ${limit} OFFSET ${offset}
    `;
  }
  return rows.map(decodePostgresExecution);
}

export async function listActivePostgresExecutions(
  sql: SQL,
  namespace: string,
  workflowName: string
): Promise<Execution[]> {
  const rows = await sql<PostgresExecutionRow[]>`
    SELECT * FROM bunqueue_workflow_executions
    WHERE namespace = ${namespace}
      AND workflow_name = ${workflowName}
      AND state IN ('running', 'waiting', 'compensating', 'compensation-stuck', 'failed')
  `;
  return rows
    .map(decodePostgresExecution)
    .filter((exec) => exec.state !== 'failed' || exec.rollbackStatus === undefined);
}

export async function listRecoverablePostgresExecutions(
  sql: SQL,
  namespace: string,
  getById: (id: string) => Promise<Execution | null>,
  { includeOwnedWaits = false } = {}
): Promise<Execution[]> {
  const now = clock().now();
  const rows = await sql<PostgresExecutionRow[]>`
    SELECT * FROM bunqueue_workflow_executions
    WHERE namespace = ${namespace}
      AND state IN ('running', 'waiting', 'compensating', 'failed')
      AND (lease_until IS NULL OR lease_until <= ${now})
    ORDER BY updated_at ASC, id ASC
  `;
  const all = rows.map(decodePostgresExecution);
  const parentCache = new Map<string, Execution | null>();
  const result: Execution[] = [];

  for (const execution of all) {
    if (execution.state === 'failed' && execution.rollbackStatus !== undefined) continue;
    if (!execution.parentExecutionId) {
      result.push(execution);
      continue;
    }
    let parent = parentCache.get(execution.parentExecutionId);
    if (parent === undefined) {
      parent = await getById(execution.parentExecutionId);
      parentCache.set(execution.parentExecutionId, parent);
    }
    if (execution.state === 'waiting') {
      if (includeOwnedWaits || parent === null) result.push(execution);
    } else if (!parentDrivesChild(parent, execution)) {
      result.push(execution);
    }
  }
  return result;
}

/**
 * Conditionally persist recovery metadata (`steps` / `meta`) only while the row
 * remains in its expected state/cursor with no active lease.
 */
export async function updateUnleasedPostgresExecution(
  sql: SQL,
  namespace: string,
  exec: Execution,
  expectedState: ExecutionState,
  expectedNodeIndex: number
): Promise<boolean> {
  const now = clock().now();
  const rows = await sql<Array<{ id: string }>>`
    UPDATE bunqueue_workflow_executions
    SET steps = ${pack(exec.steps)},
        meta = ${packExecutionMeta(exec)},
        updated_at = ${now}
    WHERE namespace = ${namespace}
      AND id = ${exec.id}
      AND state = ${expectedState}
      AND current_node_index = ${expectedNodeIndex}
      AND (lease_until IS NULL OR lease_until <= ${now})
    RETURNING id
  `;
  if (rows.length !== 1) return false;
  exec.updatedAt = now;
  return true;
}

/**
 * Atomically transition an unleased `waiting` execution to `running` during recovery.
 * Returns false if another pod already claimed, advanced, completed, or failed the row.
 */
export async function wakeWaitingPostgresExecution(
  sql: SQL,
  namespace: string,
  exec: Execution,
  expectedNodeIndex: number
): Promise<boolean> {
  const now = clock().now();
  const rows = await sql<Array<{ id: string }>>`
    UPDATE bunqueue_workflow_executions
    SET state = 'running',
        updated_at = ${now}
    WHERE namespace = ${namespace}
      AND id = ${exec.id}
      AND state = 'waiting'
      AND current_node_index = ${expectedNodeIndex}
      AND (lease_until IS NULL OR lease_until <= ${now})
    RETURNING id
  `;
  if (rows.length !== 1) return false;
  exec.state = 'running';
  exec.updatedAt = now;
  return true;
}
