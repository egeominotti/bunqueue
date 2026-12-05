/**
 * Transactional cleanup and archival for PostgreSQL workflow executions.
 *
 * Preserves the exact retention invariants of SQLite `storeMaintenance.ts`:
 * - never removes/archives a failed row whose unwind never ran (`rollbackStatus === undefined`);
 * - never removes/archives a child row whose live or compensatable ancestor still needs it;
 * - never removes/archives a row currently holding an active execution/compensation lease;
 * - inclusive `updated_at <= now - maxAgeMs` cutoff and 1,000-row batch caps.
 */

import type { SQL, TransactionSQL } from 'bun';
import { isLive } from './admission';
import { workflowPgNow } from './postgresClock';
import { pgRequiredInt } from './postgresCodec';
import { runWorkflowPgFailoverRetry, runWorkflowPgTx } from './postgresConfig';
import { unpack } from './storeCodec';
import type { ExecutionMeta } from './storeExecutionCodec';
import type { Execution, ExecutionState } from './types';

const MAINTENANCE_BATCH_SIZE = 1000;

interface CandidateRow {
  id: string;
  workflow_name: string;
  state: ExecutionState;
  meta: Uint8Array | null;
  parent_execution_id: string | null;
  updated_at: number | string | bigint;
}

interface BatchCursor {
  updatedAt: number;
  id: string;
}

type OwnerRow = Omit<CandidateRow, 'updated_at'> & { steps: Uint8Array | null };
type ChildStatus = { running: boolean; rollbackSettled: boolean };
type Owner = Pick<Execution, 'state' | 'workflowName' | 'parentExecutionId'> & {
  rollbackClosed: boolean;
  children: Map<string, ChildStatus>;
};

function computeCutoff(now: number, maxAgeMs: number): number {
  if (!Number.isFinite(maxAgeMs)) {
    throw new RangeError('Workflow maintenance "maxAgeMs" must be a finite number');
  }
  const cutoff = Math.floor(now - maxAgeMs);
  if (Number.isSafeInteger(cutoff)) return cutoff;
  return cutoff < 0 ? Number.MIN_SAFE_INTEGER : Number.MAX_SAFE_INTEGER;
}

function decodeOwner(row: OwnerRow): Owner {
  const meta = unpack(row.meta) as ExecutionMeta | null;
  const steps = unpack(row.steps) as Execution['steps'] | null;
  const children = new Map<string, ChildStatus>();
  for (const [name, record] of Object.entries(steps ?? {})) {
    if (!name.startsWith('sub:')) continue;
    const outcome = record.compensation?.status;
    children.set(name, {
      running: record.status === 'running',
      rollbackSettled: outcome === 'compensated' || outcome === 'compensation-skipped',
    });
  }
  return {
    state: row.state,
    workflowName: row.workflow_name,
    parentExecutionId: meta?.parentExecutionId ?? row.parent_execution_id ?? undefined,
    rollbackClosed:
      meta?.committedAt !== undefined ||
      ((row.state === 'failed' || row.state === 'cancelled') && meta?.rollbackStatus !== undefined),
    children,
  };
}

function createRetentionCheck(tx: TransactionSQL, namespace: string) {
  const owners = new Map<string, Owner | null>();

  async function owner(id: string): Promise<Owner | null> {
    const cached = owners.get(id);
    if (cached !== undefined) return cached;
    const [row] = await tx<OwnerRow[]>`
      SELECT id, workflow_name, state, meta, parent_execution_id, steps
      FROM bunqueue_workflow_executions
      WHERE namespace = ${namespace} AND id = ${id}
    `;
    const value = row ? decodeOwner(row) : null;
    owners.set(id, value);
    return value;
  }

  return async (row: CandidateRow): Promise<boolean> => {
    const meta = unpack(row.meta) as ExecutionMeta | null;
    if (
      (row.state === 'failed' || row.state === 'cancelled') &&
      meta?.rollbackStatus === undefined
    ) {
      return true;
    }
    let parentId = meta?.parentExecutionId ?? row.parent_execution_id ?? undefined;
    let name = row.workflow_name;
    const visited = new Set<string>();
    while (parentId !== undefined) {
      if (visited.has(parentId)) return true;
      visited.add(parentId);
      const parent = await owner(parentId);
      if (!parent) return false;
      const record = parent.children.get(`sub:${name}`);
      if (isLive(parent.state) && (!record || record.running)) return true;
      if (parent.rollbackClosed || record?.rollbackSettled) return false;
      if (parent.state !== 'completed') return true;
      name = parent.workflowName;
      parentId = parent.parentExecutionId;
    }
    return false;
  };
}

async function fetchCandidateBatch(
  tx: TransactionSQL,
  namespace: string,
  states: string[],
  cutoff: number,
  now: number,
  cursor: BatchCursor | null
): Promise<CandidateRow[]> {
  if (!cursor) {
    return await tx<CandidateRow[]>`
      SELECT id, workflow_name, state, meta, parent_execution_id, updated_at
      FROM bunqueue_workflow_executions
      WHERE namespace = ${namespace}
        AND updated_at <= ${cutoff}
        AND state = ANY(${tx.array(states, 'TEXT')})
        AND (lease_until IS NULL OR lease_until <= ${now})
      ORDER BY updated_at ASC, id ASC
      LIMIT ${MAINTENANCE_BATCH_SIZE}
      FOR UPDATE SKIP LOCKED
    `;
  }
  return await tx<CandidateRow[]>`
    SELECT id, workflow_name, state, meta, parent_execution_id, updated_at
    FROM bunqueue_workflow_executions
    WHERE namespace = ${namespace}
      AND updated_at <= ${cutoff}
      AND state = ANY(${tx.array(states, 'TEXT')})
      AND (lease_until IS NULL OR lease_until <= ${now})
      AND (updated_at > ${cursor.updatedAt} OR (updated_at = ${cursor.updatedAt} AND id > ${cursor.id}))
    ORDER BY updated_at ASC, id ASC
    LIMIT ${MAINTENANCE_BATCH_SIZE}
    FOR UPDATE SKIP LOCKED
  `;
}

export async function cleanupPostgresExecutions(
  sql: SQL,
  namespace: string,
  maxAgeMs: number,
  states: string[] = ['completed', 'failed', 'cancelled'],
  isClosed: () => boolean = () => false
): Promise<number> {
  if (states.length === 0) return 0;
  const now = await runWorkflowPgFailoverRetry(() => workflowPgNow(sql), isClosed);
  const cutoff = computeCutoff(now, maxAgeMs);

  let totalDeleted = 0;
  let cursor: BatchCursor | null = null;

  while (true) {
    const batch = await runWorkflowPgTx(
      sql,
      async (tx) => {
        const candidates = await fetchCandidateBatch(tx, namespace, states, cutoff, now, cursor);
        if (candidates.length === 0) return { scanned: 0, deleted: 0, nextCursor: null };

        const last = candidates[candidates.length - 1]!;
        const nextCursor: BatchCursor = { updatedAt: pgRequiredInt(last.updated_at), id: last.id };
        const shouldRetain = createRetentionCheck(tx, namespace);
        const removable: string[] = [];
        for (const row of candidates) {
          if (!(await shouldRetain(row))) removable.push(row.id);
        }
        if (removable.length === 0) {
          return { scanned: candidates.length, deleted: 0, nextCursor };
        }

        const deleted = await tx<Array<{ id: string }>>`
          DELETE FROM bunqueue_workflow_executions
          WHERE namespace = ${namespace} AND id = ANY(${tx.array(removable, 'TEXT')})
          RETURNING id
        `;
        return { scanned: candidates.length, deleted: deleted.length, nextCursor };
      },
      { retryFailover: true, isClosed }
    );

    totalDeleted += batch.deleted;
    if (batch.scanned < MAINTENANCE_BATCH_SIZE || !batch.nextCursor) break;
    cursor = batch.nextCursor;
  }

  return totalDeleted;
}

export async function archivePostgresExecutions(
  sql: SQL,
  namespace: string,
  maxAgeMs: number,
  states: string[] = ['completed', 'failed', 'cancelled'],
  isClosed: () => boolean = () => false
): Promise<number> {
  if (states.length === 0) return 0;
  const now = await runWorkflowPgFailoverRetry(() => workflowPgNow(sql), isClosed);
  const cutoff = computeCutoff(now, maxAgeMs);

  let totalArchived = 0;
  let cursor: BatchCursor | null = null;

  while (totalArchived < MAINTENANCE_BATCH_SIZE) {
    const remainingBudget = MAINTENANCE_BATCH_SIZE - totalArchived;
    const batch = await runWorkflowPgTx(
      sql,
      async (tx) => {
        const candidates = await fetchCandidateBatch(tx, namespace, states, cutoff, now, cursor);
        if (candidates.length === 0) return { scanned: 0, archived: 0, nextCursor: null };

        const last = candidates[candidates.length - 1]!;
        const nextCursor: BatchCursor = { updatedAt: pgRequiredInt(last.updated_at), id: last.id };
        const shouldRetain = createRetentionCheck(tx, namespace);
        const selected: string[] = [];
        for (const row of candidates) {
          if (await shouldRetain(row)) continue;
          selected.push(row.id);
          if (selected.length >= remainingBudget) break;
        }
        if (selected.length === 0) {
          return { scanned: candidates.length, archived: 0, nextCursor };
        }

        await tx`
          INSERT INTO bunqueue_workflow_executions_archive (
            namespace, id, workflow_name, state, input, steps, current_node_index,
            resolved_steps, signals, meta, parent_execution_id, idempotency_key,
            definition_hash, created_at, updated_at, archived_at
          )
          SELECT
            namespace, id, workflow_name, state, input, steps, current_node_index,
            resolved_steps, signals, meta, parent_execution_id, idempotency_key,
            definition_hash, created_at, updated_at, ${now}
          FROM bunqueue_workflow_executions
          WHERE namespace = ${namespace} AND id = ANY(${tx.array(selected, 'TEXT')})
          ON CONFLICT (namespace, id) DO UPDATE SET
            workflow_name = EXCLUDED.workflow_name,
            state = EXCLUDED.state,
            input = EXCLUDED.input,
            steps = EXCLUDED.steps,
            current_node_index = EXCLUDED.current_node_index,
            resolved_steps = EXCLUDED.resolved_steps,
            signals = EXCLUDED.signals,
            meta = EXCLUDED.meta,
            parent_execution_id = EXCLUDED.parent_execution_id,
            idempotency_key = EXCLUDED.idempotency_key,
            definition_hash = EXCLUDED.definition_hash,
            created_at = EXCLUDED.created_at,
            updated_at = EXCLUDED.updated_at,
            archived_at = EXCLUDED.archived_at
        `;

        const deleted = await tx<Array<{ id: string }>>`
          DELETE FROM bunqueue_workflow_executions
          WHERE namespace = ${namespace} AND id = ANY(${tx.array(selected, 'TEXT')})
          RETURNING id
        `;
        return { scanned: candidates.length, archived: deleted.length, nextCursor };
      },
      { retryFailover: true, isClosed }
    );

    totalArchived += batch.archived;
    if (batch.scanned < MAINTENANCE_BATCH_SIZE || !batch.nextCursor) break;
    cursor = batch.nextCursor;
  }

  return totalArchived;
}

export async function archivedPostgresExecutionCount(sql: SQL, namespace: string): Promise<number> {
  const [row] = await sql<Array<{ cnt: number | string | bigint }>>`
    SELECT COUNT(*) AS cnt
    FROM bunqueue_workflow_executions_archive
    WHERE namespace = ${namespace}
  `;
  return pgRequiredInt(row?.cnt ?? 0);
}
