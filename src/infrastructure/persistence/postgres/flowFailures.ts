import type { TransactionSQL } from 'bun';
import { createDlqEntry, FailureReason } from '../../../domain/types/dlq';
import { failedByChildMessage } from '../../../domain/job/flowFailureMessage';
import type { FlowFailureMode } from '../../../domain/types/flow';
import { MAX_TIMELINE_ENTRIES, type Job, type JobId } from '../../../domain/types/job';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { decodePostgresJob, encodePostgresValue } from './codec';
import { recordPostgresEvent, type PostgresContext } from './context';
import { getPostgresQueuePolicies } from './policies';
import { lockPostgresDependencyCompletions } from './dependencyPromotion';
import type { PostgresJobRow, PostgresJobState } from './types';

const LINKABLE_STATES: readonly PostgresJobState[] = [
  'waiting',
  'prioritized',
  'delayed',
  'waiting-children',
];

export function postgresFlowFailureMode(job: Job): FlowFailureMode | null {
  if (!job.parentId) return null;
  if (job.failParentOnFailure) return 'fail';
  if (job.continueParentOnFailure) return 'continue';
  if (job.ignoreDependencyOnFailure) return 'ignore';
  if (job.removeDependencyOnFailure) return 'remove';
  return null;
}

function readyState(job: Job, now: number): PostgresJobState {
  if (job.runAt > now) return 'delayed';
  return job.priority > 0 ? 'prioritized' : 'waiting';
}

interface FlowFailureMutation {
  readonly tx: TransactionSQL;
  readonly ctx: PostgresContext;
  readonly parent: Job;
  readonly child: Job;
  readonly error: string;
  readonly now: number;
}

/** A failed flow parent's own policy record toward its parent, pending application. */
export interface PostgresFlowFailurePropagation {
  readonly parentId: JobId;
  readonly childId: JobId;
}

export interface PostgresDlqLimitRequest {
  readonly queue: string;
  readonly maxEntries: number;
  readonly propagation?: PostgresFlowFailurePropagation | null;
  readonly dedupNext?: { queue: string; input: NonNullable<Job['deduplicationNextJob']> } | null;
}

async function storeFailureValue(input: FlowFailureMutation, mode: 'ignore' | 'continue') {
  const { tx, ctx, child, error, now } = input;
  await tx`
    INSERT INTO bunqueue_flow_failures
      (namespace, parent_id, child_id, child_queue, mode, error, created_at)
    VALUES
      (${ctx.config.namespace}, ${String(child.parentId)}, ${String(child.id)}, ${child.queue},
       ${mode}, ${error}, ${now})
    ON CONFLICT (namespace, parent_id, child_id) DO UPDATE SET
      child_queue = excluded.child_queue, mode = excluded.mode,
      error = excluded.error, created_at = excluded.created_at
  `;
}

async function unresolvedCount(tx: TransactionSQL, ctx: PostgresContext, parentId: JobId) {
  const [row] = await tx<{ count: number | string | bigint }[]>`
    SELECT COUNT(*)::bigint AS count FROM bunqueue_dependencies AS dependency
    WHERE dependency.namespace = ${ctx.config.namespace} AND dependency.job_id = ${String(parentId)}
      AND NOT EXISTS (
        SELECT 1 FROM bunqueue_completions AS completion
        WHERE completion.namespace = dependency.namespace AND completion.job_id = dependency.dependency_id
      )
  `;
  return Number(row.count);
}

/** A failed parent's own policy record, written only while its edge exists (pending). */
async function recordPropagation(
  input: FlowFailureMutation,
  message: string
): Promise<PostgresFlowFailurePropagation | null> {
  const { tx, ctx, parent, now } = input;
  const mode = postgresFlowFailureMode(parent);
  if (!mode || !parent.parentId) return null;
  const ns = ctx.config.namespace;
  const inserted = await tx`
    INSERT INTO bunqueue_flow_failures
      (namespace, parent_id, child_id, child_queue, mode, error, created_at)
    SELECT ${ns}, ${String(parent.parentId)}, ${String(parent.id)}, ${parent.queue},
           ${mode}, ${message}, ${now}
    WHERE EXISTS (
      SELECT 1 FROM bunqueue_dependencies WHERE namespace = ${ns}
        AND job_id = ${String(parent.parentId)} AND dependency_id = ${String(parent.id)}
    )
    ON CONFLICT (namespace, parent_id, child_id) DO UPDATE SET
      child_queue = excluded.child_queue, mode = excluded.mode,
      error = excluded.error, created_at = excluded.created_at
    RETURNING child_id
  `;
  return inserted.length > 0 ? { parentId: parent.parentId, childId: parent.id } : null;
}

async function failParent(input: FlowFailureMutation, deferMetrics: boolean) {
  const { tx, ctx, parent, child, error, now } = input;
  const message = failedByChildMessage(String(child.id), error);
  const dedupNextInput = parent.uniqueKey ? parent.deduplicationNextJob : undefined;
  delete parent.deduplicationNextJob;
  parent.completedAt = now;
  if (parent.timeline.length < MAX_TIMELINE_ENTRIES) {
    parent.timeline.push({ state: 'failed', timestamp: now, error: message });
  }
  const { dlq } = await getPostgresQueuePolicies(tx, ctx, parent.queue);
  const entry = createDlqEntry(parent, FailureReason.Unknown, message, dlq, now);
  await tx`DELETE FROM bunqueue_dependencies WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(parent.id)}`;
  await tx`DELETE FROM bunqueue_flow_failures WHERE namespace = ${ctx.config.namespace} AND parent_id = ${String(parent.id)}`;
  await tx`
    UPDATE bunqueue_jobs
    SET payload = ${encodePostgresValue(parent)}, last_heartbeat = NULL, state_meta = NULL, state = 'failed', completed_at = ${now},
        error = ${message}, failure_reason = ${FailureReason.Unknown},
        dlq_entry = ${encodePostgresValue(entry)}, dlq_retry_state = NULL, version = version + 1
    WHERE namespace = ${ctx.config.namespace} AND id = ${String(parent.id)}
  `;
  const propagation = await recordPropagation(input, message);
  await recordPostgresEvent(tx, ctx, {
    queue: parent.queue,
    type: 'failed',
    jobId: parent.id,
    occurredAt: now,
    job: parent,
    state: 'failed',
    error: message,
    dlqEntry: entry,
    dlqRetryState: null,
    deferMetrics,
  });
  return {
    queue: parent.queue,
    maxEntries: dlq.maxEntries,
    propagation,
    dedupNext: dedupNextInput ? { queue: parent.queue, input: dedupNextInput } : null,
  };
}

async function releaseDependencies(
  input: FlowFailureMutation,
  mode: 'remove' | 'ignore' | 'continue',
  parentState: PostgresJobState
): Promise<void> {
  const { tx, ctx, parent, child, now } = input;
  if (mode === 'ignore' || mode === 'continue') {
    await storeFailureValue(input, mode);
  }
  const released = mode === 'continue' ? [...parent.dependsOn] : [child.id];
  const remaining = parent.dependsOn.filter((id) => !released.includes(id));
  await tx`
    DELETE FROM bunqueue_dependencies
    WHERE namespace = ${ctx.config.namespace}
      AND job_id = ${String(parent.id)}
      AND dependency_id = ANY(${tx.array(released.map(String), 'TEXT')})
  `;
  const updated = { ...parent, dependsOn: remaining };
  if (parentState === 'active') {
    await tx`
      UPDATE bunqueue_jobs
      SET payload = ${encodePostgresValue(updated)}, last_heartbeat = NULL, state_meta = NULL, version = version + 1
      WHERE namespace = ${ctx.config.namespace} AND id = ${String(parent.id)}
    `;
    return;
  }
  const resolved = (await unresolvedCount(tx, ctx, parent.id)) === 0;
  const state = resolved ? readyState(updated, now) : 'waiting-children';
  await tx`
    UPDATE bunqueue_jobs
    SET payload = ${encodePostgresValue(updated)}, last_heartbeat = NULL, state_meta = NULL, state = ${state}, version = version + 1
    WHERE namespace = ${ctx.config.namespace} AND id = ${String(parent.id)}
  `;
  if (resolved) {
    await recordPostgresEvent(tx, ctx, {
      queue: parent.queue,
      type: 'retried',
      jobId: parent.id,
      occurredAt: now,
      job: updated,
      state,
    });
  }
}

export async function lockPostgresFlowParent(
  tx: TransactionSQL,
  ctx: PostgresContext,
  parentId: JobId
): Promise<void> {
  await lockPostgresFlowParents(tx, ctx, [parentId]);
}

export async function lockPostgresFlowParents(
  tx: TransactionSQL,
  ctx: PostgresContext,
  parentIds: readonly JobId[]
): Promise<void> {
  const lockNames = [...new Set(parentIds.map(String))].map((id) =>
    postgresAdvisoryLockName('flow', ctx.config.namespace, id)
  );
  if (lockNames.length === 0) return;
  await tx`
    WITH ordered_ids AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(lock_name, 0) AS lock_key
      FROM unnest(${tx.array(lockNames, 'TEXT')}) AS parent(lock_name) ORDER BY lock_key
    ), locked_ids AS MATERIALIZED (
      SELECT lock_key, pg_advisory_xact_lock(lock_key) AS acquired FROM ordered_ids ORDER BY lock_key
    )
    SELECT COUNT(*) FROM locked_ids
  `;
}

export async function lockPostgresJobFlowParent(
  tx: TransactionSQL,
  ctx: PostgresContext,
  childId: JobId
): Promise<void> {
  await lockPostgresDependencyCompletions(tx, ctx, [childId]);
  const [row] = await tx<{ parent_id: string | null }[]>`
    SELECT parent_id FROM bunqueue_jobs WHERE namespace = ${ctx.config.namespace} AND id = ${String(childId)}
  `;
  if (row?.parent_id) await lockPostgresFlowParent(tx, ctx, row.parent_id as JobId);
}

/** Apply a terminal child's configured parent policy in the same transaction. */
export async function applyPostgresFlowFailure(
  tx: TransactionSQL,
  ctx: PostgresContext,
  child: Job,
  errorValue: string | undefined,
  now: number,
  deferMetrics = false
): Promise<PostgresDlqLimitRequest | null> {
  const mode = postgresFlowFailureMode(child);
  if (!mode || !child.parentId) return null;
  const rows = await tx<PostgresJobRow[]>`
    SELECT * FROM bunqueue_jobs
    WHERE namespace = ${ctx.config.namespace} AND id = ${String(child.parentId)} FOR UPDATE
  `;
  const row = rows[0];
  if (!row) return null;
  if (!LINKABLE_STATES.includes(row.state)) {
    if (row.state !== 'active' || mode === 'fail') return null;
  }
  const input = {
    tx,
    ctx,
    parent: decodePostgresJob(row).job,
    child,
    error: errorValue ?? 'unknown error',
    now,
  };
  if (mode === 'fail') return await failParent(input, deferMetrics);
  await releaseDependencies(input, mode, row.state);
  return null;
}

export async function clearPostgresParentFlowFailures(
  tx: TransactionSQL,
  ctx: PostgresContext,
  parentId: JobId
): Promise<void> {
  await tx`
    DELETE FROM bunqueue_flow_failures
    WHERE namespace = ${ctx.config.namespace} AND parent_id = ${String(parentId)}
  `;
}

export async function getPostgresFlowFailureValues(
  ctx: PostgresContext,
  parentId: JobId,
  mode: 'ignore' | 'continue'
): Promise<Record<string, string>> {
  const rows = await ctx.sql<Array<{ child_id: string; child_queue: string; error: string }>>`
    SELECT child_id, child_queue, error
    FROM bunqueue_flow_failures
    WHERE namespace = ${ctx.config.namespace}
      AND parent_id = ${String(parentId)} AND mode = ${mode}
      AND NOT EXISTS (
        -- A record whose edge is still present is pending, not yet applied.
        SELECT 1 FROM bunqueue_dependencies AS dependency
        WHERE dependency.namespace = bunqueue_flow_failures.namespace
          AND dependency.job_id = bunqueue_flow_failures.parent_id
          AND dependency.dependency_id = bunqueue_flow_failures.child_id
      )
    ORDER BY created_at, child_id
  `;
  return Object.fromEntries(rows.map((row) => [`${row.child_queue}:${row.child_id}`, row.error]));
}
