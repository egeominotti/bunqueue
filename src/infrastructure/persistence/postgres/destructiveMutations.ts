import type { TransactionSQL } from 'bun';
import {
  applyJobFieldsUpdate,
  assertValidFieldsToUpdate,
  type RetryJobEngineOpts,
} from '../../../application/operations/jobFieldsUpdate';
import { clampDuration } from '../../../domain/job/optionBounds';
import { jobId, MAX_TIMELINE_ENTRIES, type Job, type JobId } from '../../../domain/types/job';
import { decodePostgresJob, encodePostgresValue } from './codec';
import { postgresJobTags } from './jobTags';
import { postgresPriorityColumn } from './priorityColumn';
import { databaseNow, recordPostgresEvent, type PostgresContext } from './context';
import {
  lockPostgresDestructionCandidates,
  lockPostgresDestructionRows,
  partitionPostgresDestructionCandidates,
} from './dependencyDestruction';
import {
  lockPostgresDependencyCompletions,
  tryLockPostgresDependencyCompletions,
} from './dependencyPromotion';
import type { PostgresJobRow, PostgresJobState } from './types';

async function lockJob(
  tx: TransactionSQL,
  ctx: PostgresContext,
  id: JobId
): Promise<PostgresJobRow | null> {
  const rows = await tx<PostgresJobRow[]>`
    SELECT * FROM bunqueue_jobs
    WHERE namespace = ${ctx.config.namespace} AND id = ${String(id)}
    FOR UPDATE
  `;
  return rows[0] ?? null;
}

function readyState(job: Job, now: number): PostgresJobState {
  if (job.runAt > now) return 'delayed';
  return job.priority > 0 ? 'prioritized' : 'waiting';
}

async function readDependencyIds(
  tx: TransactionSQL,
  ctx: PostgresContext,
  id: JobId
): Promise<JobId[]> {
  const rows = await tx<{ dependency_id: string }[]>`
    SELECT dependency_id
    FROM bunqueue_dependencies
    WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(id)}
    ORDER BY dependency_id
  `;
  return rows.map((row) => jobId(row.dependency_id));
}

async function hasUnresolvedDependencies(
  tx: TransactionSQL,
  ctx: PostgresContext,
  id: JobId
): Promise<boolean> {
  const [row] = await tx<{ count: number | string | bigint }[]>`
    SELECT COUNT(*)::bigint AS count
    FROM bunqueue_dependencies AS dependency
    WHERE dependency.namespace = ${ctx.config.namespace}
      AND dependency.job_id = ${String(id)}
      AND NOT EXISTS (
        SELECT 1 FROM bunqueue_completions AS completion
        WHERE completion.namespace = dependency.namespace
          AND completion.job_id = dependency.dependency_id
      )
      AND NOT EXISTS (
        SELECT 1 FROM bunqueue_jobs AS completed
        WHERE completed.namespace = dependency.namespace
          AND completed.id = dependency.dependency_id AND completed.state = 'completed'
      )
  `;
  return Number(row?.count ?? 0) > 0;
}

export async function removePostgresJob(
  ctx: PostgresContext,
  id: JobId,
  token?: string
): Promise<boolean> {
  return await ctx.sql.begin(async (tx) => {
    await lockPostgresDestructionCandidates(tx, ctx, [id]);
    const row = await lockJob(tx, ctx, id);
    if (!row || (row.state === 'active' && row.lease_token !== token)) return false;
    const { protectedIds } = await partitionPostgresDestructionCandidates(tx, ctx, [id], [id]);
    if (protectedIds.length > 0) return false;
    const job = decodePostgresJob(row).job;
    const now = await databaseNow(tx);
    await tx`
      DELETE FROM bunqueue_job_logs
      WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(id)}
    `;
    await tx`
      DELETE FROM bunqueue_job_streams
      WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(id)}
    `;
    await tx`
      DELETE FROM bunqueue_flow_failures
      WHERE namespace = ${ctx.config.namespace} AND parent_id = ${String(id)}
    `;
    await tx`
      DELETE FROM bunqueue_dependencies
      WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(id)}
    `;
    await tx`
      DELETE FROM bunqueue_completions
      WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(id)}
    `;
    await tx`
      DELETE FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace} AND id = ${String(id)}
    `;
    await recordPostgresEvent(tx, ctx, {
      queue: job.queue,
      type: 'removed',
      jobId: job.id,
      occurredAt: now,
      job,
      state: row.state,
    });
    return true;
  });
}

export async function retryPostgresTerminalJob(
  ctx: PostgresContext,
  id: JobId,
  requestedTimestamp?: number,
  opts?: RetryJobEngineOpts
): Promise<boolean> {
  assertValidFieldsToUpdate(opts?.fieldsToUpdate);
  for (let attempt = 0; attempt < 3; attempt++) {
    const outcome = await ctx.sql.begin(async (tx): Promise<boolean | 'retry'> => {
      const initialDependencyIds = await readDependencyIds(tx, ctx, id);
      await lockPostgresDependencyCompletions(tx, ctx, [id, ...initialDependencyIds]);
      await lockPostgresDestructionRows(tx, ctx, [id]);
      const timestamp = requestedTimestamp ?? (await databaseNow(tx));
      const row = await lockJob(tx, ctx, id);
      if (!row || (row.state !== 'failed' && row.state !== 'completed')) return false;
      if (row.state === 'completed') {
        const { protectedIds } = await partitionPostgresDestructionCandidates(tx, ctx, [id], [id]);
        if (protectedIds.length > 0) return false;
      }
      const job = decodePostgresJob(row).job;
      delete job.checkpointResult;
      const lockedIds = new Set<string>([String(id), ...initialDependencyIds.map(String)]);
      const missingDependencyIds = job.dependsOn.filter((depId) => !lockedIds.has(String(depId)));
      if (
        missingDependencyIds.length > 0 &&
        !(await tryLockPostgresDependencyCompletions(tx, ctx, missingDependencyIds))
      ) {
        return 'retry';
      }
      if (opts?.resetAttemptsMade !== false) job.attempts = 0;
      if (opts?.resetAttemptsStarted === true) job.attemptsStarted = 0;
      delete job.deferredFailure;
      job.stallCount = 0;
      job.completedAt = null;
      job.startedAt = null;
      job.runAt = timestamp;
      job.progress = 0;
      job.progressMessage = null;
      job.lastHeartbeat = timestamp;
      const applied = applyJobFieldsUpdate(job, opts?.fieldsToUpdate);
      if (applied.delayOverride !== undefined && applied.delayOverride > 0) {
        job.runAt = timestamp + clampDuration(applied.delayOverride);
      }
      const state: PostgresJobState =
        job.dependsOn.length > 0 && (await hasUnresolvedDependencies(tx, ctx, id))
          ? 'waiting-children'
          : readyState(job, timestamp);
      if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
        job.timeline.push({
          state: state === 'waiting-children' ? 'waiting-children' : 'waiting',
          timestamp,
        });
      }
      await tx`
        DELETE FROM bunqueue_completions
        WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(id)}
      `;
      await tx`
        UPDATE bunqueue_jobs
        SET payload = ${encodePostgresValue(job)}, last_heartbeat = NULL, state_meta = NULL,
            state = ${state}, attempts = ${job.attempts}, max_attempts = ${job.maxAttempts},
            priority = ${postgresPriorityColumn(job.priority)}, run_at = ${job.runAt},
            tags = ${tx.array(postgresJobTags(job), 'TEXT')},
            started_at = NULL, completed_at = NULL, result = NULL, dlq_entry = NULL,
            error = NULL, failure_reason = NULL, lease_owner = NULL, lease_token = NULL,
            lease_broker_id = NULL, lease_broker_session_id = NULL,
            lease_until = NULL, lease_duration_ms = NULL, unique_key = NULL,
            unique_expires_at = NULL, dlq_retry_state = NULL, version = version + 1
        WHERE namespace = ${ctx.config.namespace} AND id = ${String(id)}
      `;
      await recordPostgresEvent(tx, ctx, {
        queue: job.queue,
        type: 'retried',
        jobId: job.id,
        occurredAt: timestamp,
        job,
        state,
      });
      return true;
    });
    if (outcome !== 'retry') return outcome;
  }
  return false;
}
