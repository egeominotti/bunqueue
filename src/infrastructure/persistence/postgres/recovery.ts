import type { TransactionSQL } from 'bun';
import {
  computeRetryRunAt,
  MAX_TIMELINE_ENTRIES,
  resolveKeepJobs,
  type Job,
  type ResolvedKeepJobs,
} from '../../../domain/types/job';
import { enforcePostgresFailedRetention } from './keepJobsRetention';
import {
  createDlqEntry,
  FailureReason,
  getDlqRetryState,
  recordJobFailureAttempt,
} from '../../../domain/types/dlq';
import { admitPostgresJob } from './admission';
import { admitPostgresDedupNextJobPostCommit } from './deduplication';
import { decodePostgresJob, encodePostgresValue } from './codec';
import { databaseNow, recordPostgresEvent, type PostgresContext } from './context';
import { recordPostgresMetricAdditions, type PostgresMetricAddition } from './metricWrites';
import { runPostgresTransactionWithRetry } from './transactionRetry';
import {
  applyPostgresFlowFailure,
  clearPostgresParentFlowFailures,
  lockPostgresFlowParents,
  type PostgresDlqLimitRequest,
} from './flowFailures';
import { getPostgresQueuePolicies } from './policies';
import { enforcePostgresDlqLimit } from './dlqLifecycle';
import { propagatePostgresFlowFailures } from './flowFailurePropagation';
import { discardPostgresProtectedCronLease } from './leaseRelease';
import type { PostgresJobRow } from './types';
import { lockPostgresDependencyCompletions } from './dependencyPromotion';
import { partitionPostgresDestructionCandidates } from './dependencyDestruction';
import { processingDeadline } from '../../../domain/job/timeoutRule';

async function retryExpiredLease(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: { job: Job; now: number; reason: FailureReason; error: string }
): Promise<void> {
  const { job, now, reason, error } = input;
  recordJobFailureAttempt(job, reason, error, now);
  job.runAt = computeRetryRunAt(job, now);
  job.startedAt = null;
  const state = job.runAt > now ? 'delayed' : job.priority > 0 ? 'prioritized' : 'waiting';
  if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
    job.timeline.push({ state, timestamp: now, attempt: job.attempts + 1 });
  }
  await tx`
    UPDATE bunqueue_jobs
    SET payload = ${encodePostgresValue(job)}, last_heartbeat = NULL, state_meta = NULL,
        state = ${state}, attempts = ${job.attempts},
        run_at = ${job.runAt}, started_at = NULL, lease_owner = NULL, lease_token = NULL,
        lease_broker_id = NULL, lease_broker_session_id = NULL,
        lease_until = NULL, lease_duration_ms = NULL, error = NULL, failure_reason = NULL,
        dlq_entry = NULL,
        dlq_retry_state = ${encodePostgresValue(getDlqRetryState(job))},
        version = version + 1
    WHERE namespace = ${ctx.config.namespace} AND id = ${String(job.id)}
  `;
  await recordPostgresEvent(tx, ctx, {
    queue: job.queue,
    type: reason === FailureReason.Stalled ? 'stalled' : 'failed',
    jobId: job.id,
    occurredAt: now,
    job,
    state,
    error,
    dlqEntry: null,
    dlqRetryState: getDlqRetryState(job),
  });
}

async function failExpiredLease(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: { job: Job; now: number; reason: FailureReason; error: string }
): Promise<{ maxEntries: number | null; failRetention: ResolvedKeepJobs | null }> {
  const { job, now, reason, error } = input;
  job.completedAt = now;
  const { dlq } = await getPostgresQueuePolicies(tx, ctx, job.queue);
  const entry = createDlqEntry(job, reason, error, dlq, now);
  const failRetention = resolveKeepJobs(job.removeOnFail);
  const removeImmediate = failRetention.mode === 'remove-immediately';
  const { protectedIds } = removeImmediate
    ? await partitionPostgresDestructionCandidates(tx, ctx, [job.id], [job.id])
    : { protectedIds: [] };
  const removed = removeImmediate && protectedIds.length === 0;
  if (removed) {
    await tx`
      DELETE FROM bunqueue_job_logs
      WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(job.id)}
    `;
    await tx`
      DELETE FROM bunqueue_dependencies
      WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(job.id)}
    `;
    await tx`
      DELETE FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace} AND id = ${String(job.id)}
    `;
  } else {
    await tx`
      UPDATE bunqueue_jobs
      SET payload = ${encodePostgresValue(job)}, last_heartbeat = NULL, state_meta = NULL,
          state = 'failed', attempts = ${job.attempts},
          completed_at = ${now}, lease_owner = NULL, lease_token = NULL, lease_until = NULL,
          lease_duration_ms = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
          error = ${error}, failure_reason = ${reason},
          dlq_entry = ${encodePostgresValue(entry)}, dlq_retry_state = NULL,
          version = version + 1
      WHERE namespace = ${ctx.config.namespace} AND id = ${String(job.id)}
    `;
  }
  await recordPostgresEvent(tx, ctx, {
    queue: job.queue,
    type: 'failed',
    jobId: job.id,
    occurredAt: now,
    job,
    state: 'failed',
    error,
    removed,
    dlqEntry: removed ? null : entry,
    dlqRetryState: null,
    deferMetrics: true,
  });
  return {
    maxEntries: removed ? null : dlq.maxEntries,
    failRetention: !removed && failRetention.mode === 'prune' ? failRetention : null,
  };
}

/** Reclaim expired active leases. Row locks make the sweep safe across many brokers. */
export async function recoverExpiredPostgresLeases(
  ctx: PostgresContext,
  limit = 100,
  queue?: string
): Promise<number> {
  const targetQueue = queue ?? null;
  const result = await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const propagations: PostgresDlqLimitRequest['propagation'][] = [];
    const dedupNextJobs: Array<{ queue: string; input: NonNullable<Job['deduplicationNextJob']> }> =
      [];
    const failedMetrics: PostgresMetricAddition[] = [];
    const now = await databaseNow(tx);
    const initialCandidates = await tx<Array<{ id: string }>>`
      SELECT id FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace}
        AND (CAST(${targetQueue} AS TEXT) IS NULL OR queue = CAST(${targetQueue} AS TEXT))
        AND state = 'active'
        AND lease_until <= ${now}
      ORDER BY lease_until, id
      LIMIT ${Math.max(1, limit)}
    `;
    if (initialCandidates.length === 0) {
      return {
        count: 0,
        dlqLimits: new Map<string, number>(),
        failRetentions: [] as Array<{ queue: string; retention: ResolvedKeepJobs }>,
        propagations,
        dedupNextJobs,
      };
    }
    await lockPostgresDependencyCompletions(
      tx,
      ctx,
      initialCandidates.map(({ id }) => id as Job['id'])
    );
    const candidates = await tx<Array<{ id: string; parent_id: string | null }>>`
      SELECT id, parent_id FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace}
        AND id = ANY(${tx.array(
          initialCandidates.map(({ id }) => id),
          'TEXT'
        )})
        AND state = 'active'
        AND lease_until <= ${now}
      ORDER BY lease_until, id
    `;
    const parentIds = [
      ...new Set(candidates.flatMap((row) => (row.parent_id ? [row.parent_id] : []))),
    ].sort();
    await lockPostgresFlowParents(
      tx,
      ctx,
      parentIds.map((id) => id as Job['id'])
    );
    if (candidates.length === 0) {
      return {
        count: 0,
        dlqLimits: new Map<string, number>(),
        failRetentions: [] as Array<{ queue: string; retention: ResolvedKeepJobs }>,
        propagations,
        dedupNextJobs,
      };
    }
    const rows = await tx<PostgresJobRow[]>`
      SELECT * FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace}
        AND id = ANY(${tx.array(
          candidates.map((row) => row.id),
          'TEXT'
        )})
        AND state = 'active'
        AND lease_until <= ${now}
      ORDER BY lease_until, id
      LIMIT ${Math.max(1, limit)}
      FOR UPDATE SKIP LOCKED
    `;
    const dlqLimits = new Map<string, number>();
    const failRetentions: Array<{ queue: string; retention: ResolvedKeepJobs }> = [];
    for (const row of rows) {
      if (await discardPostgresProtectedCronLease(tx, ctx, row, now)) continue;
      const job = decodePostgresJob(row).job;
      // The shared rule (domain/job/timeoutRule.ts), as the SQLite scheduler and the Worker.
      const deadline = processingDeadline(job);
      const timedOut = deadline !== null && deadline <= now;
      const { stall } = await getPostgresQueuePolicies(tx, ctx, job.queue);
      job.attempts++;
      if (!timedOut) job.stallCount++;
      const attemptsExhausted = job.attempts >= job.maxAttempts;
      const reason = timedOut
        ? FailureReason.Timeout
        : attemptsExhausted
          ? FailureReason.MaxAttemptsExceeded
          : FailureReason.Stalled;
      const error = timedOut ? 'Job processing timed out' : 'PostgreSQL lease expired';
      if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
        job.timeline.push({
          state: 'failed',
          timestamp: now,
          error,
          attempt: job.attempts,
        });
      }
      const failure = { job, now, reason, error };
      const stallsExhausted = !timedOut && stall.maxStalls > 0 && job.stallCount >= stall.maxStalls;
      if (!attemptsExhausted && !stallsExhausted) await retryExpiredLease(tx, ctx, failure);
      else {
        const dedupNextInput = row.unique_key ? job.deduplicationNextJob : undefined;
        delete job.deduplicationNextJob;
        if (dedupNextInput) dedupNextJobs.push({ queue: job.queue, input: dedupNextInput });
        const { maxEntries, failRetention } = await failExpiredLease(tx, ctx, failure);
        failedMetrics.push({ queue: job.queue, count: 1 });
        await clearPostgresParentFlowFailures(tx, ctx, job.id);
        const request = await applyPostgresFlowFailure(tx, ctx, job, error, now, true);
        if (maxEntries !== null) dlqLimits.set(job.queue, maxEntries);
        if (failRetention) failRetentions.push({ queue: job.queue, retention: failRetention });
        if (request) {
          dlqLimits.set(request.queue, request.maxEntries);
          failedMetrics.push({ queue: request.queue, count: 1 });
          if (request.dedupNext) dedupNextJobs.push(request.dedupNext);
        }
        propagations.push(request?.propagation);
      }
    }
    if (failedMetrics.length > 0) {
      await recordPostgresMetricAdditions(tx, ctx, 'failed', failedMetrics, now);
    }
    return { count: rows.length, dlqLimits, failRetentions, propagations, dedupNextJobs };
  });
  for (const [queue, maxEntries] of [...result.dlqLimits].sort(([left], [right]) =>
    left.localeCompare(right)
  )) {
    await enforcePostgresDlqLimit(ctx, queue, maxEntries);
  }
  for (const { queue, retention } of result.failRetentions) {
    await enforcePostgresFailedRetention(ctx, queue, retention);
  }
  await propagatePostgresFlowFailures(ctx, result.propagations);
  for (const next of result.dedupNextJobs) {
    await admitPostgresDedupNextJobPostCommit(ctx, next.queue, next.input, admitPostgresJob);
  }
  return result.count;
}
