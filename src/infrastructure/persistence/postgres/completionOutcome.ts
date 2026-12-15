import { buildRepeatSuccessor } from '../../../application/repeatJobs';
import {
  createJob,
  generateJobId,
  isImmediateKeepJobs,
  MAX_TIMELINE_ENTRIES,
  type JobId,
  type KeepJobsPolicy,
} from '../../../domain/types/job';
import { admitPostgresJob } from './admission';
import { decodePostgresJob, encodePostgresJobStateMeta, encodePostgresValue } from './codec';
import { finalizePostgresCompletionEventsAndMetrics } from './completionEvents';
import { executeCompletionWriteCte, lockCompletionPreamble } from './completionSql';
import type { PostgresContext } from './context';
import { admitPostgresDedupNextJobPostCommit } from './deduplication';
import { promotePostgresCompletionConsumers } from './dependencyPromotion';
import type { PostgresJobRow, PostgresTransitionResult } from './types';
import { runPostgresTransactionWithRetry } from './transactionRetry';
import { tryLockPostgresRepeatQueues } from './queueLifecycle';

function notApplied(row: PostgresJobRow | null): PostgresTransitionResult {
  return {
    applied: false,
    alreadyFinalized: row?.state === 'completed' || row?.state === 'failed',
    job: row ? decodePostgresJob(row).job : null,
    state: row?.state ?? null,
  };
}

export async function completePostgresJob(
  ctx: PostgresContext,
  id: JobId,
  token: string,
  result: unknown,
  removeOnComplete: KeepJobsPolicy = false
): Promise<PostgresTransitionResult> {
  const outcome = await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const { now, parentIds, rows } = await lockCompletionPreamble(tx, ctx, [id]);
    const row = rows[0] ?? null;
    if (
      row?.state !== 'active' ||
      row.lease_token !== token ||
      Number(row.lease_until ?? 0) <= now
    ) {
      return { transition: notApplied(row), dedupNext: null };
    }
    const job = decodePostgresJob(row).job;
    delete job.checkpointResult;
    const dedupNextInput = row.unique_key ? job.deduplicationNextJob : undefined;
    delete job.deduplicationNextJob;
    job.completedAt = now;
    job.lastHeartbeat = now;
    job.progress = 100;
    if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
      job.timeline.push({ state: 'completed', timestamp: now });
    }
    const shouldRepeat =
      job.repeat !== null &&
      (job.repeat.limit === undefined || job.repeat.count < job.repeat.limit);
    const successorInput = shouldRepeat ? buildRepeatSuccessor(job, now) : null;
    if (successorInput && !(await tryLockPostgresRepeatQueues(tx, ctx, [job.queue]))) {
      throw new Error(`Queue ${job.queue} is being obliterated; retry completion`);
    }
    const removed = isImmediateKeepJobs(job.removeOnComplete, removeOnComplete);
    const resultPayload = encodePostgresValue(result);
    const stateMeta = removed ? null : encodePostgresJobStateMeta(job, { clearedDedupNext: true });
    const { eventIds, completionOverflow } = await executeCompletionWriteCte(
      tx,
      ctx,
      [{ job, result, resultPayload, stateMeta, removed }],
      now
    );
    const eventId = eventIds[0];
    // Statement 3 (strictly after INSERT INTO bunqueue_events): prune/notify + stage metrics.
    await finalizePostgresCompletionEventsAndMetrics(
      tx,
      ctx,
      [{ job, result, removed }],
      eventIds,
      now,
      true
    );
    if (parentIds.length > 0) {
      await promotePostgresCompletionConsumers(tx, ctx, parentIds, now);
    }
    let repeatSuccessorId: JobId | undefined;
    if (successorInput) {
      const successor = createJob(generateJobId(), job.queue, successorInput, now);
      const admitted = await admitPostgresJob(tx, ctx, successor, {
        linkParent: false,
        queueLifecycleLocksHeld: true,
      });
      await tx`
        INSERT INTO bunqueue_repeat_links (namespace, original_id, successor_id)
        VALUES (${ctx.config.namespace}, ${String(job.id)}, ${String(admitted.job.id)})
        ON CONFLICT (namespace, original_id) DO UPDATE SET successor_id = excluded.successor_id
      `;
      repeatSuccessorId = admitted.job.id;
    }
    return {
      transition: {
        applied: true,
        alreadyFinalized: false,
        job,
        state: 'completed' as const,
        removed,
        completionOverflow,
        eventId,
        ...(repeatSuccessorId && { repeatSuccessorId }),
      },
      dedupNext: dedupNextInput ? { queue: job.queue, input: dedupNextInput } : null,
    };
  });
  if (outcome.dedupNext) {
    await admitPostgresDedupNextJobPostCommit(
      ctx,
      outcome.dedupNext.queue,
      outcome.dedupNext.input,
      admitPostgresJob
    );
  }
  return outcome.transition;
}
