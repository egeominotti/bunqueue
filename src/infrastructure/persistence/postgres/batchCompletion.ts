import type { TransactionSQL } from 'bun';
import {
  createJob,
  generateJobId,
  isImmediateKeepJobs,
  MAX_TIMELINE_ENTRIES,
  type JobId,
} from '../../../domain/types/job';
import { buildRepeatSuccessor } from '../../../application/repeatJobs';
import { decodePostgresJob, encodePostgresJobStateMeta, encodePostgresValue } from './codec';
import type { PostgresContext } from './context';
import { admitPostgresJob } from './admission';
import { admitPostgresDedupNextJobPostCommit } from './deduplication';
import { finalizePostgresCompletionEventsAndMetrics } from './completionEvents';
import {
  executeCompletionWriteCte,
  lockCompletionPreamble,
  type PreparedCompletionWrite,
} from './completionSql';
import { promotePostgresCompletionConsumers } from './dependencyPromotion';
import type {
  PostgresBatchCompletionResult,
  PostgresCompletionInput,
  PostgresJobRow,
} from './types';
import { runPostgresTransactionWithRetry } from './transactionRetry';
import { tryLockPostgresRepeatQueues } from './queueLifecycle';

interface AppliedCompletion extends PreparedCompletionWrite {
  readonly input: PostgresCompletionInput;
  readonly dedupNextInput?: ReturnType<typeof decodePostgresJob>['job']['deduplicationNextJob'];
}

function invalidToken(id: string): Error {
  return new Error(`Invalid or expired lock token for job ${id}`);
}

function prepareCompletions(
  rows: readonly PostgresJobRow[],
  inputs: readonly PostgresCompletionInput[],
  now: number
): { applied: AppliedCompletion[]; results: PostgresBatchCompletionResult[] } {
  const byId = new Map(rows.map((row) => [row.id, row]));
  const applied: AppliedCompletion[] = [];
  const results = inputs.map((input): PostgresBatchCompletionResult => {
    const row = byId.get(String(input.id));
    if (!row) throw invalidToken(String(input.id));
    if (row.state === 'completed' || row.state === 'failed') {
      return {
        applied: false,
        alreadyFinalized: true,
        job: decodePostgresJob(row).job,
        state: row.state,
        removed: false,
      };
    }
    if (
      row.state !== 'active' ||
      row.lease_token !== input.token ||
      Number(row.lease_until ?? 0) <= now
    ) {
      throw invalidToken(String(input.id));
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
    const removed = isImmediateKeepJobs(job.removeOnComplete, input.removeOnComplete);
    applied.push({
      input,
      job,
      dedupNextInput,
      result: input.result,
      resultPayload: encodePostgresValue(input.result),
      stateMeta: removed ? null : encodePostgresJobStateMeta(job, { clearedDedupNext: true }),
      removed,
    });
    return { applied: true, alreadyFinalized: false, job, state: 'completed', removed };
  });
  return { applied, results };
}

async function createRepeatSuccessors(
  tx: TransactionSQL,
  ctx: PostgresContext,
  applied: readonly AppliedCompletion[],
  now: number
): Promise<Map<JobId, JobId>> {
  const successors = new Map<JobId, JobId>();
  for (const { job } of applied) {
    const shouldRepeat =
      job.repeat !== null &&
      (job.repeat.limit === undefined || job.repeat.count < job.repeat.limit);
    const successorInput = shouldRepeat ? buildRepeatSuccessor(job, now) : null;
    if (!successorInput) continue;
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
    successors.set(job.id, admitted.job.id);
  }
  return successors;
}

/** Complete a unique ACK batch atomically with coalesced preamble, write, and finalize CTEs. */
export async function completePostgresJobs(
  ctx: PostgresContext,
  inputs: readonly PostgresCompletionInput[]
): Promise<PostgresBatchCompletionResult[]> {
  if (inputs.length === 0) return [];
  if (new Set(inputs.map((input) => String(input.id))).size !== inputs.length) {
    throw new Error('PostgreSQL batch completion requires unique job IDs');
  }
  const outcome = await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const { now, parentIds, rows } = await lockCompletionPreamble(
      tx,
      ctx,
      inputs.map(({ id }) => id)
    );
    const { applied, results } = prepareCompletions(rows, inputs, now);
    if (applied.length === 0) return { results, dedupNextJobs: [] };
    const repeatQueues = applied.flatMap(({ job }) => {
      const repeats =
        job.repeat !== null &&
        (job.repeat.limit === undefined || job.repeat.count < job.repeat.limit);
      return repeats ? [job.queue] : [];
    });
    if (!(await tryLockPostgresRepeatQueues(tx, ctx, repeatQueues))) {
      throw new Error('A repeat queue is being obliterated; retry batch completion');
    }
    const { eventIds, completionOverflow } = await executeCompletionWriteCte(tx, ctx, applied, now);
    // Stage metrics in Statement 3 (after INSERT INTO bunqueue_events) so event-commit(ns) precedes metric_totals.
    await finalizePostgresCompletionEventsAndMetrics(
      tx,
      ctx,
      applied.map(({ job, input, removed }) => ({ job, result: input.result, removed })),
      eventIds,
      now
    );
    const eventIdByJobId = new Map<JobId, number>(
      applied.map(({ job }, index) => [job.id, eventIds[index]])
    );
    if (parentIds.length > 0) {
      await promotePostgresCompletionConsumers(tx, ctx, parentIds, now);
    }
    const successors = await createRepeatSuccessors(tx, ctx, applied, now);
    const dedupNextJobs = applied.flatMap(({ job, dedupNextInput }) =>
      dedupNextInput ? [{ queue: job.queue, input: dedupNextInput }] : []
    );
    return {
      results: results.map((result) => {
        const eventId = result.job ? eventIdByJobId.get(result.job.id) : undefined;
        const repeatSuccessorId = result.job ? successors.get(result.job.id) : undefined;
        if (!result.applied) return result;
        return {
          ...result,
          completionOverflow,
          ...(eventId !== undefined && { eventId }),
          ...(repeatSuccessorId && { repeatSuccessorId }),
        };
      }),
      dedupNextJobs,
    };
  });
  for (const next of outcome.dedupNextJobs) {
    await admitPostgresDedupNextJobPostCommit(ctx, next.queue, next.input, admitPostgresJob);
  }
  return outcome.results;
}
