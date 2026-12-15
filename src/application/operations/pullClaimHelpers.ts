import type { Shard } from '../../domain/queue/shard';
import type { Job } from '../../domain/types/job';
import type { PullFilterOptions } from '../../domain/types/pullFilter';
import { checkReadyThreshold } from './pullFilter';
import type { PullContext } from './pullStateTransition';

export const MAX_DEFERRED_FAILURE_SKIPS = 10_000;

const previousAttemptsStarted = new WeakMap<Job, number | undefined>();

/** Snapshot pre-claim `attemptsStarted` before incrementing so aborted handoffs can roll back. */
export function recordPreviousAttemptsStarted(job: Job): void {
  previousAttemptsStarted.set(job, job.attemptsStarted);
}

/** Restore pre-claim `attemptsStarted` when a dequeued job is requeued before worker handoff. */
export function restorePreviousAttemptsStarted(job: Job): void {
  if (!previousAttemptsStarted.has(job)) return;
  const prev = previousAttemptsStarted.get(job);
  if (prev === undefined) delete job.attemptsStarted;
  else job.attemptsStarted = prev;
  previousAttemptsStarted.delete(job);
}

/** Drop the pre-claim `attemptsStarted` snapshot once delivery is finalized. */
export function clearPreviousAttemptsStarted(job: Job): void {
  previousAttemptsStarted.delete(job);
}

/** True when a job carries a non-empty deferred failure message to auto-fail on claim. */
export function hasDeferredFailure(job: Job): job is Job & { deferredFailure: string } {
  return typeof job.deferredFailure === 'string' && job.deferredFailure.length > 0;
}

/** True when an error indicates a claimed job left processing concurrently (cancel/discard/obliterate). */
export function isMissingProcessingJobError(err: unknown): boolean {
  return err instanceof Error && err.message.includes('not found or not in processing state');
}

/**
 * Finalize claimed batch jobs: auto-fail any `deferredFailure` jobs as unrecoverable
 * (`attemptsStarted` was already fused into `markActiveBatch`) and append healthy jobs.
 */
export async function processClaimedBatch(
  delivered: readonly Job[],
  ctx: PullContext,
  collected: Job[]
): Promise<number> {
  let deferredCount = 0;
  for (const job of delivered) {
    clearPreviousAttemptsStarted(job);
    if (hasDeferredFailure(job) && ctx.failDeferredJob) {
      try {
        await ctx.failDeferredJob(job, job.deferredFailure);
      } catch (err) {
        if (!isMissingProcessingJobError(err)) throw err;
      }
      deferredCount++;
    } else {
      collected.push(job);
    }
  }
  return deferredCount;
}

/** Check shard pause/abort/minWaiting gate before scanning for claim candidates. */
export function checkPullShardGate(
  shard: Shard,
  queue: string,
  now: number,
  ctx: PullContext,
  signal?: AbortSignal,
  pullFilter?: PullFilterOptions
): { readonly blocked: boolean; readonly nextRunAt: number | null } {
  if (signal?.aborted || ctx.isShutdown?.() || shard.isPaused(queue)) {
    return { blocked: true, nextRunAt: null };
  }
  const minWaiting = pullFilter?.minWaiting ?? 0;
  if (minWaiting > 0) {
    const threshold = checkReadyThreshold(
      shard.queues.get(queue),
      now,
      minWaiting,
      pullFilter?.tags
    );
    if (!threshold.satisfied) return { blocked: true, nextRunAt: threshold.nextRunAt };
  }
  return { blocked: false, nextRunAt: null };
}
