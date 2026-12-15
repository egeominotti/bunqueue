/** DLQ manual and automatic retry transitions. */

import { queueJobLocation } from '../domain/queue/jobLocation';
import { MAX_TIMELINE_ENTRIES, cloneJob, type Job, type JobId } from '../domain/types/job';
import type { DlqEntry, DlqFilter } from '../domain/types/dlq';
import { retainDlqRetryState, scheduleNextRetry, setDlqRetryState } from '../domain/types/dlq';
import { shardIndex } from '../shared/hash';
import type { DlqContext } from './dlqManager';
import {
  applyJobFieldsUpdate,
  assertValidFieldsToUpdate,
  type RetryJobEngineOpts,
} from './operations/jobFieldsUpdate';

function prepareRetry(job: Job, now: number, opts?: RetryJobEngineOpts): Job {
  assertValidFieldsToUpdate(opts?.fieldsToUpdate);
  const timeline = [...job.timeline];
  if (timeline.length < MAX_TIMELINE_ENTRIES) timeline.push({ state: 'waiting', timestamp: now });
  const prepared = cloneJob(job, {
    attempts: opts?.resetAttemptsMade === false ? job.attempts : 0,
    ...(opts?.resetAttemptsStarted === true && { attemptsStarted: 0 }),
    lastHeartbeat: now,
    runAt: now,
    stallCount: 0,
    startedAt: null,
    timeline,
  });
  delete prepared.deferredFailure;
  const applied = applyJobFieldsUpdate(prepared, opts?.fieldsToUpdate);
  if (applied.delayOverride !== undefined && applied.delayOverride > 0) {
    prepared.runAt = now + applied.delayOverride;
  }
  return prepared;
}

function canRetry(queue: string, job: Job, ctx: DlqContext): boolean {
  const idx = shardIndex(queue);
  const shard = ctx.shards[idx];
  const location = ctx.jobIndex.get(job.id);
  if (location?.type !== 'dlq' || location.queueName !== queue) return false;
  const customOwner = job.customId ? ctx.customIdMap.get(job.customId) : undefined;
  if (customOwner && customOwner !== job.id) return false;
  const keyOwner = job.uniqueKey ? shard.getUniqueKeyEntry(queue, job.uniqueKey) : null;
  return keyOwner === null || keyOwner.jobId === job.id;
}

function publishRetry(queue: string, job: Job, ctx: DlqContext, now: number, notify = true): void {
  const idx = shardIndex(queue);
  const shard = ctx.shards[idx];
  shard.getQueue(queue).push(job);
  shard.incrementQueued(job.id, job.runAt > now, job.createdAt, queue, job.runAt);
  ctx.jobIndex.set(job.id, queueJobLocation(idx, queue));
  if (job.customId) ctx.customIdMap.set(job.customId, job.id);
  if (job.uniqueKey) {
    shard.registerUniqueKeyWithTtl(queue, job.uniqueKey, job.id, job.deduplicationTtl ?? undefined);
  }
  if (notify) shard.notify(queue);
}

function retryEntriesBatch(
  queue: string,
  entries: readonly DlqEntry[],
  ctx: DlqContext,
  now: number,
  prepareState: (job: Job, entry: DlqEntry) => void,
  opts?: RetryJobEngineOpts
): number {
  if (entries.length === 0) return 0;
  if (entries.length === 1) {
    return retryEntry(queue, entries[0], ctx, now, (job) => prepareState(job, entries[0]), opts)
      ? 1
      : 0;
  }
  const idx = shardIndex(queue);
  const shard = ctx.shards[idx];
  const claimedJobIds = new Set<JobId>();
  const claimedCustomIds = new Set<string>();
  const claimedUniqueKeys = new Set<string>();
  const prepared: Array<{ entry: DlqEntry; job: Job }> = [];
  for (const entry of entries) {
    if (claimedJobIds.has(entry.job.id)) continue;
    if (!canRetry(queue, entry.job, ctx)) continue;
    if (entry.job.customId && claimedCustomIds.has(entry.job.customId)) continue;
    if (entry.job.uniqueKey && claimedUniqueKeys.has(entry.job.uniqueKey)) continue;
    const job = prepareRetry(entry.job, now, opts);
    shard.assignGroupFifoOrder(job);
    prepareState(job, entry);
    claimedJobIds.add(job.id);
    if (job.customId) claimedCustomIds.add(job.customId);
    if (job.uniqueKey) claimedUniqueKeys.add(job.uniqueKey);
    prepared.push({ entry, job });
  }
  if (prepared.length === 0) return 0;
  ctx.storage?.requeueDlqJobs(prepared.map(({ job }) => job));
  for (const { entry, job } of prepared) {
    const removed = shard.removeAllFromDlq(queue, entry.job.id);
    if (removed.length === 0) throw new Error('DLQ entry disappeared after its retry committed');
    publishRetry(queue, job, ctx, now, false);
  }
  shard.notifyBatch(queue, prepared.length);
  return prepared.length;
}

function retryEntry(
  queue: string,
  entry: DlqEntry,
  ctx: DlqContext,
  now: number,
  prepareState: (job: Job) => void,
  opts?: RetryJobEngineOpts
): Job | null {
  if (!canRetry(queue, entry.job, ctx)) return null;
  const job = prepareRetry(entry.job, now, opts);
  ctx.shards[shardIndex(queue)].assignGroupFifoOrder(job);
  prepareState(job);
  ctx.storage?.requeueDlqJob(job);
  const removed = ctx.shards[shardIndex(queue)].removeAllFromDlq(queue, entry.job.id);
  if (removed.length === 0) throw new Error('DLQ entry disappeared after its retry committed');
  publishRetry(queue, job, ctx, now);
  return job;
}

/** Retry a single job from DLQ and reset the automatic retry generation. */
export function retryDlqJob(
  queue: string,
  jobId: JobId,
  ctx: DlqContext,
  opts?: RetryJobEngineOpts
): Job | null {
  const shard = ctx.shards[shardIndex(queue)];
  const entry = shard.getDlqEntries(queue).find((candidate) => candidate.job.id === jobId);
  if (!entry) return null;
  return retryEntry(queue, entry, ctx, Date.now(), (job) => setDlqRetryState(job, null), opts);
}

/** Retry jobs from DLQ, optionally bounded to the oldest `limit` entries. */
export function retryDlqJobs(
  queue: string,
  ctx: DlqContext,
  jobId?: JobId,
  limit?: number,
  opts?: RetryJobEngineOpts
): number {
  if (jobId) return retryDlqJob(queue, jobId, ctx, opts) ? 1 : 0;

  const shard = ctx.shards[shardIndex(queue)];
  const rawEntries = shard.getDlqEntries(queue);
  const entries =
    limit !== undefined
      ? rawEntries.slice(0, Number.isFinite(limit) && limit > 0 ? Math.floor(limit) : 0)
      : [...rawEntries];
  return retryEntriesBatch(
    queue,
    entries,
    ctx,
    Date.now(),
    (job) => setDlqRetryState(job, null),
    opts
  );
}

/** Retry all DLQ entries selected by a metadata filter. */
export function retryDlqByFilter(queue: string, ctx: DlqContext, filter: DlqFilter): number {
  const shard = ctx.shards[shardIndex(queue)];
  const entries = [...shard.getDlqFiltered(queue, filter)];
  return retryEntriesBatch(queue, entries, ctx, Date.now(), (job) => setDlqRetryState(job, null));
}

/** Dispatch due auto-retries while preserving their bounded retry chain. */
export function processAutoRetry(queue: string, ctx: DlqContext): number {
  const shard = ctx.shards[shardIndex(queue)];
  const config = shard.getDlqConfig(queue);
  if (!config.autoRetry) return 0;

  const now = Date.now();
  const entries = [...shard.getAutoRetryEntries(queue, now)];
  return retryEntriesBatch(queue, entries, ctx, now, (candidate, entry) => {
    const scheduled = { ...entry, attempts: [...entry.attempts] };
    scheduleNextRetry(scheduled, config);
    retainDlqRetryState(candidate, scheduled);
  });
}
