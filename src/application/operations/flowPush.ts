import { GroupMaxSizeExceededError } from '../../domain/types/errors';
import type {
  AtomicFlowBatchInput,
  AtomicFlowBatchResult,
  AtomicFlowJobInput,
} from '../../domain/types/flow';
import { recordInitialTimeline } from '../../domain/job/compactJob';
import { createCompactJob } from '../../domain/job/create';
import type { Job, JobId } from '../../domain/types/job';
import { EventType } from '../../domain/types/queue';
import type { LockGuard } from '../../shared/lock';
import { shardIndex } from '../../shared/hash';
import { latencyTracker } from '../latencyTracker';
import { throughputTracker } from '../throughputTracker';
import {
  emitWaitingChildrenAdmission,
  initialJobState,
  insertPreparedJobToShard,
} from './pushInsert';
import { type PushContext, withPendingQueueAdmissions } from './pushContext';
import { validateAtomicFlowBatch } from './flowValidation';

function existingJobError(id: JobId): Error {
  return new Error(`Flow job ${String(id)} already exists`);
}

function assertIdsAvailable(batch: AtomicFlowBatchInput, ctx: PushContext): void {
  for (const planned of batch.jobs) {
    if (
      ctx.jobIndex.has(planned.id) ||
      ctx.completedJobs.has(planned.id) ||
      (ctx.depCompletions?.has(planned.id) ?? false) ||
      ctx.jobResults.has(planned.id) ||
      (ctx.timedOutJobs?.has(planned.id) ?? false) ||
      ctx.shards.some((shard) => (shard.getJobsWaitingFor(planned.id)?.size ?? 0) > 0) ||
      ctx.storage?.getJob(planned.id) ||
      ctx.storage?.hasDlqEntry(planned.id)
    ) {
      throw existingJobError(planned.id);
    }
    if (planned.input.customId) {
      const owner = ctx.customIdMap.get(planned.input.customId);
      if (owner !== undefined) throw existingJobError(owner);
    }
  }
}

function prepareJobs(batch: AtomicFlowBatchInput, ctx: PushContext, now: number): Job[] {
  return batch.jobs.map((planned) => {
    const job = createCompactJob(planned.id, planned.queue, planned.input, now);
    ctx.shards[shardIndex(planned.queue)].assignGroupFifoOrder(job);
    recordInitialTimeline(job, initialJobState(job, ctx, now), now);
    return job;
  });
}

function findExistingLiveJob(id: JobId, queue: string, ctx: PushContext): Job | null {
  const shard = ctx.shards[shardIndex(queue)];
  const inShard =
    shard.getQueue(queue).find(id) ?? shard.waitingDeps.get(id) ?? shard.waitingChildren.get(id);
  if (inShard) return inShard;
  return ctx.getActiveJob?.(id) ?? null;
}

function resolveFlowRootDeduplication(
  batch: AtomicFlowBatchInput,
  ctx: PushContext
): {
  admittedInputs: AtomicFlowJobInput[];
  deduplicatedSnapshots: Job[];
  dedupEvents: Array<{ queue: string; jobId: JobId; dedupId: string; incomingId: JobId }>;
} {
  const parentOf = new Map<string, string | undefined>();
  for (const planned of batch.jobs) {
    parentOf.set(
      String(planned.id),
      planned.input.parentId ? String(planned.input.parentId) : undefined
    );
  }
  const rootOf = (id: string): string => {
    let cur = id;
    while (parentOf.get(cur) !== undefined) cur = parentOf.get(cur)!;
    return cur;
  };
  const skippedRoots = new Set<string>();
  const deduplicatedSnapshots: Job[] = [];
  const dedupEvents: Array<{ queue: string; jobId: JobId; dedupId: string; incomingId: JobId }> =
    [];
  const seenDedupKeys = new Map<string, Job>();
  for (const planned of batch.jobs) {
    if (planned.input.parentId !== undefined) continue;
    const key = planned.input.uniqueKey ?? planned.input.debounceId;
    if (!key) continue;
    const shard = ctx.shards[shardIndex(planned.queue)];
    const existingEntry = shard.getUniqueKeyEntry(planned.queue, key);
    const existingLoc = existingEntry ? ctx.jobIndex.get(existingEntry.jobId) : undefined;
    const live =
      existingEntry !== undefined &&
      (existingLoc?.type === 'queue' || existingLoc?.type === 'processing');
    if (existingEntry && live) {
      if (
        planned.input.dedup?.extend &&
        planned.input.dedup.ttl &&
        !planned.input.dedup.keepLastIfActive
      ) {
        shard.extendUniqueKeyTtl(planned.queue, key, planned.input.dedup.ttl);
      }
      const existing = findExistingLiveJob(existingEntry.jobId, planned.queue, ctx);
      if (existing) {
        skippedRoots.add(String(planned.id));
        deduplicatedSnapshots.push(existing);
        dedupEvents.push({
          queue: planned.queue,
          jobId: existing.id,
          dedupId: key,
          incomingId: planned.id,
        });
        continue;
      }
    }
    const batchKey = `${planned.queue}\0${key}`;
    if (seenDedupKeys.has(batchKey)) {
      const prior = seenDedupKeys.get(batchKey)!;
      skippedRoots.add(String(planned.id));
      deduplicatedSnapshots.push(prior);
      dedupEvents.push({
        queue: planned.queue,
        jobId: prior.id,
        dedupId: key,
        incomingId: planned.id,
      });
    } else {
      seenDedupKeys.set(batchKey, createCompactJob(planned.id, planned.queue, planned.input));
    }
  }
  const admittedInputs =
    skippedRoots.size === 0
      ? [...batch.jobs]
      : batch.jobs.filter((planned) => !skippedRoots.has(rootOf(String(planned.id))));
  return { admittedInputs, deduplicatedSnapshots, dedupEvents };
}

function publishJobs(jobs: Job[], ctx: PushContext): Map<string, number> {
  const notifications = new Map<string, number>();
  for (const job of jobs) {
    const idx = shardIndex(job.queue);
    const shard = ctx.shards[idx];
    // Every dependency belongs to this just-committed graph; none has an earlier completion to pin.
    insertPreparedJobToShard(job, { queue: job.queue, shard, shardIdx: idx }, ctx, {
      state: initialJobState(job, ctx),
      completionPins: [],
    });
    const dedupKey = job.uniqueKey ?? job.debounceId;
    if (dedupKey) {
      const ttl = job.deduplicationKeepLastIfActive
        ? undefined
        : (job.deduplicationTtl ?? job.debounceTtl ?? undefined);
      shard.registerUniqueKeyWithTtl(job.queue, dedupKey, job.id, ttl);
    }
    if (job.customId) ctx.customIdMap.set(job.customId, job.id);
    // A new generation under the ID of a job removed on completion: drop its result.
    ctx.removedResults?.forget(job.id);
    notifications.set(job.queue, (notifications.get(job.queue) ?? 0) + 1);
  }
  return notifications;
}

function assertGroupCapacity(
  batch: AtomicFlowBatchInput,
  jobs: readonly Job[],
  ctx: PushContext
): void {
  const counts = new Map<string, number>();
  for (let index = 0; index < jobs.length; index++) {
    const job = jobs[index];
    if (!job.groupId || job.timeline[0]?.state === 'waiting-children') continue;
    const key = `${job.queue}\0${job.groupId}`;
    const current =
      counts.get(key) ??
      ctx.shards[shardIndex(job.queue)].getGroupJobsCount(job.queue, job.groupId);
    const maxSize = batch.jobs[index].input.groupMaxSize;
    if (maxSize !== undefined && current >= maxSize) {
      throw new GroupMaxSizeExceededError(
        `Group ${job.groupId} has reached its maximum size of ${maxSize}`
      );
    }
    counts.set(key, current + 1);
  }
}

async function acquireFlowLocks(
  batch: AtomicFlowBatchInput,
  ctx: PushContext
): Promise<LockGuard[]> {
  const guards: LockGuard[] = [];
  try {
    if (batch.jobs.some((job) => job.input.customId)) {
      guards.push(await ctx.customIdLock.acquireWrite());
    }
    const indexes = [...new Set(batch.jobs.map((job) => shardIndex(job.queue)))].sort(
      (a, b) => a - b
    );
    for (const index of indexes) guards.push(await ctx.shardLocks[index].acquireWrite());
    return guards;
  } catch (error) {
    for (let index = guards.length - 1; index >= 0; index--) guards[index].release();
    throw error;
  }
}

/**
 * Commit a complete flow graph as one broker-side operation.
 *
 * SQLite is committed before the graph is published in memory. Workers acquire
 * the same shard locks, so the first visible leaf always observes every edge.
 */
export async function pushFlowBatch(
  batch: AtomicFlowBatchInput,
  ctx: PushContext
): Promise<AtomicFlowBatchResult> {
  const startNs = Bun.nanoseconds();
  validateAtomicFlowBatch(batch);
  if (batch.jobs.length === 0) return { jobs: [] };
  return withPendingQueueAdmissions(
    batch.jobs.map((job) => job.queue),
    ctx,
    async () => {
      const guards = await acquireFlowLocks(batch, ctx);
      let jobs: Job[] = [];
      let deduplicatedSnapshots: Job[] = [];
      let dedupEvents: Array<{ queue: string; jobId: JobId; dedupId: string; incomingId: JobId }> =
        [];
      let notifications = new Map<string, number>();
      try {
        const dedupPlan = resolveFlowRootDeduplication(batch, ctx);
        deduplicatedSnapshots = dedupPlan.deduplicatedSnapshots;
        dedupEvents = dedupPlan.dedupEvents;
        if (dedupPlan.admittedInputs.length > 0) {
          const filteredBatch: AtomicFlowBatchInput = { jobs: dedupPlan.admittedInputs };
          assertIdsAvailable(filteredBatch, ctx);
          const now = Date.now();
          jobs = prepareJobs(filteredBatch, ctx, now);
          assertGroupCapacity(filteredBatch, jobs, ctx);
          ctx.storage?.insertFlowJobsBatch(jobs);
          notifications = publishJobs(jobs, ctx);
        }
      } finally {
        for (let index = guards.length - 1; index >= 0; index--) guards[index].release();
      }

      const timestamp = Date.now();
      for (const dedupEv of dedupEvents) {
        ctx.broadcast({
          eventType: EventType.Duplicated,
          queue: dedupEv.queue,
          jobId: dedupEv.jobId,
          timestamp,
          deduplicationId: dedupEv.dedupId,
          deduplicatedJobId: String(dedupEv.incomingId),
        });
      }
      if (jobs.length > 0) {
        for (const [queue, count] of notifications) {
          ctx.shards[shardIndex(queue)].notifyBatch(queue, count);
        }
        ctx.totalPushed.value += BigInt(jobs.length);
        throughputTracker.pushRate.increment(jobs.length);
        const events = jobs.map((job) => ({
          eventType: EventType.Pushed,
          queue: job.queue,
          jobId: job.id,
          name: job.name,
          timestamp,
        }));
        if (ctx.broadcastBatch) ctx.broadcastBatch(events);
        else for (const event of events) ctx.broadcast(event);
        ctx.dashboardEmit?.('flow:pushed', {
          jobs: jobs.length,
          queues: notifications.size,
        });
        for (const job of jobs) emitWaitingChildrenAdmission(job, ctx);
      }
      latencyTracker.push.observe((Bun.nanoseconds() - startNs) / 1e6);
      return { jobs: [...jobs, ...deduplicatedSnapshots] };
    }
  );
}
