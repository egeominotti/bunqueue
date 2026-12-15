import type { Shard } from '../../domain/queue/shard';
import { jobRunDelay } from '../../domain/job/options';
import type { Job, JobId, JobInput } from '../../domain/types/job';
import { EventType } from '../../domain/types/queue';
import type { DurableAdmissionMetadata } from '../../infrastructure/persistence/sqlite';
import { commitCustomIdAdmission } from './customId';
import { admissionMetadata, type AcceptedCustomId } from './pushAdmission';
import type { PushContext } from './push';
import { insertPreparedJobToShard, prepareJobInsertion } from './pushInsert';

type PendingLocation = 'queue' | 'waiting-deps' | 'waiting-children';

export interface DedupReplacement {
  job: Job;
  location: PendingLocation;
}

export interface DedupCommitOptions {
  readonly ctx: PushContext;
  readonly customId: AcceptedCustomId;
  readonly persist?: (admission?: DurableAdmissionMetadata) => void;
}

export type DedupResult =
  | { skip: true; existingId: JobId }
  | {
      skip: false;
      replacement?: DedupReplacement;
      activeOwnerId?: JobId;
    };

function findPendingOwner(
  shard: Shard,
  queue: string,
  ownerId: JobId
): DedupReplacement | undefined {
  const queued = shard.getQueue(queue).find(ownerId);
  if (queued) return { job: queued, location: 'queue' };
  const waitingDeps = shard.waitingDeps.get(ownerId);
  if (waitingDeps) return { job: waitingDeps, location: 'waiting-deps' };
  const waitingChildren = shard.waitingChildren.get(ownerId);
  if (waitingChildren) return { job: waitingChildren, location: 'waiting-children' };
  return undefined;
}

function buildDedupNextJobInput(job: Job, input: JobInput, uniqueKey: string): JobInput {
  return {
    ...input,
    name: job.name,
    data: job.data,
    uniqueKey,
    dedup: {
      ...(input.dedup ?? {}),
      keepLastIfActive: true,
      ttl: undefined,
    },
  };
}

function emitDuplicated(
  queue: string,
  ownerId: JobId,
  job: Job,
  strategy: 'default' | 'extend' | 'keepLastIfActive' | 'reschedule',
  ctx: PushContext
): void {
  ctx.broadcast({
    eventType: EventType.Duplicated,
    queue,
    jobId: ownerId,
    timestamp: Date.now(),
    deduplicationId: job.uniqueKey!,
    deduplicatedJobId: String(job.id),
  });
  ctx.dashboardEmit?.('job:deduplicated', { queue, jobId: String(ownerId), strategy });
}

function storeKeepLastIfActiveNextJob(
  ownerId: JobId,
  job: Job,
  input: JobInput,
  queue: string,
  shard: Shard,
  ctx: PushContext
): void {
  const uniqueKey = job.uniqueKey!;
  const nextInput = buildDedupNextJobInput(job, input, uniqueKey);
  shard.setPendingDedupNextJob(ownerId, queue, nextInput);
  // Persist the dedup key without expiry while the active job is running.
  shard.registerUniqueKey(queue, uniqueKey, ownerId);
  const activeJob = ctx.getActiveJob?.(ownerId);
  if (activeJob) {
    activeJob.deduplicationNextJob = nextInput;
    ctx.storage?.updateJobOptions(activeJob);
  }
  emitDuplicated(queue, ownerId, job, 'keepLastIfActive', ctx);
}

/** Inspect dedup state while deferring destructive replacement mutations. */
export function handleDeduplication(
  job: Job,
  input: JobInput,
  queue: string,
  shard: Shard,
  ctx: PushContext
): DedupResult {
  if (!job.uniqueKey) return { skip: false };

  const existingEntry = shard.getUniqueKeyEntry(queue, job.uniqueKey);
  if (!existingEntry) return { skip: false };

  const existingIsActive = ctx.jobIndex.get(existingEntry.jobId)?.type === 'processing';
  if (input.dedup?.keepLastIfActive && existingIsActive) {
    storeKeepLastIfActiveNextJob(existingEntry.jobId, job, input, queue, shard, ctx);
    return { skip: true, existingId: existingEntry.jobId };
  }

  if (input.dedup?.replace) {
    if (
      ctx.dependencyResults.hasConsumers(existingEntry.jobId) ||
      job.dependsOn.includes(existingEntry.jobId)
    ) {
      rollbackIncomingCustomId(job, ctx);
      throw new Error(
        `Cannot replace deduplicated job ${String(existingEntry.jobId)} because live jobs depend on it`
      );
    }

    const replacement = findPendingOwner(shard, queue, existingEntry.jobId);
    if (replacement) return { skip: false, replacement };

    if (existingIsActive) {
      return { skip: false, activeOwnerId: existingEntry.jobId };
    }

    return { skip: false };
  }

  const queued = shard.getQueue(queue).find(existingEntry.jobId);
  if (input.dedup?.reschedule) {
    if (!existingIsActive && queued) {
      const now = Date.now();
      const prevRunAt = queued.runAt;
      const newRunAt = now + jobRunDelay(input.delay);
      shard.getQueue(queue).updateRunAt(queued.id, newRunAt);
      shard.updateDelayed(queued.id, newRunAt, newRunAt > now);
      if (newRunAt <= now || newRunAt < prevRunAt) shard.notify(queue);
      ctx.storage?.updateRunAt(queued.id, newRunAt);
      if (input.dedup.extend && input.dedup.ttl && !input.dedup.keepLastIfActive) {
        shard.extendUniqueKeyTtl(queue, job.uniqueKey, input.dedup.ttl);
      }
      emitDuplicated(queue, existingEntry.jobId, job, 'reschedule', ctx);
      return { skip: true, existingId: existingEntry.jobId };
    }
    if (existingIsActive || ctx.jobIndex.has(existingEntry.jobId)) {
      emitDuplicated(queue, existingEntry.jobId, job, 'reschedule', ctx);
      return { skip: true, existingId: existingEntry.jobId };
    }
  }

  if (input.dedup?.extend && input.dedup.ttl && !input.dedup.keepLastIfActive) {
    shard.extendUniqueKeyTtl(queue, job.uniqueKey, input.dedup.ttl);
    if (queued) {
      emitDuplicated(queue, existingEntry.jobId, job, 'extend', ctx);
      return { skip: true, existingId: existingEntry.jobId };
    }
    throw new Error('Duplicate unique_key (extended TTL)');
  }

  if (queued || ctx.jobIndex.has(existingEntry.jobId)) {
    emitDuplicated(queue, existingEntry.jobId, job, 'default', ctx);
    return { skip: true, existingId: existingEntry.jobId };
  }

  return { skip: false };
}

/** Commit the RAM half of a replacement after persistence has succeeded. */
export function commitDedupReplacement(
  replacement: DedupReplacement,
  newJob: Job,
  queue: string,
  shard: Shard,
  ctx: PushContext
): JobId[] {
  const oldJob = replacement.job;
  let releasedDependencies: JobId[] = [];

  if (replacement.location === 'queue') {
    shard.getQueue(queue).remove(oldJob.id);
    shard.decrementQueued(oldJob.id);
    shard.removeFromTemporalIndex(oldJob.id);
  } else if (replacement.location === 'waiting-deps') {
    shard.waitingDeps.delete(oldJob.id);
    shard.unregisterDependencies(oldJob.id, oldJob.dependsOn);
    releasedDependencies = oldJob.dependsOn;
  } else {
    shard.waitingChildren.delete(oldJob.id);
  }

  ctx.jobIndex.delete(oldJob.id);
  ctx.dependencyResults.releaseConsumer(oldJob.id);
  ctx.clearFlowFailures?.(oldJob.id);
  if (oldJob.customId && ctx.customIdMap.get(oldJob.customId) === oldJob.id) {
    ctx.customIdMap.delete(oldJob.customId);
  }
  shard.clearPendingDedupNextJob(oldJob.id);
  delete oldJob.deduplicationNextJob;
  if (oldJob.uniqueKey) {
    shard.releaseUniqueKeyIfOwned(queue, oldJob.uniqueKey, oldJob.id);
  }
  if (newJob.uniqueKey) {
    shard.registerUniqueKeyWithTtl(
      queue,
      newJob.uniqueKey,
      newJob.id,
      newJob.deduplicationTtl ?? undefined
    );
  }
  return releasedDependencies;
}

/** Defensive cleanup for callers that may have pre-published custom-ID ownership. */
export function rollbackIncomingCustomId(job: Job, ctx: PushContext): void {
  if (job.customId && ctx.customIdMap.get(job.customId) === job.id) {
    ctx.customIdMap.delete(job.customId);
  }
}

/** Persist, detach, and insert a replacement without exposing a half-transition. */
export function replacePendingDedupJob(
  replacement: DedupReplacement,
  newJob: Job,
  input: JobInput,
  target: { queue: string; shard: Shard; shardIdx: number },
  options: DedupCommitOptions
): JobId[] {
  const { ctx, customId, persist } = options;
  const prepared = prepareJobInsertion(newJob, ctx);
  const admission = admissionMetadata(customId, prepared);
  if (persist) persist(admission);
  else ctx.storage?.replaceJob(replacement.job.id, newJob, input.durable, admission);

  commitCustomIdAdmission(input, customId, ctx);
  const released = commitDedupReplacement(replacement, newJob, target.queue, target.shard, ctx);
  insertPreparedJobToShard(newJob, target, ctx, prepared);
  return released;
}

/** Persist and publish a successor while leaving its active predecessor live. */
export function replaceActiveDedupJob(
  activeOwnerId: JobId,
  newJob: Job,
  input: JobInput,
  target: { queue: string; shard: Shard; shardIdx: number },
  options: DedupCommitOptions
): void {
  const { ctx, customId, persist } = options;
  const prepared = prepareJobInsertion(newJob, ctx);
  const admission = admissionMetadata(customId, prepared);
  if (persist) persist(admission);
  else ctx.storage?.transferActiveDedupJob(activeOwnerId, newJob, input.durable, admission);

  commitCustomIdAdmission(input, customId, ctx);
  target.shard.clearPendingDedupNextJob(activeOwnerId);
  const activeJob = ctx.getActiveJob?.(activeOwnerId);
  if (activeJob?.deduplicationNextJob !== undefined) {
    delete activeJob.deduplicationNextJob;
    ctx.storage?.updateJobOptions(activeJob);
  }
  if (newJob.uniqueKey) {
    target.shard.releaseUniqueKeyIfOwned(target.queue, newJob.uniqueKey, activeOwnerId);
    target.shard.registerUniqueKeyWithTtl(
      target.queue,
      newJob.uniqueKey,
      newJob.id,
      newJob.deduplicationTtl ?? undefined
    );
  }
  insertPreparedJobToShard(newJob, target, ctx, prepared);
}
