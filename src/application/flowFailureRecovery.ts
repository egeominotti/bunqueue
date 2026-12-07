import type { FlowFailureRecord } from '../domain/types/flow';
import { cloneJob, type Job, type JobId } from '../domain/types/job';
import { FailureReason } from '../domain/types/dlq';
import { failedByChildMessage } from '../domain/job/flowFailureMessage';
import type { JobLocation } from '../domain/types/queue';
import { dlqJobLocation } from '../domain/queue/jobLocation';
import type { Shard } from '../domain/queue/shard';
import type { SqliteStorage } from '../infrastructure/persistence/sqlite';
import { shardIndex } from '../shared/hash';
import type { SetLike } from '../shared/lru';
import type { DependencyResultTracker } from './dependencyResultTracker';
import { persistedJobState } from '../infrastructure/persistence/sqliteSerializer';
import { dependencyReadyState } from './dependencyProcessor';
import { flowFailureRecord } from './flowChildFailure';
import { repairMissingFlowFailures } from './flowFailureRepair';
import {
  type DependencyCompletionTracker,
  isDependencyComplete,
  loadColdDependencyCompletions,
  reconcileDependencyCompletionPins,
} from './dependencyCompletions';

export interface FlowFailureRecoveryContext {
  readonly storage: SqliteStorage;
  readonly shards: Shard[];
  readonly jobIndex: Map<JobId, JobLocation>;
  readonly completedJobs: SetLike<JobId>;
  readonly depCompletions?: DependencyCompletionTracker;
  readonly maxDependencyCompletions: number;
  readonly dependencyResults: DependencyResultTracker;
  readonly failedChildrenValues: Map<JobId, Record<string, string>>;
  readonly ignoredChildrenFailures: Map<JobId, Record<string, string>>;
}

function findQueuedJob(ctx: FlowFailureRecoveryContext, id: JobId): Job | null {
  const location = ctx.jobIndex.get(id);
  if (location?.type !== 'queue') return null;
  const shard = ctx.shards[location.shardIdx];
  return (
    shard.getQueue(location.queueName).find(id) ??
    shard.waitingDeps.get(id) ??
    shard.waitingChildren.get(id) ??
    null
  );
}

function promote(parent: Job, ctx: FlowFailureRecoveryContext): void {
  const idx = shardIndex(parent.queue);
  const shard = ctx.shards[idx];
  const queue = shard.getQueue(parent.queue);
  const queued = queue.find(parent.id);
  const now = Date.now();
  const update = cloneJob(parent, { runAt: queued ? parent.runAt : now });
  // Replaying a failure value for an already runnable retry preserves its stored backoff state.
  const previous = queued ? persistedJobState(parent) : undefined;
  const ready =
    previous === 'waiting' || previous === 'prioritized' || previous === 'delayed'
      ? previous
      : dependencyReadyState(update, now);
  ctx.storage.updateFlowParentResolution(update, ready);
  if (queued) return;
  if (shard.waitingDeps.delete(parent.id)) {
    shard.unregisterDependencies(parent.id, parent.dependsOn);
  }
  shard.waitingChildren.delete(parent.id);
  parent.runAt = update.runAt;
  queue.push(parent);
  shard.incrementQueued(parent.id, false, parent.createdAt, parent.queue, parent.runAt);
  shard.notify(parent.queue);
}

/**
 * The parent has failed terminally itself: its own policy record toward its parent
 * commits with its DLQ move and is returned so the replay applies it in turn.
 */
function failParent(
  parent: Job,
  childId: JobId,
  error: string,
  ctx: FlowFailureRecoveryContext
): FlowFailureRecord | null {
  const shard = ctx.shards[shardIndex(parent.queue)];
  if (shard.waitingDeps.delete(parent.id)) {
    shard.unregisterDependencies(parent.id, parent.dependsOn);
  }
  shard.waitingChildren.delete(parent.id);
  const queued = shard.getQueue(parent.queue).remove(parent.id);
  if (queued) {
    shard.decrementQueued(parent.id);
    shard.removeFromTemporalIndex(parent.id);
  }
  const message = failedByChildMessage(String(childId), error);
  const entry = shard.addToDlq(parent, FailureReason.Unknown, message);
  const flowFailure = flowFailureRecord(parent, message);
  ctx.storage.commitFailedJob(parent.id, entry, flowFailure);
  ctx.jobIndex.set(parent.id, dlqJobLocation(parent.queue));
  ctx.failedChildrenValues.delete(parent.id);
  ctx.ignoredChildrenFailures.delete(parent.id);
  ctx.dependencyResults.releaseConsumer(parent.id);
  return flowFailure;
}

/** Replay the durable flow-failure outbox before workers can observe recovered jobs. */
export function recoverFlowFailures(ctx: FlowFailureRecoveryContext): void {
  // A worklist: a parent failed here appends its own record, so the policy climbs the
  // tree. A failed parent is no longer queued, so each job appends at most one record.
  let records = ctx.storage.loadFlowFailures();
  // Records an older version never wrote are added first, then replayed in order.
  if (repairMissingFlowFailures(ctx, records) > 0) records = ctx.storage.loadFlowFailures();
  for (let position = 0; position < records.length; position++) {
    const record = records[position];
    const parent = findQueuedJob(ctx, record.parentId);
    if (!parent) {
      if (
        String(record.parentId) !== 'pending' &&
        ctx.jobIndex.get(record.parentId)?.type !== 'queue'
      ) {
        ctx.storage.deleteFlowFailure(record.parentId, record.childId);
      }
      continue;
    }

    const childKey = `${record.childQueue}:${String(record.childId)}`;
    if (record.mode === 'fail') {
      const propagated = failParent(parent, record.childId, record.error, ctx);
      ctx.storage.deleteFlowFailure(record.parentId, record.childId);
      if (propagated) records.push(propagated);
      continue;
    }

    if (record.mode === 'continue') {
      const values = ctx.failedChildrenValues.get(parent.id) ?? {};
      values[childKey] = record.error;
      ctx.failedChildrenValues.set(parent.id, values);
      const dependencies = [...parent.dependsOn];
      ctx.shards[shardIndex(parent.queue)].unregisterDependencies(parent.id, dependencies);
      for (const dependency of dependencies) {
        ctx.dependencyResults.releaseDependency(parent.id, dependency);
      }
      (parent as { dependsOn: JobId[] }).dependsOn = [];
      promote(parent, ctx);
      continue;
    }

    if (record.mode === 'ignore') {
      const values = ctx.ignoredChildrenFailures.get(parent.id) ?? {};
      values[childKey] = record.error;
      ctx.ignoredChildrenFailures.set(parent.id, values);
    }

    const dependencyIndex = parent.dependsOn.indexOf(record.childId);
    if (dependencyIndex !== -1) {
      parent.dependsOn.splice(dependencyIndex, 1);
      ctx.shards[shardIndex(parent.queue)].unregisterDependencies(parent.id, [record.childId]);
      ctx.dependencyResults.releaseDependency(parent.id, record.childId);
      ctx.storage.updateFlowParentResolution(parent);
    }
    const stored = loadColdDependencyCompletions(parent.dependsOn, ctx);
    const ready = parent.dependsOn.every((id) => isDependencyComplete(id, ctx, stored));
    if (ready) promote(parent, ctx);
    if (record.mode === 'remove') {
      ctx.storage.deleteFlowFailure(record.parentId, record.childId);
    }
  }
  reconcileDependencyCompletionPins(ctx);
}
