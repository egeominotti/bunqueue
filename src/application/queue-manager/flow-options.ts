import { queueJobLocation } from '../../domain/queue/jobLocation';
import { cloneJob, type Job, type JobId } from '../../domain/types/job';
import { EventType } from '../../domain/types/queue';
import { shardIndex } from '../../shared/hash';
import { withWriteLock } from '../../shared/lock';
import {
  hasUnfinishedDependency,
  isDependencyComplete,
  loadColdDependencyCompletions,
} from '../dependencyCompletions';
import { QueueManagerFlowFailures } from './flow-failures';

export class QueueManagerFlowOptions extends QueueManagerFlowFailures {
  protected override async onChildDependencyOption(
    childJob: Job,
    error: string | undefined
  ): Promise<void> {
    if (!childJob.parentId) return;
    if (childJob.continueParentOnFailure) {
      await this.continueParentOnChildFailure(childJob, error);
    } else {
      await this.removeChildFromParentDeps(childJob, error, childJob.ignoreDependencyOnFailure);
    }
  }

  protected async continueParentOnChildFailure(
    childJob: Job,
    error: string | undefined
  ): Promise<void> {
    const parentId = childJob.parentId;
    if (!parentId) return;
    const parentJob = await this.getJob(parentId);
    const parentLoc = this.jobIndex.get(parentId);
    if (!parentJob || (parentLoc?.type !== 'queue' && parentLoc?.type !== 'processing')) {
      if (String(parentId) !== 'pending') this.storage?.deleteFlowFailure(parentId, childJob.id);
      return;
    }

    const childKey = `${childJob.queue}:${childJob.id}`;
    const index = shardIndex(parentJob.queue);
    let releasedDependencies: JobId[] = [];
    let updated = false;
    await withWriteLock(this.shardLocks[index], () => {
      const currentType = this.jobIndex.get(parentId)?.type;
      if (currentType !== 'queue' && currentType !== 'processing') {
        this.storage?.deleteFlowFailure(parentId, childJob.id);
        return;
      }
      const existing = this.failedChildrenValues.get(parentId) ?? {};
      existing[childKey] = error ?? 'unknown error';
      this.failedChildrenValues.set(parentId, existing);
      if (currentType !== 'queue') {
        const depIdx = parentJob.dependsOn.indexOf(childJob.id);
        if (depIdx !== -1) {
          parentJob.dependsOn.splice(depIdx, 1);
          this.storage?.updateFlowParentResolution(parentJob);
        }
        return;
      }
      const shard = this.shards[index];
      if (
        shard.waitingDeps.get(parentId) !== parentJob &&
        shard.waitingChildren.get(parentId) !== parentJob
      )
        return;
      releasedDependencies = [...parentJob.dependsOn];
      shard.unregisterDependencies(parentId, releasedDependencies);
      for (const dependency of releasedDependencies) {
        this.dependencyResults.releaseDependency(parentId, dependency);
      }
      (parentJob as { dependsOn: JobId[] }).dependsOn = [];
      this.storage?.updateFlowParentResolution(parentJob);
      updated = true;
    });
    if (!updated) return;
    this.releaseCompletionPins(releasedDependencies);
    await this.promoteParentAfterChildFailure(parentId, parentJob, index);
  }

  protected async promoteParentAfterChildFailure(
    parentId: JobId,
    parentJob: Job,
    index: number
  ): Promise<void> {
    await new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, 0);
      timer.unref?.();
    });

    let promoted = false;
    let releasedDependencies: JobId[] = [];
    await withWriteLock(this.shardLocks[index], () => {
      if (this.jobIndex.get(parentId)?.type !== 'queue') return;
      const shard = this.shards[index];
      if (
        shard.waitingDeps.get(parentId) !== parentJob &&
        shard.waitingChildren.get(parentId) !== parentJob
      )
        return;
      // Another child may have been linked or retried while the failure callback yielded.
      const ctx = this.contextFactory.getPushContext();
      const stored = loadColdDependencyCompletions(parentJob.dependsOn, ctx);
      if (!parentJob.dependsOn.every((id) => isDependencyComplete(id, ctx, stored))) return;
      const now = Date.now();
      const state = parentJob.priority > 0 ? 'prioritized' : 'waiting';
      this.storage?.updateFlowParentResolution(cloneJob(parentJob, { runAt: now }), state);
      releasedDependencies = [...parentJob.dependsOn];
      shard.waitingDeps.delete(parentId);
      shard.unregisterDependencies(parentId, releasedDependencies);
      shard.waitingChildren.delete(parentId);
      const queue = shard.getQueue(parentJob.queue);
      parentJob.runAt = now;
      queue.push(parentJob);
      shard.incrementQueued(parentId, false, parentJob.createdAt, parentJob.queue, now);
      this.jobIndex.set(parentId, queueJobLocation(index, parentJob.queue));
      shard.notify(parentJob.queue);
      promoted = true;
    });
    this.releaseCompletionPins(releasedDependencies);
    if (promoted) {
      this.eventsManager.broadcast({
        eventType: 'waiting' as EventType,
        queue: parentJob.queue,
        jobId: parentId,
        timestamp: Date.now(),
        prev: 'waiting-children',
      });
    }
  }

  protected async removeChildFromParentDeps(
    childJob: Job,
    error: string | undefined,
    storeIgnored: boolean
  ): Promise<void> {
    const parentId = childJob.parentId;
    if (!parentId) return;
    const parentJob = await this.getJob(parentId);
    const parentLoc = this.jobIndex.get(parentId);
    if (!parentJob || (parentLoc?.type !== 'queue' && parentLoc?.type !== 'processing')) {
      if (String(parentId) !== 'pending') this.storage?.deleteFlowFailure(parentId, childJob.id);
      return;
    }

    const index = shardIndex(parentJob.queue);
    let readyToPromote = false;
    let releasedDependency: JobId | null = null;
    await withWriteLock(this.shardLocks[index], () => {
      const currentType = this.jobIndex.get(parentId)?.type;
      if (currentType !== 'queue' && currentType !== 'processing') {
        this.storage?.deleteFlowFailure(parentId, childJob.id);
        return;
      }
      if (storeIgnored) {
        const childKey = `${childJob.queue}:${childJob.id}`;
        const existing = this.ignoredChildrenFailures.get(parentId) ?? {};
        existing[childKey] = error ?? 'unknown error';
        this.ignoredChildrenFailures.set(parentId, existing);
      }
      if (currentType !== 'queue') {
        const depIdx = parentJob.dependsOn.indexOf(childJob.id);
        if (depIdx !== -1) {
          parentJob.dependsOn.splice(depIdx, 1);
          this.storage?.updateFlowParentResolution(parentJob);
        }
        return;
      }
      const shard = this.shards[index];
      if (shard.waitingDeps.get(parentId) !== parentJob) return;
      const dependencyIndex = parentJob.dependsOn.indexOf(childJob.id);
      if (dependencyIndex !== -1) {
        parentJob.dependsOn.splice(dependencyIndex, 1);
        shard.unregisterDependencies(parentId, [childJob.id]);
        releasedDependency = childJob.id;
        this.dependencyResults.releaseDependency(parentId, childJob.id);
        this.storage?.updateFlowParentResolution(parentJob);
      }
      const ctx = this.contextFactory.getPushContext();
      readyToPromote = !hasUnfinishedDependency(parentJob.dependsOn, ctx);
    });
    if (releasedDependency) this.releaseCompletionPins([releasedDependency]);
    if (readyToPromote) {
      await this.promoteParentAfterChildFailure(parentId, parentJob, index);
    }
    if (!storeIgnored) this.storage?.deleteFlowFailure(parentId, childJob.id);
  }
}
