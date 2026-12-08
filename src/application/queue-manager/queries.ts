import type { Job, JobId } from '../../domain/types/job';
import type { LockGuard } from '../../shared/lock';
import { processingShardIndex, shardIndex } from '../../shared/hash';
import * as queueControl from '../operations/queueControl';
import * as queryOps from '../operations/queryOperations';
import {
  assertFlowParentOwnership,
  backpatchDeclaredFlowChild,
  canAcceptRemovedFlowChild,
  flowChildFailureError,
  isDeclaredFlowChild,
} from '../flowParentBackpatch';
import { commitParentLink, parentLinkState, prepareParentLink } from '../operations/parentLink';
import { QueueManagerLocks } from './locks';
import { isDependencyComplete, loadColdDependencyCompletions } from '../dependencyCompletions';

export class QueueManagerQueries extends QueueManagerLocks {
  async getJob(jobId: JobId): Promise<Job | null> {
    return queryOps.getJob(jobId, this.contextFactory.getQueryContext());
  }

  async getJobState(jobId: JobId): Promise<string> {
    return queryOps.getJobState(jobId, this.contextFactory.getQueryContext());
  }

  getResult(jobId: JobId): unknown {
    return queryOps.getJobResult(jobId, this.contextFactory.getQueryContext());
  }

  /**
   * The completion lookup (WaitJob, the embedded wait reader): distinguishes a completed
   * generation from a valid undefined result, including cold SQLite completions. A job
   * removed on completion answers from its retained result (`removedResults`, memory
   * only, short-lived) while no current generation holds the ID.
   */
  async getCompletionAsync(jobId: JobId): Promise<{ found: boolean; result: unknown }> {
    const state = this.completionState(jobId);
    if (state === 'completed') {
      return {
        found: true,
        result: queryOps.getJobResult(jobId, this.contextFactory.getQueryContext()),
      };
    }
    const removed = state === null ? this.removedResults.lookup(jobId) : undefined;
    return removed ? { found: true, result: removed.result } : { found: false, result: undefined };
  }

  /**
   * Async result port used by transports (GetResult); memory and SQLite remain
   * synchronous internally. It reads completed jobs only, as before: the retained result
   * of a job removed on completion answers the completion lookup, not GetResult.
   */
  async getResultAsync(jobId: JobId): Promise<unknown> {
    return this.completionState(jobId) === 'completed'
      ? queryOps.getJobResult(jobId, this.contextFactory.getQueryContext())
      : undefined;
  }

  private completionState(jobId: JobId): string | null {
    const location = this.jobIndex.get(jobId);
    if (location) return location.type;
    if (this.completedJobs.has(jobId)) return 'completed';
    if (!this.storage) return null;
    if (this.storage.hasDlqEntry(jobId)) return 'dlq';
    // Keep the state and result reads synchronous so ID reuse cannot interleave.
    return this.storage.getBufferedJobState(jobId) ?? this.storage.getJobStateRaw(jobId);
  }

  async getChildrenValues(parentJobId: JobId): Promise<Record<string, unknown>> {
    const job = await this.getJob(parentJobId);
    if (!job?.childrenIds || job.childrenIds.length === 0) return {};

    const ctx = this.contextFactory.getQueryContext();
    const results: Record<string, unknown> = {};
    for (const childId of job.childrenIds) {
      const result = queryOps.getJobResult(childId, ctx);
      if (result !== undefined) {
        const childJob = await this.getJob(childId);
        results[childJob ? `${childJob.queue}:${childId}` : childId] = result;
      }
    }
    return results;
  }

  async updateJobParent(childJobId: JobId, parentJobId: JobId): Promise<void> {
    if (childJobId === parentJobId) throw new Error('A flow job cannot be its own parent');
    let childJob = await this.getJob(childJobId);
    const parentJob = await this.getJob(parentJobId);
    if (!childJob) {
      if (canAcceptRemovedFlowChild(parentJob, childJobId, this.depCompletions)) return;
      throw new Error(`Child job not found: ${String(childJobId)}`);
    }
    if (!parentJob) throw new Error(`Parent job not found: ${String(parentJobId)}`);
    assertFlowParentOwnership(childJob, parentJobId);

    if (isDeclaredFlowChild(parentJob, childJobId)) {
      childJob = await backpatchDeclaredFlowChild(childJob, parentJob, {
        storage: this.storage,
        customIdLock: this.customIdLock,
        shards: this.shards,
        shardLocks: this.shardLocks,
        processingShards: this.processingShards,
        processingLocks: this.processingLocks,
        jobIndex: this.jobIndex,
        completedJobsData: this.completedJobsData,
        depCompletions: this.depCompletions,
      });
    } else {
      const parentLocation = this.jobIndex.get(parentJobId);
      if (parentLocation?.type !== 'queue') {
        throw new Error(`Parent job ${String(parentJobId)} is not linkable`);
      }
      const childLocation = this.jobIndex.get(childJobId);
      const shardIndexes = [
        ...new Set([shardIndex(childJob.queue), shardIndex(parentJob.queue)]),
      ].sort((a, b) => a - b);
      const processingIndexes =
        childLocation?.type === 'processing' ? [processingShardIndex(childJobId)] : [];
      const guards: LockGuard[] = [await this.customIdLock.acquireWrite()];
      try {
        for (const index of shardIndexes) guards.push(await this.shardLocks[index].acquireWrite());
        for (const index of processingIndexes) {
          guards.push(await this.processingLocks[index].acquireWrite());
        }
        if (this.jobIndex.get(parentJobId)?.type !== 'queue') {
          throw new Error(`Parent job ${String(parentJobId)} changed state while linking`);
        }

        const pushContext = this.contextFactory.getPushContext();
        const stored = loadColdDependencyCompletions([childJobId], pushContext);
        const childFinished = isDependencyComplete(childJobId, pushContext, stored);
        const plan = prepareParentLink(childJob, pushContext, childFinished, parentJobId);
        this.storage?.updateFlowLink(
          plan.linkedChild,
          plan.linkedParent,
          parentLinkState(plan),
          plan.completionPins
        );
        commitParentLink(plan, pushContext);
      } finally {
        for (let index = guards.length - 1; index >= 0; index--) guards[index].release();
      }
    }

    const childLocation = this.jobIndex.get(childJobId);
    const childFailureError =
      childLocation?.type === 'dlq'
        ? (flowChildFailureError(childJob, this.shards) ?? 'Child job failed')
        : 'Child job failed';
    if (childLocation?.type === 'dlq' && childJob.failParentOnFailure) {
      await this.moveParentToFailed(parentJobId, childJob, childFailureError);
    }
    if (
      childLocation?.type === 'dlq' &&
      (childJob.removeDependencyOnFailure ||
        childJob.ignoreDependencyOnFailure ||
        childJob.continueParentOnFailure)
    ) {
      await this.onChildDependencyOption(childJob, childFailureError);
    }
  }

  getJobByCustomId(customId: string): Job | null {
    return queryOps.getJobByCustomId(customId, this.contextFactory.getQueryContext());
  }

  getProgress(jobId: JobId) {
    return queryOps.getJobProgress(jobId, this.contextFactory.getQueryContext());
  }

  count(queue: string): number {
    return queueControl.getQueueCount(queue, this.contextFactory.getQueueControlContext());
  }

  protected async moveParentToFailed(
    _parentId: JobId,
    _childJob: Job,
    _error: string | undefined
  ): Promise<void> {
    throw new Error('QueueManager flow module is not initialized');
  }

  protected async onChildDependencyOption(
    _childJob: Job,
    _error: string | undefined
  ): Promise<void> {
    throw new Error('QueueManager flow options module is not initialized');
  }
}
