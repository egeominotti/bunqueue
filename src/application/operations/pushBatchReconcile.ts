/**
 * Reconciles forward dependencies inside `pushJobBatch` when a later item in
 * the same batch retires and reuses a previously completed `customId` (P4-4).
 * Mirrors PostgreSQL `reconcilePostgresSerialAdmissions`.
 */

import type { Shard } from '../../domain/queue/shard';
import type { Job, JobId } from '../../domain/types/job';
import type { PushContext } from './pushContext';

export interface BatchPendingInsert {
  job: Job;
  durable: boolean;
  storageHandled: boolean;
  superseded: boolean;
}

/**
 * Demote any accepted queued job in this batch whose `dependsOn` includes an ID
 * whose earlier completion was retired by a later item in the same batch.
 * Returns the number of jobs moved out of the ready queue into `waitingDeps`.
 */
export function reconcileRetiredBatchDeps(
  queue: string,
  shard: Shard,
  jobsToInsert: readonly BatchPendingInsert[],
  retiredCompletedIds: ReadonlySet<JobId>,
  ctx: PushContext
): number {
  if (retiredCompletedIds.size === 0) return 0;

  let demoted = 0;
  const priorityQueue = shard.getQueue(queue);

  for (const pending of jobsToInsert) {
    if (pending.superseded) continue;
    const job = pending.job;
    if (job.dependsOn.length === 0) continue;
    if (!job.dependsOn.some((dep) => retiredCompletedIds.has(dep))) continue;
    if (!priorityQueue.find(job.id)) continue;

    if (job.timeline.length > 0) {
      job.timeline[0] = { state: 'waiting-children', timestamp: job.timeline[0].timestamp };
    } else {
      job.timeline.push({ state: 'waiting-children', timestamp: job.createdAt });
    }

    const pins = [...new Set(job.dependsOn)].filter((dep) => ctx.depCompletions?.has(dep) ?? false);
    if (pending.storageHandled) {
      ctx.storage?.updateFlowParentResolution(job, 'waiting-children');
      if (pins.length > 0) ctx.storage?.pinDependencyCompletionsBatch(pins);
    } else if (pins.length > 0) {
      ctx.storage?.pinDependencyCompletionsBatch(pins);
    }

    priorityQueue.remove(job.id);
    shard.decrementQueued(job.id);
    shard.removeFromTemporalIndex(job.id);
    shard.waitingDeps.set(job.id, job);
    shard.registerDependencies(job.id, job.dependsOn);
    for (const pin of pins) ctx.depCompletions?.pin(pin);
    demoted++;
  }

  return demoted;
}
