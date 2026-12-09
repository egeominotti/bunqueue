import { resolveJobWeight } from '../../../domain/types/jobWeight';
import type { GroupConcurrencyLimiter } from '../groupConcurrency';
import type { WorkerDelivery } from './state';

export interface BatchAssemblyInput {
  first: WorkerDelivery;
  maxBatchSize: number;
  rateMax: number;
  groupAffinity: boolean;
  groupLimiter: GroupConcurrencyLimiter | null;
  getBufferedJob: () => WorkerDelivery | null;
  requeueItem: (item: WorkerDelivery) => void;
}

export interface BatchAssemblyResult {
  deliveries: WorkerDelivery[];
  batchCost: number;
  weightCapped: boolean;
}

/** Pull compatible buffered jobs into a native batch within size, weight, and group limits. */
export function assembleWorkerBatch(input: BatchAssemblyInput): BatchAssemblyResult {
  const { first, maxBatchSize, rateMax, groupAffinity, groupLimiter, getBufferedJob, requeueItem } =
    input;
  const deliveries = [first];
  let batchCost = resolveJobWeight(first.job);
  let weightCapped = batchCost >= rateMax;
  const deferred: WorkerDelivery[] = [];
  const groupId = first.job.groupId;
  const batchGroupCounts = groupLimiter ? new Map<string, number>() : null;
  if (groupLimiter && batchGroupCounts) {
    const firstGroup = groupLimiter.getGroupValue(first.job);
    if (firstGroup !== null) batchGroupCounts.set(firstGroup, 1);
  }

  while (!weightCapped && deliveries.length < maxBatchSize) {
    const candidate = getBufferedJob();
    if (!candidate) break;
    if (groupAffinity && candidate.job.groupId !== groupId) {
      deferred.push(candidate);
      continue;
    }
    let candidateGroup: string | null = null;
    if (groupLimiter && batchGroupCounts) {
      candidateGroup = groupLimiter.getGroupValue(candidate.job);
      if (candidateGroup !== null) {
        const used =
          groupLimiter.getGroupCount(candidateGroup) + (batchGroupCounts.get(candidateGroup) ?? 0);
        if (used >= groupLimiter.getMax()) {
          deferred.push(candidate);
          continue;
        }
      }
    }
    const candidateWeight = resolveJobWeight(candidate.job);
    if (batchCost + candidateWeight > rateMax) {
      deferred.push(candidate);
      weightCapped = true;
      break;
    }
    if (candidateGroup !== null && batchGroupCounts) {
      batchGroupCounts.set(candidateGroup, (batchGroupCounts.get(candidateGroup) ?? 0) + 1);
    }
    deliveries.push(candidate);
    batchCost += candidateWeight;
    if (batchCost >= rateMax) weightCapped = true;
  }

  for (let index = deferred.length - 1; index >= 0; index--) requeueItem(deferred[index]);
  return { deliveries, batchCost, weightCapped };
}
