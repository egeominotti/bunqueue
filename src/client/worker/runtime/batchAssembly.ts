import type { GroupPullOptions } from '../../../domain/types/group';
import { resolveJobWeight } from '../../../domain/types/jobWeight';
import type { GroupConcurrencyLimiter } from '../groupConcurrency';
import type { PoolRelease, WorkerPoolLease } from '../poolLease';
import type { WorkerRateLimiter } from '../workerRateLimiter';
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

export interface BatchStartPlanInput {
  first: WorkerDelivery;
  options: { size: number; minSize: number; timeout: number; groupAffinity: boolean };
  rateLimiter: WorkerRateLimiter;
  groupLimiter: GroupConcurrencyLimiter | null;
  poolLease: WorkerPoolLease | null;
  batchWaitDeadline: number | null;
  getBufferedJob: () => WorkerDelivery | null;
  requeueItem: (item: WorkerDelivery) => void;
}

export type BatchStartPlan =
  | { kind: 'refill'; retryDelay: number; nextDeadline: number | null }
  | { kind: 'pool-wait' }
  | { kind: 'rate-limited'; waitSlots: number }
  | { kind: 'ready'; deliveries: WorkerDelivery[]; batchRelease: PoolRelease | null };

function requeueDeliveries(
  deliveries: WorkerDelivery[],
  fromIndex: number,
  requeueItem: (item: WorkerDelivery) => void
): void {
  for (let index = deliveries.length - 1; index >= fromIndex; index--) {
    requeueItem(deliveries[index]);
  }
}

export interface BrokerGroupBatchConfig {
  readonly maxBatchSize: number;
  readonly minSize: number;
  readonly timeoutMs: number;
}

/** Resolve broker-side `group.batch` config when `groupAffinity` can be enforced server-side. */
export function resolveBrokerGroupBatch(
  batch: { size: number; minSize: number; timeout: number; groupAffinity: boolean } | undefined,
  batchAffinity: string | null | undefined,
  groupLimiter: GroupConcurrencyLimiter | null,
  rateMax: number
): BrokerGroupBatchConfig | null {
  if (!batch?.groupAffinity || batchAffinity !== undefined || groupLimiter !== null) return null;
  const maxBatchSize = Math.min(batch.size, rateMax);
  return {
    maxBatchSize,
    minSize: Math.min(batch.minSize, maxBatchSize),
    timeoutMs: batch.timeout,
  };
}

export type PullBatchBudget =
  | { kind: 'proceed'; batchSize: number }
  | { kind: 'rate-limited'; waitSlots: number }
  | { kind: 'deferred' }
  | { kind: 'empty' };

/**
 * Resolve pre-pull batch count and guard broker-side `group.batch` pulls so a pull is
 * never issued with `count < minSize` (preventing client-refill deadlock / HOL stall).
 */
export function resolvePullBatchBudget(input: {
  batch: { size: number; minSize: number; timeout: number; groupAffinity: boolean } | undefined;
  concurrency: number;
  batchSize: number;
  batchAffinity: string | null | undefined;
  groupLimiter: GroupConcurrencyLimiter | null;
  hasBuffered: boolean;
  activeJobs: number;
  pulledCount: number;
  rateMax: number;
  availableRateSlots: number;
  pendingPull: number;
}): PullBatchBudget {
  const {
    batch,
    concurrency,
    batchSize,
    batchAffinity,
    groupLimiter,
    hasBuffered,
    activeJobs,
    pulledCount,
    rateMax,
    availableRateSlots,
    pendingPull,
  } = input;
  const groupBlockedBuffer = groupLimiter !== null && hasBuffered;
  const capacity = batch ? concurrency * batch.size : concurrency;
  const maxGroupBuffered = Math.min(1000, Math.max(capacity * 4, batchSize * 2, 32));
  const leased = groupBlockedBuffer ? activeJobs : pulledCount;
  const bufferRoom = groupBlockedBuffer
    ? Math.max(0, maxGroupBuffered - pulledCount - pendingPull)
    : Infinity;
  const slots = Math.min(capacity - leased - pendingPull, bufferRoom);
  const rateSlots = availableRateSlots - pendingPull;
  const brokerBatch = resolveBrokerGroupBatch(batch, batchAffinity, groupLimiter, rateMax);
  const configured = brokerBatch
    ? brokerBatch.maxBatchSize
    : batch?.groupAffinity && batchAffinity === undefined
      ? 1
      : batchSize;
  const pullSize = Math.min(configured, slots, rateSlots, 1000);
  if (brokerBatch && pullSize < brokerBatch.minSize) {
    if (slots >= brokerBatch.minSize && rateSlots < brokerBatch.minSize && pendingPull === 0) {
      return { kind: 'rate-limited', waitSlots: brokerBatch.minSize };
    }
    return { kind: 'deferred' };
  }
  return pullSize <= 0 ? { kind: 'empty' } : { kind: 'proceed', batchSize: pullSize };
}

/** Clamp long-poll timeout to any active client-side batch wait deadline. */
export function resolvePullPollTimeout(
  poolLease: WorkerPoolLease | null,
  pollTimeout: number,
  batchWaitDeadline: number | null
): number {
  if (poolLease || pollTimeout <= 0) return 0;
  if (batchWaitDeadline === null) return pollTimeout;
  return Math.min(pollTimeout, Math.max(0, Math.ceil(batchWaitDeadline - performance.now())));
}

/** Resolve the `group` payload attached to a worker `PULL`/`PULLB` command. */
export function resolvePullGroupOptions(
  group: GroupPullOptions | undefined,
  batch: { size: number; minSize: number; timeout: number; groupAffinity: boolean } | undefined,
  batchAffinity: string | null | undefined,
  groupLimiter: GroupConcurrencyLimiter | null,
  rateMax: number
): GroupPullOptions | undefined {
  if (batch?.groupAffinity && batchAffinity !== undefined) {
    return { ...group, affinity: batchAffinity };
  }
  const brokerBatch = resolveBrokerGroupBatch(batch, batchAffinity, groupLimiter, rateMax);
  if (brokerBatch) {
    return { ...group, batch: { minSize: brokerBatch.minSize, timeoutMs: brokerBatch.timeoutMs } };
  }
  return group;
}

/** Decide whether a native batch refills, waits on pool/rate-limit, or executes now. */
export function planBatchStart(input: BatchStartPlanInput): BatchStartPlan {
  const { first, options, rateLimiter, groupLimiter, poolLease, getBufferedJob, requeueItem } =
    input;
  const rateMax = rateLimiter.getMaxLimit();
  const maxBatchSize = Math.min(options.size, rateMax);
  const effectiveMinSize = Math.min(options.minSize, maxBatchSize);
  const { deliveries, batchCost, weightCapped } = assembleWorkerBatch({
    first,
    maxBatchSize,
    rateMax,
    groupAffinity: options.groupAffinity,
    groupLimiter,
    getBufferedJob,
    requeueItem,
  });

  const now = performance.now();
  const ignoresMinimum =
    (!options.groupAffinity && deliveries.some(({ job }) => job.groupId)) ||
    (options.groupAffinity && first.brokerBatch === true);
  if (deliveries.length < effectiveMinSize && !ignoresMinimum && !weightCapped) {
    const nextDeadline =
      input.batchWaitDeadline ?? (options.timeout > 0 ? now + options.timeout : null);
    if (nextDeadline === null || now < nextDeadline) {
      requeueDeliveries(deliveries, 0, requeueItem);
      const retryDelay = nextDeadline === null ? 10 : Math.min(10, nextDeadline - now);
      return { kind: 'refill', retryDelay, nextDeadline };
    }
  }
  const batchRelease = poolLease ? poolLease.takeOrAcquireBatchLease() : null;
  if (poolLease && !batchRelease) {
    requeueDeliveries(deliveries, 0, requeueItem);
    return { kind: 'pool-wait' };
  }
  if (!rateLimiter.tryAcquire(batchCost)) {
    if (batchRelease) poolLease!.holdBatchLease(batchRelease);
    requeueDeliveries(deliveries, 1, requeueItem);
    return { kind: 'rate-limited', waitSlots: batchCost };
  }
  return { kind: 'ready', deliveries, batchRelease };
}
