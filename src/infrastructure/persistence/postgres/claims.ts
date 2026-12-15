import type { GroupPullOptions } from '../../../domain/types/group';
import type { PullFilterOptions } from '../../../domain/types/pullFilter';
import {
  hasDeferredFailure,
  MAX_DEFERRED_FAILURE_SKIPS,
} from '../../../application/operations/pullClaimHelpers';
import { LRUMap } from '../../../shared/lruMap';
import { claimPostgresCandidates } from './claimBatch';
import { executeClaimPreamble } from './claimPreamble';
import { hasClaimablePostgresGroup, hasMinReadyPostgresJobs } from './claimReadiness';
import {
  nextPostgresGroupConcurrencyExpiryMs,
  refreshPostgresConcurrencyLimit,
  refreshPostgresRateWindow,
} from './concurrencyWake';
import type { PostgresContext } from './context';
import { repairResolvedPostgresDependencyConsumers } from './dependencyPromotion';
import { expirePendingPostgresJobs } from './expiry';
import { nextPostgresGroupBatchWakeMs } from './groupBatchWake';
import {
  ensurePostgresGroupStates,
  recordPostgresWorkerGroupConcurrency,
  refreshPostgresGroupRateWindows,
} from './groupClaims';
import { failPostgresJob } from './outcomes';
import { runPostgresTransactionWithRetry } from './transactionRetry';
import type { ClaimedPostgresJob } from './types';

const MAX_EXCLUSIVE_QUEUE_HINTS = 4_096;
const exclusiveQueueHints = new WeakMap<PostgresContext, LRUMap<string, true>>();

function getExclusiveQueueHints(ctx: PostgresContext): LRUMap<string, true> {
  let hints = exclusiveQueueHints.get(ctx);
  if (!hints) {
    hints = new LRUMap<string, true>(MAX_EXCLUSIVE_QUEUE_HINTS);
    exclusiveQueueHints.set(ctx, hints);
  }
  return hints;
}

interface ClaimAttemptResult {
  readonly claimed: ClaimedPostgresJob[];
  readonly retryExclusive: boolean;
  readonly expiredTtl: boolean;
  readonly wakeDelayMs: number | null;
}

export async function claimPostgresJobs(
  ctx: PostgresContext,
  input: {
    queue: string;
    count: number;
    owner: string;
    leaseDurationMs: number;
    groupOptions?: GroupPullOptions;
    pullFilter?: PullFilterOptions;
    processedBy?: string;
    onWakeDelay?: (delayMs: number) => void;
  }
): Promise<ClaimedPostgresJob[]> {
  const {
    queue,
    count,
    owner,
    leaseDurationMs,
    groupOptions,
    pullFilter,
    processedBy,
    onWakeDelay,
  } = input;
  if (count <= 0) return [];
  const minWaitMs = pullFilter?.minWaitMs ?? 0;
  const minWaiting = pullFilter?.minWaiting ?? 0;
  const pullTags = pullFilter?.tags && pullFilter.tags.length > 0 ? pullFilter.tags : undefined;

  const claimWithLock = async (
    exclusive: boolean,
    checkExpiry: boolean,
    requestedCount: number
  ): Promise<ClaimAttemptResult> =>
    await runPostgresTransactionWithRetry(ctx, async (tx) => {
      const preamble = await executeClaimPreamble(tx, ctx, {
        queue,
        exclusive,
        minWaitMs,
        tags: pullTags,
      });
      if (checkExpiry && preamble.hasExpiredTtl) {
        return { claimed: [], retryExclusive: false, expiredTtl: true, wakeDelayMs: null };
      }
      const now = preamble.now;
      const eligibleBefore = minWaitMs > 0 ? now - minWaitMs : now;
      let state = preamble.state;
      if (
        !exclusive &&
        (state.rateLimit !== null || state.concurrencyLimit !== null || minWaiting > 0)
      ) {
        return { claimed: [], retryExclusive: true, expiredTtl: false, wakeDelayMs: null };
      }
      if (exclusive) {
        state = await refreshPostgresRateWindow(tx, ctx, state, now);
        state = await refreshPostgresConcurrencyLimit(tx, ctx, state, now);
      }
      if (state.paused) {
        return { claimed: [], retryExclusive: false, expiredTtl: false, wakeDelayMs: null };
      }
      const active = state.concurrencyLimit === null ? 0 : preamble.activeCount;
      const concurrencyCapacity =
        state.concurrencyLimit === null
          ? requestedCount
          : Math.max(0, state.concurrencyLimit - active);
      const rateBudget =
        state.rateLimit === null ? null : Math.max(0, state.rateLimit - state.rateCount);
      if (rateBudget !== null && rateBudget <= 0) {
        return { claimed: [], retryExclusive: false, expiredTtl: false, wakeDelayMs: null };
      }
      const capacity =
        rateBudget === null
          ? Math.min(requestedCount, concurrencyCapacity)
          : Math.min(requestedCount, concurrencyCapacity, rateBudget);
      if (capacity <= 0) {
        const wakeDelayMs =
          onWakeDelay &&
          concurrencyCapacity <= 0 &&
          state.concurrencyLimit !== null &&
          state.concurrencyExpiresAt !== null &&
          state.concurrencyExpiresAt > now
            ? Math.max(1, state.concurrencyExpiresAt - now)
            : null;
        return { claimed: [], retryExclusive: false, expiredTtl: false, wakeDelayMs };
      }

      const repaired = preamble.hasWaitingChildren
        ? await repairResolvedPostgresDependencyConsumers(tx, ctx, queue, now)
        : [];
      if (
        minWaiting > 0 &&
        !(await hasMinReadyPostgresJobs(tx, ctx, queue, now, minWaiting, pullTags))
      ) {
        return { claimed: [], retryExclusive: false, expiredTtl: false, wakeDelayMs: null };
      }
      const hasGroups =
        repaired.length > 0
          ? await hasClaimablePostgresGroup(tx, ctx, queue, now, eligibleBefore, pullTags)
          : preamble.hasClaimableGroup;
      if (!exclusive && hasGroups) {
        return { claimed: [], retryExclusive: true, expiredTtl: false, wakeDelayMs: null };
      }
      const hints = getExclusiveQueueHints(ctx);
      if (exclusive) {
        if (state.rateLimit === null && state.concurrencyLimit === null && !hasGroups) {
          hints.delete(queue);
        } else {
          hints.set(queue, true);
        }
      }
      let groupSequence = state.groupSequence;
      if (hasGroups) {
        groupSequence = await ensurePostgresGroupStates(tx, ctx, queue, groupSequence);
        await refreshPostgresGroupRateWindows(tx, ctx, queue, groupOptions, now);
        await recordPostgresWorkerGroupConcurrency(tx, ctx, queue, groupOptions);
      }
      const { claimed } = await claimPostgresCandidates(tx, ctx, {
        queue,
        capacity,
        owner,
        processedBy,
        requestedLeaseMs: leaseDurationMs,
        now,
        eligibleBefore,
        groupOptions,
        groupSequence,
        includeGroups: hasGroups,
        hasLifo: repaired.length > 0 ? undefined : preamble.hasLifo,
        tags: pullTags,
        queueRateBudget:
          state.rateLimit === null
            ? undefined
            : {
                limit: state.rateLimit,
                remaining: rateBudget!,
                allowOversize: state.rateCount === 0,
              },
      });
      let wakeDelayMs =
        claimed.length === 0 && onWakeDelay && hasGroups && groupOptions?.concurrency !== undefined
          ? await nextPostgresGroupConcurrencyExpiryMs(
              tx,
              ctx,
              queue,
              now,
              groupOptions.concurrency,
              groupOptions.affinity
            )
          : null;
      if (
        claimed.length === 0 &&
        onWakeDelay &&
        groupOptions?.batch !== undefined &&
        groupOptions.affinity === undefined
      ) {
        const batchWakeMs = await nextPostgresGroupBatchWakeMs(tx, ctx, {
          queue,
          now,
          eligibleBefore,
          minWaitMs,
          hasGroups,
          groupOptions,
          tags: pullTags,
        });
        if (batchWakeMs !== null) {
          wakeDelayMs = wakeDelayMs === null ? batchWakeMs : Math.min(wakeDelayMs, batchWakeMs);
        }
      }
      return { claimed, retryExclusive: false, expiredTtl: false, wakeDelayMs };
    });

  const hints = getExclusiveQueueHints(ctx);
  let exclusive = minWaiting > 0 || typeof groupOptions?.affinity === 'string' || hints.has(queue);
  const collected: ClaimedPostgresJob[] = [];
  let remaining = count;
  let deferredSkips = 0;

  while (remaining > 0 && deferredSkips < MAX_DEFERRED_FAILURE_SKIPS) {
    let expiryChecked = false;
    let finalAttempt: ClaimAttemptResult;
    while (true) {
      finalAttempt = await claimWithLock(exclusive, !expiryChecked, remaining);
      if (finalAttempt.expiredTtl && !expiryChecked) {
        expiryChecked = true;
        await expirePendingPostgresJobs(ctx, queue);
        continue;
      }
      if (finalAttempt.retryExclusive && !exclusive) {
        hints.set(queue, true);
        exclusive = true;
        continue;
      }
      break;
    }
    if (finalAttempt.claimed.length === 0) {
      if (collected.length === 0 && finalAttempt.wakeDelayMs !== null) {
        onWakeDelay?.(finalAttempt.wakeDelayMs);
      }
      break;
    }
    let skipped = 0;
    for (const item of finalAttempt.claimed) {
      if (hasDeferredFailure(item.job)) {
        await failPostgresJob(ctx, {
          id: item.job.id,
          token: item.token,
          error: item.job.deferredFailure,
          unrecoverable: true,
          clearDeferredFailure: true,
        });
        skipped++;
        deferredSkips++;
      } else {
        collected.push(item);
        remaining--;
      }
    }
    if (skipped === 0) break;
  }
  return collected;
}
