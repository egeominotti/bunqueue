import type { TransactionSQL } from 'bun';
import { DEFAULT_DLQ_CONFIG } from '../../../domain/types/dlq';
import { DEFAULT_STALL_CONFIG } from '../../../domain/types/stall';
import type { GroupPullOptions } from '../../../domain/types/group';
import type { PullFilterOptions } from '../../../domain/types/pullFilter';
import { LRUMap } from '../../../shared/lruMap';
import { claimPostgresCandidates } from './claimBatch';
import { decodePostgresValue } from './codec';
import { databaseNow, type PostgresContext } from './context';
import { expirePendingPostgresJobs } from './expiry';
import { repairResolvedPostgresDependencyConsumers } from './dependencyPromotion';
import type { ClaimedPostgresJob, PostgresQueueState } from './types';
import { lockPostgresBrokerSession } from './brokerSessions';
import { runPostgresTransactionWithRetry } from './transactionRetry';
import { hasClaimablePostgresGroup, hasMinReadyPostgresJobs } from './claimReadiness';
import {
  countPostgresActiveJobs,
  nextPostgresGroupConcurrencyExpiryMs,
  refreshPostgresConcurrencyLimit,
  refreshPostgresRateWindow,
} from './concurrencyWake';
import { nextPostgresGroupBatchWakeMs } from './groupBatchWake';
import {
  ensurePostgresGroupStates,
  recordPostgresWorkerGroupConcurrency,
  refreshPostgresGroupRateWindows,
} from './groupClaims';

interface QueueStateRow {
  queue: string;
  paused: boolean;
  rate_limit: number | string | bigint | null;
  rate_duration_ms: number | string | bigint | null;
  rate_window_started_at: number | string | bigint | null;
  rate_expires_at: number | string | bigint | null;
  rate_count: number | string | bigint;
  concurrency_limit: number | null;
  concurrency_expires_at: number | string | bigint | null;
  stall_config: Uint8Array | null;
  dlq_config: Uint8Array | null;
  group_sequence: number | string | bigint;
}

interface ClaimQueueState extends PostgresQueueState {
  readonly groupSequence: number;
}

function toQueueState(row: QueueStateRow): ClaimQueueState {
  return {
    queue: row.queue,
    paused: row.paused,
    rateLimit: row.rate_limit === null ? null : Number(row.rate_limit),
    rateDurationMs: row.rate_duration_ms === null ? null : Number(row.rate_duration_ms),
    rateWindowStartedAt:
      row.rate_window_started_at === null ? null : Number(row.rate_window_started_at),
    rateExpiresAt: row.rate_expires_at === null ? null : Number(row.rate_expires_at),
    rateCount: Number(row.rate_count),
    concurrencyLimit: row.concurrency_limit,
    concurrencyExpiresAt:
      row.concurrency_expires_at === null ? null : Number(row.concurrency_expires_at),
    stallConfig: decodePostgresValue(row.stall_config, DEFAULT_STALL_CONFIG, 'stallConfig'),
    dlqConfig: decodePostgresValue(row.dlq_config, DEFAULT_DLQ_CONFIG, 'dlqConfig'),
    groupSequence: Number(row.group_sequence),
  };
}

async function lockQueueState(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  exclusive: boolean
): Promise<ClaimQueueState> {
  const select = async () =>
    exclusive
      ? await tx<QueueStateRow[]>`
          SELECT queue, paused, rate_limit, rate_duration_ms, rate_window_started_at,
                 rate_expires_at, rate_count, concurrency_limit, concurrency_expires_at,
                 stall_config, dlq_config, group_sequence
          FROM bunqueue_queue_state
          WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
          FOR UPDATE
        `
      : await tx<QueueStateRow[]>`
          SELECT queue, paused, rate_limit, rate_duration_ms, rate_window_started_at,
                 rate_expires_at, rate_count, concurrency_limit, concurrency_expires_at,
                 stall_config, dlq_config, group_sequence
          FROM bunqueue_queue_state
          WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
          FOR SHARE
        `;
  let rows = await select();
  if (rows.length === 0) {
    await tx`
      INSERT INTO bunqueue_queue_state (namespace, queue)
      VALUES (${ctx.config.namespace}, ${queue})
      ON CONFLICT DO NOTHING
    `;
    rows = await select();
  }
  const [row] = rows;
  if (!row) throw new Error(`Missing PostgreSQL queue state for ${queue}`);
  return toQueueState(row);
}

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
  await expirePendingPostgresJobs(ctx, queue);

  const claimWithLock = async (
    exclusive: boolean
  ): Promise<{
    claimed: ClaimedPostgresJob[];
    retryExclusive: boolean;
    wakeDelayMs: number | null;
  }> =>
    await runPostgresTransactionWithRetry(ctx, async (tx) => {
      await lockPostgresBrokerSession(tx, ctx);
      const now = await databaseNow(tx);
      const eligibleBefore = minWaitMs > 0 ? now - minWaitMs : now;
      let state = await lockQueueState(tx, ctx, queue, exclusive);
      if (
        !exclusive &&
        (state.rateLimit !== null || state.concurrencyLimit !== null || minWaiting > 0)
      ) {
        return { claimed: [], retryExclusive: true, wakeDelayMs: null };
      }
      if (exclusive) {
        state = await refreshPostgresRateWindow(tx, ctx, state, now);
        state = await refreshPostgresConcurrencyLimit(tx, ctx, state, now);
      }
      if (state.paused) return { claimed: [], retryExclusive: false, wakeDelayMs: null };
      const active =
        state.concurrencyLimit === null ? 0 : await countPostgresActiveJobs(tx, ctx, queue);
      const concurrencyCapacity =
        state.concurrencyLimit === null ? count : Math.max(0, state.concurrencyLimit - active);
      const rateBudget =
        state.rateLimit === null ? null : Math.max(0, state.rateLimit - state.rateCount);
      if (rateBudget !== null && rateBudget <= 0) {
        return { claimed: [], retryExclusive: false, wakeDelayMs: null };
      }
      const capacity =
        rateBudget === null
          ? Math.min(count, concurrencyCapacity)
          : Math.min(count, concurrencyCapacity, rateBudget);
      if (capacity <= 0) {
        const wakeDelayMs =
          onWakeDelay &&
          concurrencyCapacity <= 0 &&
          state.concurrencyLimit !== null &&
          state.concurrencyExpiresAt !== null &&
          state.concurrencyExpiresAt > now
            ? Math.max(1, state.concurrencyExpiresAt - now)
            : null;
        return { claimed: [], retryExclusive: false, wakeDelayMs };
      }

      await repairResolvedPostgresDependencyConsumers(tx, ctx, queue, now);
      if (
        minWaiting > 0 &&
        !(await hasMinReadyPostgresJobs(tx, ctx, queue, now, minWaiting, pullTags))
      ) {
        return { claimed: [], retryExclusive: false, wakeDelayMs: null };
      }
      const hasGroups = await hasClaimablePostgresGroup(
        tx,
        ctx,
        queue,
        now,
        eligibleBefore,
        pullTags
      );
      if (!exclusive && hasGroups) return { claimed: [], retryExclusive: true, wakeDelayMs: null };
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
      const { claimed, claimedWeight } = await claimPostgresCandidates(tx, ctx, {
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
      if (state.rateLimit !== null && claimedWeight > 0) {
        await tx`
          UPDATE bunqueue_queue_state
          SET rate_count = rate_count + ${claimedWeight}
          WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
        `;
      }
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
      return { claimed, retryExclusive: false, wakeDelayMs };
    });

  const hints = getExclusiveQueueHints(ctx);
  const startExclusive =
    minWaiting > 0 || typeof groupOptions?.affinity === 'string' || hints.has(queue);
  const firstAttempt = await claimWithLock(startExclusive);
  const finalAttempt = firstAttempt.retryExclusive
    ? (hints.set(queue, true), await claimWithLock(true))
    : firstAttempt;
  if (finalAttempt.wakeDelayMs !== null) onWakeDelay?.(finalAttempt.wakeDelayMs);
  return finalAttempt.claimed;
}
