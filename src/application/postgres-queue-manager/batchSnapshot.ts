import type { Job, JobId } from '../../domain/types/job';
import type {
  ClaimedPostgresJob,
  PostgresCompletionResult,
  PostgresDeliveredStoreEvent,
  PostgresJobState,
  PostgresQueueState,
  PostgresStoreEvent,
  PostgresStoredJob,
} from '../../infrastructure/persistence/postgres';
import type { PostgresJobProjection } from '../../infrastructure/persistence/postgres/readModels';
import type { PostgresProjectionRefreshes } from './projectionRefreshes';
import type { PostgresQueueLoads } from './queueLoads';
import type { PostgresQueueSnapshot } from './snapshot';
import type { PostgresStartupEventBuffer } from './startupEventBuffer';

interface BatchCompletionItem {
  readonly id: JobId;
  readonly result?: unknown;
}

interface BatchCompletionTransition {
  readonly applied: boolean;
  readonly job: Job | null;
  readonly state: PostgresJobState | null;
  readonly removed: boolean;
}

export function applyPostgresJobProjection(
  snapshot: PostgresQueueSnapshot,
  activeTokens: Map<JobId, string>,
  id: JobId,
  projection: PostgresJobProjection,
  onDetachClient?: (id: JobId) => void,
  onForgetToken?: (id: JobId) => void
): void {
  snapshot.reconcile(id, projection.row, projection.completion);
  const token = activeTokens.get(id);
  const inactive = projection.row?.state !== 'active';
  if (token && (inactive || projection.row.token !== token)) {
    if (onForgetToken) onForgetToken(id);
    else {
      activeTokens.delete(id);
      onDetachClient?.(id);
    }
  } else if (inactive) {
    onDetachClient?.(id);
  }
}

/** Replace one queue's read model and prune dead local lease tokens for non-kept jobs. */
export function replacePostgresQueueSnapshot(
  snapshot: PostgresQueueSnapshot,
  activeTokens: Map<JobId, string>,
  queue: string,
  rows: readonly PostgresStoredJob[],
  state: PostgresQueueState,
  results: readonly PostgresCompletionResult[],
  keep: (id: JobId) => boolean,
  onDetachClient?: (id: JobId) => void,
  completedCount?: number,
  onForgetToken?: (id: JobId) => void
): void {
  const priorQueueIds = new Set<JobId>();
  for (const id of activeTokens.keys()) {
    if (snapshot.get(id)?.job.queue === queue) priorQueueIds.add(id);
  }
  for (const id of snapshot.ids(queue, ['active'])) priorQueueIds.add(id);
  snapshot.replaceQueue(queue, rows, state, results, keep, completedCount);
  const pruneIfStale = (id: JobId, row: PostgresStoredJob | null): void => {
    if (keep(id)) return;
    const token = activeTokens.get(id);
    const inactive = row?.state !== 'active';
    if (token && (inactive || row.token !== token)) {
      if (onForgetToken) onForgetToken(id);
      else {
        activeTokens.delete(id);
        onDetachClient?.(id);
      }
    } else if (inactive) {
      onDetachClient?.(id);
    }
  };
  for (const id of priorQueueIds) pruneIfStale(id, snapshot.get(id));
  for (const row of rows) pruneIfStale(row.job.id, row);
}

/** Build the snapshot row for a newly admitted waiting/delayed/prioritized job. */
export function buildAdmittedSnapshotRow(job: Job, state: PostgresJobState): PostgresStoredJob {
  return {
    job,
    state,
    result: undefined,
    error: null,
    dlqEntry: null,
    dlqRetryState: null,
    token: null,
    leaseOwner: null,
    leaseBrokerId: null,
    leaseUntil: null,
    leaseDurationMs: null,
    leaseRenewals: 0,
    version: 0,
  };
}

/** Build the active snapshot row for a newly claimed job. */
export function buildClaimedSnapshotRow(
  claimed: ClaimedPostgresJob,
  current: PostgresStoredJob | undefined
): PostgresStoredJob {
  return {
    job: claimed.job,
    state: 'active',
    result: undefined,
    error: null,
    dlqEntry: null,
    dlqRetryState: current?.dlqRetryState ?? null,
    token: claimed.token,
    leaseOwner: claimed.owner,
    leaseBrokerId: claimed.brokerId,
    leaseUntil: claimed.leaseUntil,
    leaseDurationMs: claimed.leaseDurationMs ?? null,
    leaseRenewals: 0,
    version: (current?.version ?? 0) + 1,
  };
}

/** Build the updated stored-job snapshot row from a journal event. */
export function buildAppliedEventRow(
  event: PostgresStoreEvent,
  current: PostgresStoredJob | undefined
): PostgresStoredJob | null {
  if (!event.job || !event.state) return null;
  const active = event.state === 'active';
  const failed = event.state === 'failed';
  const isFreshClaim = active && event.type === 'pulled';
  const isFreshPush = event.type === 'pushed';
  const isTerminal = event.state === 'completed' || failed;
  const sameLiveGeneration =
    current !== undefined && current.state !== 'completed' && current.state !== 'failed';
  const sameFailedGeneration = current !== undefined && current.state === 'failed';
  const preserveLease = active && !isFreshClaim && current?.state === 'active';

  const error = failed
    ? event.type === 'failed'
      ? (event.error ?? null)
      : (event.error ?? (sameFailedGeneration ? current.error : null))
    : null;
  const dlqEntry = failed
    ? Object.hasOwn(event, 'dlqEntry')
      ? (event.dlqEntry ?? null)
      : event.type === 'failed'
        ? null
        : sameFailedGeneration
          ? current.dlqEntry
          : null
    : null;
  const dlqRetryState = Object.hasOwn(event, 'dlqRetryState')
    ? (event.dlqRetryState ?? null)
    : isFreshPush || isTerminal
      ? null
      : sameLiveGeneration
        ? current.dlqRetryState
        : null;

  return {
    job: event.job,
    state: event.state,
    result: Object.hasOwn(event, 'result') ? event.result : undefined,
    error,
    dlqEntry,
    dlqRetryState,
    token: active
      ? Object.hasOwn(event, 'token')
        ? (event.token ?? null)
        : preserveLease
          ? current.token
          : null
      : null,
    leaseOwner: active
      ? Object.hasOwn(event, 'leaseOwner')
        ? (event.leaseOwner ?? null)
        : preserveLease
          ? current.leaseOwner
          : null
      : null,
    leaseBrokerId: active
      ? Object.hasOwn(event, 'leaseBrokerId')
        ? (event.leaseBrokerId ?? null)
        : preserveLease
          ? current.leaseBrokerId
          : null
      : null,
    leaseUntil: active
      ? Object.hasOwn(event, 'leaseUntil')
        ? (event.leaseUntil ?? null)
        : preserveLease
          ? current.leaseUntil
          : null
      : null,
    leaseDurationMs: active
      ? Object.hasOwn(event, 'leaseDurationMs')
        ? (event.leaseDurationMs ?? null)
        : preserveLease
          ? (current.leaseDurationMs ?? null)
          : null
      : null,
    leaseRenewals: preserveLease ? current.leaseRenewals : 0,
    version: (current?.version ?? 0) + 1,
  };
}

/** Apply an authoritative batch result without reloading every job in its queue. */
export function applyPostgresBatchCompletion(
  snapshot: PostgresQueueSnapshot,
  item: BatchCompletionItem,
  transition: BatchCompletionTransition
): string | null {
  if (!transition.applied || !transition.job || transition.state !== 'completed') return null;
  snapshot.apply({
    id: 0,
    queue: transition.job.queue,
    type: 'completed',
    jobId: item.id,
    occurredAt: transition.job.completedAt ?? Date.now(),
    job: transition.job,
    state: 'completed',
    result: item.result,
    removed: transition.removed,
  });
  return transition.job.repeat === null ? null : transition.job.queue;
}

/**
 * Incrementally evict pruned completion tombstones or DLQ rows without a full-queue reload.
 * Keeps concurrent `refreshQueue` fences safe and avoids races with in-flight projections.
 */
export function applyPostgresPrunedEvent(
  event: PostgresDeliveredStoreEvent,
  snapshot: PostgresQueueSnapshot,
  queueLoads: PostgresQueueLoads,
  projectionRefreshes: PostgresProjectionRefreshes,
  startupBuffer: PostgresStartupEventBuffer | null,
  scheduleQueueRefresh: (queue: string) => void
): void {
  const prunedIds = event.prunedJobIds ?? [];
  for (const id of prunedIds) queueLoads.jobChanged(event.queue, id, event.commitSeq);
  startupBuffer?.capture(event);
  if (startupBuffer) snapshot.apply(event);
  if (startupBuffer?.overflowed) {
    scheduleQueueRefresh(event.queue);
    return;
  }
  const isDlq = event.type === 'dlq-pruned';
  for (const id of prunedIds) {
    const existing = snapshot.get(id);
    if (
      projectionRefreshes.has(id) ||
      (isDlq ? existing !== null && existing.state !== 'failed' : existing !== null)
    ) {
      projectionRefreshes.request(id, event.queue);
    } else if (isDlq) {
      snapshot.remove(id);
    } else {
      snapshot.evictPrunedResult(id);
    }
  }
}
