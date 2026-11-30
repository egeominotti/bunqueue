import type { Job, JobId } from '../../domain/types/job';
import type {
  PostgresCompletionResult,
  PostgresJobState,
  PostgresQueueState,
  PostgresStoredJob,
} from '../../infrastructure/persistence/postgres';
import type { PostgresJobProjection } from '../../infrastructure/persistence/postgres/readModels';
import type { PostgresQueueSnapshot } from './snapshot';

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
  projection: PostgresJobProjection
): void {
  snapshot.reconcile(id, projection.row, projection.completion);
  const token = activeTokens.get(id);
  if (token && (projection.row?.state !== 'active' || projection.row.token !== token)) {
    activeTokens.delete(id);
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
  keep: (id: JobId) => boolean
): void {
  const priorQueueTokens: JobId[] = [];
  for (const id of activeTokens.keys()) {
    if (snapshot.get(id)?.job.queue === queue) priorQueueTokens.push(id);
  }
  snapshot.replaceQueue(queue, rows, state, results, keep);
  const pruneIfStale = (id: JobId, row: PostgresStoredJob | null): void => {
    if (keep(id)) return;
    const token = activeTokens.get(id);
    if (token && (row?.state !== 'active' || row.token !== token)) {
      activeTokens.delete(id);
    }
  };
  for (const id of priorQueueTokens) pruneIfStale(id, snapshot.get(id));
  for (const row of rows) pruneIfStale(row.job.id, row);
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
