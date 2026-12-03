import {
  FailureReason,
  type DlqEntry,
  type DlqFilter,
  type DlqStats,
} from '../../domain/types/dlq';
import type { Job, JobId } from '../../domain/types/job';
import type { JobLocation } from '../../domain/types/queue';
import type {
  PostgresCounts,
  PostgresJobState,
  PostgresQueueState,
  PostgresStoredJob,
} from '../../infrastructure/persistence/postgres';
import { maxOf, minOf } from '../../shared/arrays';
import { processingShardIndex, shardIndex } from '../../shared/hash';

const EMPTY_COUNTS: PostgresCounts = {
  waiting: 0,
  prioritized: 0,
  delayed: 0,
  active: 0,
  completed: 0,
  failed: 0,
  waitingChildren: 0,
};

export function formatPostgresJobCounts(
  counts: PostgresCounts,
  totals?: { totalCompleted: bigint; totalFailed: bigint }
) {
  return {
    waiting: counts.waiting,
    prioritized: counts.prioritized,
    delayed: counts.delayed,
    active: counts.active,
    completed: counts.completed,
    failed: counts.failed,
    'waiting-children': counts.waitingChildren,
    totalCompleted: Number(totals?.totalCompleted ?? 0n),
    totalFailed: Number(totals?.totalFailed ?? 0n),
  };
}

export function buildSnapshotLocations(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>
): Map<JobId, JobLocation> {
  const locations = new Map<JobId, JobLocation>();
  for (const [id, row] of jobs) {
    if (row.state === 'active') {
      locations.set(id, {
        type: 'processing',
        shardIdx: processingShardIndex(id),
        queueName: row.job.queue,
      });
    } else if (row.state === 'completed') {
      locations.set(id, { type: 'completed', queueName: row.job.queue });
    } else if (row.state === 'failed') {
      locations.set(id, { type: 'dlq', queueName: row.job.queue });
    } else {
      locations.set(id, {
        type: 'queue',
        shardIdx: shardIndex(row.job.queue),
        queueName: row.job.queue,
      });
    }
  }
  return locations;
}

export function buildPostgresDlqStats(entries: readonly DlqEntry[], queue: string): DlqStats {
  const now = Date.now();
  const byReason: Record<FailureReason, number> = {
    [FailureReason.ExplicitFail]: 0,
    [FailureReason.MaxAttemptsExceeded]: 0,
    [FailureReason.Timeout]: 0,
    [FailureReason.Stalled]: 0,
    [FailureReason.TtlExpired]: 0,
    [FailureReason.WorkerLost]: 0,
    [FailureReason.Unknown]: 0,
  };
  for (const entry of entries) byReason[entry.reason]++;
  return {
    total: entries.length,
    byReason,
    byQueue: { [queue]: entries.length },
    pendingRetry: entries.filter((entry) => entry.nextRetryAt !== null && entry.nextRetryAt <= now)
      .length,
    expired: entries.filter((entry) => entry.expiresAt !== null && entry.expiresAt <= now).length,
    oldestEntry: entries.length === 0 ? null : minOf(entries.map((entry) => entry.enteredAt)),
    newestEntry: entries.length === 0 ? null : maxOf(entries.map((entry) => entry.enteredAt)),
  };
}

export function reconcileEvictedCompleted(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>,
  evictedCompleted: Map<string, number>,
  knownQueues: Set<string>,
  queue: string,
  dbTotal: number,
  registerQueue = false
): void {
  if (!registerQueue && !knownQueues.has(queue)) return;
  let retained = 0;
  for (const row of jobs.values()) {
    if (row.job.queue === queue && row.state === 'completed') retained++;
  }
  const extra = Math.max(0, dbTotal - retained);
  if (extra > 0) {
    evictedCompleted.set(queue, extra);
    if (registerQueue) knownQueues.add(queue);
  } else {
    evictedCompleted.delete(queue);
  }
}

export function reconcileAllEvictedCompleted(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>,
  evictedCompleted: Map<string, number>,
  knownQueues: Set<string>,
  dbCountsByQueue: ReadonlyMap<string, number>
): void {
  const retainedByQueue = new Map<string, number>();
  for (const row of jobs.values()) {
    if (row.state === 'completed') {
      retainedByQueue.set(row.job.queue, (retainedByQueue.get(row.job.queue) ?? 0) + 1);
    }
  }
  evictedCompleted.clear();
  for (const [queue, dbTotal] of dbCountsByQueue) {
    if (dbTotal > 0) knownQueues.add(queue);
    const extra = Math.max(0, dbTotal - (retainedByQueue.get(queue) ?? 0));
    if (extra > 0) evictedCompleted.set(queue, extra);
  }
}

function stateMatches(
  state: PostgresJobState,
  requested: readonly string[] | null,
  paused: boolean
): boolean {
  if (!requested) return true;
  if (requested.includes('paused') && paused) {
    if (state === 'waiting' || state === 'prioritized') return true;
  }
  if (paused && (state === 'waiting' || state === 'prioritized')) return false;
  return requested.includes(state);
}

function compareIds(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

export function findSnapshotJob(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>,
  predicate: (job: Job) => boolean
): Job | null {
  for (const row of jobs.values()) if (predicate(row.job)) return row.job;
  return null;
}

export function snapshotJobIds(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>,
  queue: string,
  states?: readonly PostgresJobState[]
): JobId[] {
  return [...jobs.values()].flatMap((row) =>
    row.job.queue === queue && (!states || states.includes(row.state)) ? [row.job.id] : []
  );
}

export function listSnapshotJobs(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>,
  queues: ReadonlyMap<string, PostgresQueueState>,
  queue: string,
  options: { state?: string | string[]; start?: number; end?: number; asc?: boolean }
): Job[] {
  const requested =
    options.state === undefined || (Array.isArray(options.state) && options.state.length === 0)
      ? null
      : Array.isArray(options.state)
        ? options.state
        : [options.state];
  const paused = queues.get(queue)?.paused ?? false;
  const rows = [...jobs.values()].filter(
    (row) => row.job.queue === queue && stateMatches(row.state, requested, paused)
  );
  const asc = options.asc ?? true;
  rows.sort((left, right) => {
    const created = left.job.createdAt - right.job.createdAt;
    if (created !== 0) return asc ? created : -created;
    return asc
      ? compareIds(String(left.job.id), String(right.job.id))
      : compareIds(String(right.job.id), String(left.job.id));
  });
  const start = Math.max(0, options.start ?? 0);
  const end = Math.max(start, options.end ?? 100);
  return rows.slice(start, end).map((row) => row.job);
}

export function countSnapshotJobs(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>,
  queue?: string,
  evictedCompleted?: ReadonlyMap<string, number>
): PostgresCounts {
  const counts = { ...EMPTY_COUNTS };
  for (const row of jobs.values()) {
    if (queue && row.job.queue !== queue) continue;
    if (row.state === 'waiting-children') counts.waitingChildren++;
    else counts[row.state]++;
  }
  if (evictedCompleted) {
    if (queue) {
      counts.completed += evictedCompleted.get(queue) ?? 0;
    } else {
      for (const extra of evictedCompleted.values()) counts.completed += extra;
    }
  }
  return counts;
}

export function countSnapshotJobsByQueue(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>,
  knownQueues: ReadonlySet<string>,
  evictedCompleted?: ReadonlyMap<string, number>
): Map<string, PostgresCounts> {
  const counts = new Map([...knownQueues].map((queue) => [queue, { ...EMPTY_COUNTS }]));
  for (const row of jobs.values()) {
    let queueCounts = counts.get(row.job.queue);
    if (!queueCounts) {
      queueCounts = { ...EMPTY_COUNTS };
      counts.set(row.job.queue, queueCounts);
    }
    if (row.state === 'waiting-children') queueCounts.waitingChildren++;
    else queueCounts[row.state]++;
  }
  if (evictedCompleted) {
    for (const [queue, extra] of evictedCompleted) {
      if (extra <= 0) continue;
      let queueCounts = counts.get(queue);
      if (!queueCounts) {
        queueCounts = { ...EMPTY_COUNTS };
        counts.set(queue, queueCounts);
      }
      queueCounts.completed += extra;
    }
  }
  return new Map([...counts].sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0)));
}

export function countSnapshotPriorities(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>,
  queue: string
): Record<number, number> {
  const counts: Record<number, number> = {};
  for (const row of jobs.values()) {
    if (row.job.queue !== queue || !['waiting', 'prioritized', 'delayed'].includes(row.state)) {
      continue;
    }
    counts[row.job.priority] = (counts[row.job.priority] ?? 0) + 1;
  }
  return counts;
}

export function listSnapshotDlq(
  jobs: ReadonlyMap<JobId, PostgresStoredJob>,
  queue: string,
  filter?: DlqFilter
): DlqEntry[] {
  const now = Date.now();
  let entries = [...jobs.values()].flatMap((row) =>
    row.job.queue === queue && row.state === 'failed' && row.dlqEntry ? [row.dlqEntry] : []
  );
  if (filter?.reason) entries = entries.filter((entry) => entry.reason === filter.reason);
  const olderThan = filter?.olderThan;
  const newerThan = filter?.newerThan;
  if (olderThan) entries = entries.filter((entry) => entry.enteredAt < olderThan);
  if (newerThan) entries = entries.filter((entry) => entry.enteredAt > newerThan);
  if (filter?.expired !== undefined) {
    entries = entries.filter(
      (entry) => (entry.expiresAt !== null && entry.expiresAt <= now) === filter.expired
    );
  }
  const offset = Math.max(0, filter?.offset ?? 0);
  return entries
    .sort(
      (left, right) =>
        right.enteredAt - left.enteredAt || compareIds(String(right.job.id), String(left.job.id))
    )
    .slice(offset, offset + Math.max(0, filter?.limit ?? entries.length));
}
