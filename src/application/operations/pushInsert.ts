import { queueJobLocation } from '../../domain/queue/jobLocation';
import type { Shard } from '../../domain/queue/shard';
import {
  latestTimelineState,
  recordInitialTimeline,
  type Job,
  type JobId,
} from '../../domain/types/job';
import type { JobLocation } from '../../domain/types/queue';
import type { SetLike } from '../../shared/lru';
import type { MapLike } from '../../shared/lru';
import type { DependencyResultTracker } from '../dependencyResultTracker';
import {
  hasUnfinishedDependency,
  isDependencyComplete,
  loadColdDependencyCompletions,
  type DependencyCompletionTracker,
} from '../dependencyCompletions';
import type { SqliteStorage } from '../../infrastructure/persistence/sqlite';

export interface PushInsertContext {
  storage: SqliteStorage | null;
  completedJobs: SetLike<JobId>;
  depCompletions?: DependencyCompletionTracker;
  jobResults: MapLike<JobId, unknown>;
  dependencyResults: DependencyResultTracker;
  jobIndex: Map<JobId, JobLocation>;
  dashboardEmit?: (event: string, data: Record<string, unknown>) => void;
}

export interface PreparedJobInsertion {
  state: 'waiting-children' | 'delayed' | 'prioritized' | 'waiting';
  completionPins: JobId[];
}

/** Emit only after the complete admission is persisted and published. */
export function emitWaitingChildrenAdmission(job: Job, ctx: PushInsertContext): void {
  if (latestTimelineState(job) !== 'waiting-children') return;
  const location = ctx.jobIndex.get(job.id);
  if (location?.type !== 'queue' || location.queueName !== job.queue) return;
  try {
    ctx.dashboardEmit?.('job:waiting-children', {
      jobId: String(job.id),
      queue: job.queue,
      dependsOn: job.dependsOn.map(String),
    });
  } catch (error) {
    console.error('[Push] Dashboard event failed after job admission', { error });
  }
}

/** Resolve the first externally visible state without mutating queue structures. */
export function initialJobState(
  job: Job,
  ctx: Pick<PushInsertContext, 'completedJobs' | 'depCompletions'>,
  now: number = Date.now(),
  stored?: ReadonlySet<JobId>
): 'waiting-children' | 'delayed' | 'prioritized' | 'waiting' {
  const needsWaiting =
    job.dependsOn.length > 0 && !job.dependsOn.every((id) => isDependencyComplete(id, ctx, stored));
  if (needsWaiting) return 'waiting-children';
  if (job.runAt > now) return 'delayed';
  return job.priority > 0 ? 'prioritized' : 'waiting';
}

/** Complete persistence-sensitive preparation before changing queue membership. */
export function prepareJobInsertion(job: Job, ctx: PushInsertContext): PreparedJobInsertion {
  const now = Date.now();
  const stored =
    ctx.storage && job.dependsOn.length > 0 && !hasUnfinishedDependency(job.dependsOn, ctx)
      ? loadColdDependencyCompletions(job.dependsOn, ctx)
      : undefined;
  const state = initialJobState(job, ctx, now, stored);
  const completionPins =
    state === 'waiting-children'
      ? [...new Set(job.dependsOn)].filter((id) => ctx.depCompletions?.has(id) ?? false)
      : [];
  recordInitialTimeline(job, state, now);
  return { state, completionPins };
}

/** Apply only non-throwing in-memory membership changes for a prepared job. */
export function insertPreparedJobToShard(
  job: Job,
  target: { queue: string; shard: Shard; shardIdx: number },
  ctx: PushInsertContext,
  prepared: PreparedJobInsertion
): void {
  const { queue, shard, shardIdx } = target;
  const { state } = prepared;
  for (const id of prepared.completionPins) ctx.depCompletions?.pin(id);
  if (state === 'waiting-children') {
    shard.waitingDeps.set(job.id, job);
    shard.registerDependencies(job.id, job.dependsOn);
  } else {
    shard.getQueue(queue).push(job);
    shard.incrementQueued(job.id, state === 'delayed', job.createdAt, queue, job.runAt);
  }

  ctx.jobIndex.set(job.id, queueJobLocation(shardIdx, queue));
  ctx.dependencyResults.registerConsumer(job.id, job.dependsOn);
  for (const dependencyId of job.dependsOn) {
    if (ctx.jobResults.has(dependencyId)) {
      ctx.dependencyResults.retain(dependencyId, ctx.jobResults.get(dependencyId));
    }
  }
}
