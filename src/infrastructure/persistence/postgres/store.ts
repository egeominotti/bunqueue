import type { ObliterateOptions } from '../../../domain/types/group';
import type { JobId, KeepJobsPolicy } from '../../../domain/types/job';
import {
  getPostgresQueueState,
  setPostgresConcurrency,
  setPostgresDlqConfig,
  setPostgresPaused,
  setPostgresRateLimit,
  setPostgresStallConfig,
} from './control';
import { drainPostgresQueue, obliteratePostgresQueue } from './queueDestruction';
import { promotePostgresJobs } from './promotion';
import * as pgMutations from './mutations';
import type { ChangePostgresDelayOptions } from './mutations';
import { removePostgresJob, retryPostgresTerminalJob } from './destructiveMutations';
import { checkpointPostgresResult, checkpointPostgresResultWithResult } from './checkpointResult';
import { completePostgresJob } from './completionOutcome';
import { failPostgresJob } from './outcomes';
import {
  getPostgresCounts,
  getPostgresJob,
  getPostgresJobs,
  findMissingPostgresDependencies,
  latestPostgresEventId,
  listPostgresDlq,
  listPostgresJobs,
  listPostgresQueues,
  loadAllPostgresJobs,
  type ListPostgresJobsOptions,
} from './queries';
import {
  getPostgresChildrenValues,
  getPostgresCompletionResult,
  loadPostgresCompletionResults,
} from './completionQueries';
import { recoverExpiredPostgresLeases } from './recovery';
import { getPostgresFlowFailureValues } from './flowFailures';
import { PostgresLeaseStore } from './leaseStore';
import { runPostgresCompletionKeepJobs } from './keepJobsRetention';
import { cleanPostgresQueue, purgePostgresDlq } from './maintenance';
import { maintainPostgresDlq } from './dlqLifecycle';
import { addPostgresJobLog, clearPostgresJobLogs, getPostgresJobLogs } from './logs';
import {
  appendPostgresJobStreamChunk,
  getPostgresJobStream,
  pruneExpiredPostgresJobStreams,
} from './jobStreams';
import {
  getPostgresCron,
  listPostgresCrons,
  processPostgresCrons,
  removePostgresCron,
  upsertPostgresCron,
} from './crons';
import type { CronJobInput } from '../../../domain/types/cron';
import type { Worker } from '../../../domain/types/worker';
import {
  heartbeatPostgresWorker,
  listPostgresWorkers,
  removePostgresClientWorkers,
  removePostgresWorker,
  savePostgresWorker,
} from './workers';
import { getPostgresQueueMetrics, trimPostgresQueueEvents } from './telemetry';
import { releasePostgresClientLease } from './leaseRelease';
import type { QueueMetricType } from '../../../domain/types/metrics';
import { removePostgresChildDependency, updatePostgresJobParent } from './relationships';
import { cancelPostgresJob, discardPostgresJob, removePostgresDlqJob } from './terminal';
import type { PostgresCompletionInput, PostgresFailureInput } from './types';
import { databaseNow, runPostgresPostCommitMaintenance, type PostgresContext } from './context';
import { completePostgresJobs } from './batchCompletion';
import { tryPrunePostgresCompletionTombstones } from './completionLifecycle';
import { POSTGRES_MAINTENANCE_CONTENDED } from './postCommitMaintenance';
import { loadPostgresLifetimeMetrics } from './lifetimeMetrics';
import { finalizePostgresLifetimeMetrics } from './lifetimeMetricsFinalizer';
import { loadPostgresCloudReadModel } from './cloudReadModel';
import { removePostgresUnprocessedChildren } from './removeUnprocessedChildren';
import { removePostgresGroupConcurrency, removePostgresGroupRateLimit } from './groups';
import { removePostgresGroupMeta } from './groupMaintenance';
import { prunePostgresGroupStates } from './groupStateRetention';
import {
  getPostgresQueueCountsAndPaused,
  loadPostgresJobProjections,
  loadPostgresManagerSnapshot,
  loadPostgresQueueReadModel,
} from './readModels';
function pruneInactiveGroups(ctx: PostgresContext): Promise<void> {
  return runPostgresPostCommitMaintenance(ctx, 'group-state-retention', () =>
    prunePostgresGroupStates(ctx)
  );
}
function pruneCompletionTombstones(ctx: PostgresContext): Promise<void> {
  return runPostgresPostCommitMaintenance(ctx, 'completion-retention', async () =>
    (await tryPrunePostgresCompletionTombstones(ctx)) === null ? POSTGRES_MAINTENANCE_CONTENDED : 0
  );
}
/** Database-authoritative PostgreSQL queue store safe for concurrent brokers. */
export class PostgresQueueStore extends PostgresLeaseStore {
  removeGroupRateLimit = async (queue: string, groupId: string) => {
    const removed = await removePostgresGroupRateLimit(this.context, queue, groupId);
    if (removed) await pruneInactiveGroups(this.context);
    return removed;
  };
  removeGroupConcurrency = async (queue: string, groupId: string) => {
    const removed = await removePostgresGroupConcurrency(this.context, queue, groupId);
    if (removed) await pruneInactiveGroups(this.context);
    return removed;
  };
  removeGroupMeta = async (queue: string, groupId: string) => {
    const removed = await removePostgresGroupMeta(this.context, queue, groupId);
    if (removed) await pruneInactiveGroups(this.context);
    return removed;
  };
  async now(): Promise<number> {
    await this.initialize();
    return await databaseNow(this.context.sql);
  }
  async complete(id: JobId, token: string, result?: unknown, remove: KeepJobsPolicy = false) {
    await this.initialize();
    const transition = await completePostgresJob(this.context, id, token, result, remove);
    if (transition.applied && transition.removed && transition.completionOverflow) {
      await pruneCompletionTombstones(this.context);
    } else if (!transition.removed) {
      await runPostgresCompletionKeepJobs(this.context, [transition], [remove]);
    }
    if (transition.applied && transition.job?.groupId) await pruneInactiveGroups(this.context);
    return transition;
  }
  async completeMany(items: readonly PostgresCompletionInput[]) {
    await this.initialize();
    const transitions = await completePostgresJobs(this.context, items);
    if (
      transitions.some(
        (transition) => transition.applied && transition.removed && transition.completionOverflow
      )
    ) {
      await pruneCompletionTombstones(this.context);
    }
    await runPostgresCompletionKeepJobs(
      this.context,
      transitions,
      items.map((item) => item.removeOnComplete)
    );
    if (transitions.some((transition) => transition.applied && transition.job?.groupId)) {
      await pruneInactiveGroups(this.context);
    }
    return transitions;
  }
  async fail(input: PostgresFailureInput) {
    await this.initialize();
    const transition = await failPostgresJob(this.context, input);
    if (transition.applied && transition.state === 'failed' && transition.job?.groupId) {
      await pruneInactiveGroups(this.context);
    }
    return transition;
  }

  async recoverExpired(limit?: number): Promise<number> {
    await this.initialize();
    return await recoverExpiredPostgresLeases(this.context, limit);
  }

  async maintainDlq(limit?: number) {
    await this.initialize();
    return await maintainPostgresDlq(this.context, limit);
  }

  addCron = (input: CronJobInput) => upsertPostgresCron(this.context, input);
  getCron = (name: string) => getPostgresCron(this.context, name);
  listCrons = () => listPostgresCrons(this.context);
  removeCron = (name: string) => removePostgresCron(this.context, name);
  processCrons = (limit?: number) => processPostgresCrons(this.context, limit);
  saveWorker: (worker: Worker) => Promise<boolean | void> = (worker: Worker) =>
    savePostgresWorker(this.context, worker);
  heartbeatWorker = (
    id: string,
    stats?: { activeJobs?: number; processed?: number; failed?: number },
    clientId?: string
  ) => heartbeatPostgresWorker(this.context, id, stats, clientId);
  removeWorker = (id: string, clientId?: string) =>
    removePostgresWorker(this.context, id, clientId);
  removeClientWorkers = (clientId: string) => removePostgresClientWorkers(this.context, clientId);
  listWorkers = () => listPostgresWorkers(this.context);
  getQueueMetrics = (queue: string, type: QueueMetricType, start?: number, end?: number) =>
    getPostgresQueueMetrics(this.context, queue, type, start, end);
  trimQueueEvents = (queue: string, maxLength: number) =>
    trimPostgresQueueEvents(this.context, queue, maxLength);
  releaseClientLease = (id: JobId, token: string) =>
    releasePostgresClientLease(this.context, id, token);

  getJob = (id: JobId) => getPostgresJob(this.context, id);
  getJobs = (ids: readonly JobId[]) => getPostgresJobs(this.context, ids);
  findMissingDependencies = (ids: readonly JobId[]) =>
    findMissingPostgresDependencies(this.context, ids);
  getResult = (id: JobId) => getPostgresCompletionResult(this.context, id);
  getCounts = (queue?: string) => getPostgresCounts(this.context, queue);
  getCountsAndPaused = (queue: string) => getPostgresQueueCountsAndPaused(this.context, queue);
  getQueues = () => listPostgresQueues(this.context);
  getDlq = (queue: string, limit?: number) => listPostgresDlq(this.context, queue, limit);
  getChildrenValues = (id: JobId) => getPostgresChildrenValues(this.context, id);
  getFailedChildrenValues = (id: JobId) =>
    getPostgresFlowFailureValues(this.context, id, 'continue');
  getIgnoredChildrenFailures = (id: JobId) =>
    getPostgresFlowFailureValues(this.context, id, 'ignore');
  addLog = (id: JobId, message: string, level: 'info' | 'warn' | 'error', keepLogs?: number) => {
    const cap =
      keepLogs !== undefined && Number.isFinite(keepLogs)
        ? Math.min(10_000, Math.max(0, Math.floor(keepLogs)))
        : 100;
    return addPostgresJobLog(this.context, id, message, level, cap);
  };
  getLogs = (id: JobId) => getPostgresJobLogs(this.context, id);
  clearLogs = (id: JobId, keepLogs?: number) => clearPostgresJobLogs(this.context, id, keepLogs);
  appendJobStream = (id: JobId, data: unknown, event?: string, token?: string) =>
    appendPostgresJobStreamChunk(this.context, id, data, event, token);
  getJobStream = (id: JobId, afterSeq?: number, limit?: number) =>
    getPostgresJobStream(this.context, id, afterSeq, limit);
  pruneExpiredJobStreams = (ttlMs?: number) => pruneExpiredPostgresJobStreams(this.context, ttlMs);
  getQueueState = (queue: string) => getPostgresQueueState(this.context, queue);
  list = (queue: string, options?: ListPostgresJobsOptions) =>
    listPostgresJobs(this.context, queue, options);
  loadAll = () => loadAllPostgresJobs(this.context);
  loadResults = (queue?: string) => loadPostgresCompletionResults(this.context, queue);
  latestEventId = () => latestPostgresEventId(this.context);
  loadLifetimeMetrics = () => loadPostgresLifetimeMetrics(this.context);
  finalizeLifetimeMetrics = (apply: Parameters<typeof finalizePostgresLifetimeMetrics>[1]) =>
    finalizePostgresLifetimeMetrics(this.context, apply);
  loadCloudReadModel = () => loadPostgresCloudReadModel(this.context);
  loadManagerSnapshot = () => loadPostgresManagerSnapshot(this.context);
  loadQueueReadModel = (queue: string) => loadPostgresQueueReadModel(this.context, queue);
  loadJobProjections = (requests: Parameters<typeof loadPostgresJobProjections>[1]) =>
    loadPostgresJobProjections(this.context, requests);
  updateData = (id: JobId, data: unknown) =>
    pgMutations.updatePostgresJobData(this.context, id, data);
  updateDataWithResult = (id: JobId, data: unknown) =>
    pgMutations.updatePostgresJobDataWithResult(this.context, id, data);
  updateProgress = (id: JobId, value: number, message?: string) =>
    pgMutations.updatePostgresProgress(this.context, id, value, message);
  updateProgressWithResult = (id: JobId, value: number, message?: string) =>
    pgMutations.updatePostgresProgressWithResult(this.context, id, value, message);
  checkpointResult = (id: JobId, result: unknown, token?: string) =>
    checkpointPostgresResult(this.context, id, result, token);
  checkpointResultWithResult = (id: JobId, result: unknown, token?: string) =>
    checkpointPostgresResultWithResult(this.context, id, result, token);
  changePriority = (id: JobId, priority: number, lifo?: boolean) =>
    pgMutations.changePostgresPriority(this.context, id, priority, lifo);
  changePriorityWithResult = (id: JobId, priority: number, lifo?: boolean) =>
    pgMutations.changePostgresPriorityWithResult(this.context, id, priority, lifo);
  changeDelay = (id: JobId, runAt: number, token?: string, options?: ChangePostgresDelayOptions) =>
    pgMutations.changePostgresDelay(this.context, id, runAt, token, options);
  changeDelayWithResult = (
    id: JobId,
    runAt: number,
    token?: string,
    options?: ChangePostgresDelayOptions
  ) => pgMutations.changePostgresDelayWithResult(this.context, id, runAt, token, options);
  moveToWaitingChildren = (id: JobId, token?: string) =>
    pgMutations.movePostgresJobToWaitingChildren(this.context, id, token);
  clearUniqueKey = (id: JobId) => pgMutations.clearPostgresJobUniqueKey(this.context, id);
  clearUniqueKeyWithResult = (id: JobId) =>
    pgMutations.clearPostgresJobUniqueKeyWithResult(this.context, id);
  removeDependency = (id: JobId) => removePostgresChildDependency(this.context, id);
  removeUnprocessedChildren = (parentId: JobId) =>
    removePostgresUnprocessedChildren(this.context, parentId);
  updateParent = (childId: JobId, parentId: JobId) =>
    updatePostgresJobParent(this.context, childId, parentId);
  promote = (id: JobId) => pgMutations.promotePostgresJob(this.context, id);
  promoteWithResult = (id: JobId) => pgMutations.promotePostgresJobWithResult(this.context, id);
  cancel = async (id: JobId) => (await cancelPostgresJob(this.context, id)) !== null;
  /** `cancel` that returns the removed job's queue, or null when nothing was removed. */
  cancelReturningQueue = (id: JobId) => cancelPostgresJob(this.context, id);
  discard = (id: JobId, token?: string) => discardPostgresJob(this.context, id, token);
  remove = (id: JobId, token?: string) => removePostgresJob(this.context, id, token);
  removeDlq = (queue: string, id: JobId) => removePostgresDlqJob(this.context, queue, id);
  purgeDlq = (queue: string) => purgePostgresDlq(this.context, queue);
  clean = (queue: string, graceMs: number, state?: string, limit?: number) =>
    cleanPostgresQueue(this.context, queue, graceMs, state, limit);
  retry = (id: JobId, timestamp?: number) => retryPostgresTerminalJob(this.context, id, timestamp);
  pause = (queue: string, paused: boolean) => setPostgresPaused(this.context, queue, paused);
  setRateLimit = (
    queue: string,
    limit: number | null,
    durationMs: number | null,
    ttlMs?: number | null
  ) => setPostgresRateLimit(this.context, queue, limit, durationMs, ttlMs);
  setConcurrency = (queue: string, limit: number | null, ttlMs?: number | null) =>
    setPostgresConcurrency(this.context, queue, limit, ttlMs);
  setStallConfig = (queue: string, config: Parameters<typeof setPostgresStallConfig>[2]) =>
    setPostgresStallConfig(this.context, queue, config);
  setDlqConfig = (queue: string, config: Parameters<typeof setPostgresDlqConfig>[2]) =>
    setPostgresDlqConfig(this.context, queue, config);
  drain = (queue: string) => drainPostgresQueue(this.context, queue);
  obliterate = (queue: string, opts?: ObliterateOptions) =>
    obliteratePostgresQueue(this.context, queue, opts);
  promoteMany = (queue: string, count?: number) => promotePostgresJobs(this.context, queue, count);
}
