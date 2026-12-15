import type { CronJobInput } from '../../../domain/types/cron';
import type { ObliterateOptions } from '../../../domain/types/group';
import type { JobId, KeepJobsPolicy } from '../../../domain/types/job';
import type { QueueMetricType } from '../../../domain/types/metrics';
import type { RelayNodeInfo, RelaySubscriptionFilter } from '../../../domain/types/relay';
import type { Worker } from '../../../domain/types/worker';
import { completePostgresJobs } from './batchCompletion';
import * as pgCheckpoint from './checkpointResult';
import { loadPostgresCloudReadModel } from './cloudReadModel';
import { tryPrunePostgresCompletionTombstones } from './completionLifecycle';
import { completePostgresJob } from './completionOutcome';
import * as pgCompQueries from './completionQueries';
import { databaseNow, runPostgresPostCommitMaintenance, type PostgresContext } from './context';
import * as pgControl from './control';
import * as pgCrons from './crons';
import * as pgDestructive from './destructiveMutations';
import { maintainPostgresDlq } from './dlqLifecycle';
import { loadPostgresQueueEventsSince } from './eventJournal';
import { getPostgresFlowFailureValues } from './flowFailures';
import { removePostgresGroupMeta } from './groupMaintenance';
import * as pgGroups from './groups';
import { prunePostgresGroupStates } from './groupStateRetention';
import * as pgJobStreams from './jobStreams';
import { runPostgresCompletionKeepJobs } from './keepJobsRetention';
import { releasePostgresClientLease } from './leaseRelease';
import { PostgresLeaseStore } from './leaseStore';
import { loadPostgresLifetimeMetrics } from './lifetimeMetrics';
import { finalizePostgresLifetimeMetrics } from './lifetimeMetricsFinalizer';
import * as pgLogs from './logs';
import * as pgMaintenance from './maintenance';
import * as pgMutations from './mutations';
import { failPostgresJob } from './outcomes';
import { POSTGRES_MAINTENANCE_CONTENDED } from './postCommitMaintenance';
import { promotePostgresJobs } from './promotion';
import * as pgQueries from './queries';
import * as pgDestruction from './queueDestruction';
import * as pgReadModels from './readModels';
import { recoverExpiredPostgresLeases } from './recovery';
import * as pgRelations from './relationships';
import * as pgRelay from './relay';
import * as pgRelayAdmin from './relayAdmin';
import { removePostgresUnprocessedChildren } from './removeUnprocessedChildren';
import * as pgTelemetry from './telemetry';
import * as pgTerminal from './terminal';
import type { PostgresCompletionInput, PostgresFailureInput } from './types';
import * as pgWorkers from './workers';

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
  private async pruneIfRemoved(removed: Promise<number>): Promise<number> {
    const count = await removed;
    if (count) await pruneInactiveGroups(this.context);
    return count;
  }
  removeGroupRateLimit = (queue: string, groupId: string) =>
    this.pruneIfRemoved(pgGroups.removePostgresGroupRateLimit(this.context, queue, groupId));
  removeGroupConcurrency = (queue: string, groupId: string) =>
    this.pruneIfRemoved(pgGroups.removePostgresGroupConcurrency(this.context, queue, groupId));
  removeGroupMeta = (queue: string, groupId: string) =>
    this.pruneIfRemoved(removePostgresGroupMeta(this.context, queue, groupId));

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
    if (transitions.some((t) => t.applied && t.removed && t.completionOverflow)) {
      await pruneCompletionTombstones(this.context);
    }
    await runPostgresCompletionKeepJobs(
      this.context,
      transitions,
      items.map((item) => item.removeOnComplete)
    );
    if (transitions.some((t) => t.applied && t.job?.groupId)) {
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

  addCron = (input: CronJobInput) => pgCrons.upsertPostgresCron(this.context, input);
  getCron = (name: string) => pgCrons.getPostgresCron(this.context, name);
  listCrons = () => pgCrons.listPostgresCrons(this.context);
  removeCron = (name: string) => pgCrons.removePostgresCron(this.context, name);
  processCrons = (limit?: number) => pgCrons.processPostgresCrons(this.context, limit);
  saveWorker: (worker: Worker) => Promise<boolean | void> = (worker: Worker) =>
    pgWorkers.savePostgresWorker(this.context, worker);
  heartbeatWorker = (
    id: string,
    stats?: { activeJobs?: number; processed?: number; failed?: number },
    clientId?: string
  ) => pgWorkers.heartbeatPostgresWorker(this.context, id, stats, clientId);
  removeWorker = (id: string, clientId?: string) =>
    pgWorkers.removePostgresWorker(this.context, id, clientId);
  removeClientWorkers = (clientId: string) =>
    pgWorkers.removePostgresClientWorkers(this.context, clientId);
  listWorkers = () => pgWorkers.listPostgresWorkers(this.context);
  getQueueMetrics = (queue: string, type: QueueMetricType, start?: number, end?: number) =>
    pgTelemetry.getPostgresQueueMetrics(this.context, queue, type, start, end);
  trimQueueEvents = (queue: string, maxLength: number) =>
    pgTelemetry.trimPostgresQueueEvents(this.context, queue, maxLength);
  releaseClientLease = (id: JobId, token: string) =>
    releasePostgresClientLease(this.context, id, token);

  getJob = (id: JobId) => pgQueries.getPostgresJob(this.context, id);
  getJobs = (ids: readonly JobId[]) => pgQueries.getPostgresJobs(this.context, ids);
  findMissingDependencies = (ids: readonly JobId[]) =>
    pgQueries.findMissingPostgresDependencies(this.context, ids);
  getResult = (id: JobId) => pgCompQueries.getPostgresCompletionResult(this.context, id);
  getCounts = (queue?: string) => pgQueries.getPostgresCounts(this.context, queue);
  getCountsAndPaused = (queue: string) =>
    pgReadModels.getPostgresQueueCountsAndPaused(this.context, queue);
  getQueues = () => pgQueries.listPostgresQueues(this.context);
  getDlq = (queue: string, limit?: number) => pgQueries.listPostgresDlq(this.context, queue, limit);
  getChildrenValues = (id: JobId) => pgCompQueries.getPostgresChildrenValues(this.context, id);
  getFailedChildrenValues = (id: JobId) =>
    getPostgresFlowFailureValues(this.context, id, 'continue');
  getIgnoredChildrenFailures = (id: JobId) =>
    getPostgresFlowFailureValues(this.context, id, 'ignore');
  addLog = (id: JobId, message: string, level: 'info' | 'warn' | 'error', keepLogs?: number) => {
    const cap =
      keepLogs !== undefined && Number.isFinite(keepLogs)
        ? Math.min(10_000, Math.max(0, Math.floor(keepLogs)))
        : 100;
    return pgLogs.addPostgresJobLog(this.context, id, message, level, cap);
  };
  getLogs = (id: JobId) => pgLogs.getPostgresJobLogs(this.context, id);
  clearLogs = (id: JobId, keepLogs?: number) =>
    pgLogs.clearPostgresJobLogs(this.context, id, keepLogs);
  appendJobStream = (id: JobId, data: unknown, event?: string, token?: string) =>
    pgJobStreams.appendPostgresJobStreamChunk(this.context, id, data, event, token);
  getJobStream = (id: JobId, afterSeq?: number, limit?: number) =>
    pgJobStreams.getPostgresJobStream(this.context, id, afterSeq, limit);
  pruneExpiredJobStreams = (ttlMs?: number) =>
    pgJobStreams.pruneExpiredPostgresJobStreams(this.context, ttlMs);
  getQueueState = (queue: string) => pgControl.getPostgresQueueState(this.context, queue);
  list = (queue: string, options?: pgQueries.ListPostgresJobsOptions) =>
    pgQueries.listPostgresJobs(this.context, queue, options);
  loadAll = () => pgQueries.loadAllPostgresJobs(this.context);
  loadResults = (queue?: string) =>
    pgCompQueries.loadPostgresCompletionResults(this.context, queue);
  latestEventId = () => pgQueries.latestPostgresEventId(this.context);
  getEventsSince = (queue: string, lastEventId: string, limit?: number) =>
    loadPostgresQueueEventsSince(this.context, queue, lastEventId, limit);
  loadLifetimeMetrics = () => loadPostgresLifetimeMetrics(this.context);
  finalizeLifetimeMetrics = (apply: Parameters<typeof finalizePostgresLifetimeMetrics>[1]) =>
    finalizePostgresLifetimeMetrics(this.context, apply);
  loadCloudReadModel = () => loadPostgresCloudReadModel(this.context);
  loadManagerSnapshot = () => pgReadModels.loadPostgresManagerSnapshot(this.context);
  loadQueueReadModel = (queue: string) =>
    pgReadModels.loadPostgresQueueReadModel(this.context, queue);
  loadJobProjections = (requests: Parameters<typeof pgReadModels.loadPostgresJobProjections>[1]) =>
    pgReadModels.loadPostgresJobProjections(this.context, requests);
  updateData = (id: JobId, data: unknown) =>
    pgMutations.updatePostgresJobData(this.context, id, data);
  updateDataWithResult = (id: JobId, data: unknown) =>
    pgMutations.updatePostgresJobDataWithResult(this.context, id, data);
  updateProgress = (id: JobId, value: number, message?: string) =>
    pgMutations.updatePostgresProgress(this.context, id, value, message);
  updateProgressWithResult = (id: JobId, value: number, message?: string) =>
    pgMutations.updatePostgresProgressWithResult(this.context, id, value, message);
  checkpointResult = (id: JobId, result: unknown, token?: string) =>
    pgCheckpoint.checkpointPostgresResult(this.context, id, result, token);
  checkpointResultWithResult = (id: JobId, result: unknown, token?: string) =>
    pgCheckpoint.checkpointPostgresResultWithResult(this.context, id, result, token);
  changePriority = (id: JobId, priority: number, lifo?: boolean) =>
    pgMutations.changePostgresPriority(this.context, id, priority, lifo);
  changePriorityWithResult = (id: JobId, priority: number, lifo?: boolean) =>
    pgMutations.changePostgresPriorityWithResult(this.context, id, priority, lifo);
  changeDelay = (
    id: JobId,
    runAt: number,
    token?: string,
    options?: pgMutations.ChangePostgresDelayOptions
  ) => pgMutations.changePostgresDelay(this.context, id, runAt, token, options);
  changeDelayWithResult = (
    id: JobId,
    runAt: number,
    token?: string,
    options?: pgMutations.ChangePostgresDelayOptions
  ) => pgMutations.changePostgresDelayWithResult(this.context, id, runAt, token, options);
  moveToWaitingChildren = (id: JobId, token?: string) =>
    pgMutations.movePostgresJobToWaitingChildren(this.context, id, token);
  clearUniqueKey = (id: JobId) => pgMutations.clearPostgresJobUniqueKey(this.context, id);
  clearUniqueKeyWithResult = (id: JobId) =>
    pgMutations.clearPostgresJobUniqueKeyWithResult(this.context, id);
  removeDependency = (id: JobId) => pgRelations.removePostgresChildDependency(this.context, id);
  removeUnprocessedChildren = (parentId: JobId) =>
    removePostgresUnprocessedChildren(this.context, parentId);
  updateParent = (childId: JobId, parentId: JobId) =>
    pgRelations.updatePostgresJobParent(this.context, childId, parentId);
  promote = (id: JobId) => pgMutations.promotePostgresJob(this.context, id);
  promoteWithResult = (id: JobId) => pgMutations.promotePostgresJobWithResult(this.context, id);
  cancel = async (id: JobId) => (await pgTerminal.cancelPostgresJob(this.context, id)) !== null;
  cancelReturningQueue = (id: JobId) => pgTerminal.cancelPostgresJob(this.context, id);
  discard = (id: JobId, token?: string) => pgTerminal.discardPostgresJob(this.context, id, token);
  remove = (id: JobId, token?: string) => pgDestructive.removePostgresJob(this.context, id, token);
  removeDlq = (queue: string, id: JobId) =>
    pgTerminal.removePostgresDlqJob(this.context, queue, id);
  purgeDlq = (queue: string) => pgMaintenance.purgePostgresDlq(this.context, queue);
  clean = (queue: string, graceMs: number, state?: string, limit?: number) =>
    pgMaintenance.cleanPostgresQueue(this.context, queue, graceMs, state, limit);
  retry = (id: JobId, timestamp?: number) =>
    pgDestructive.retryPostgresTerminalJob(this.context, id, timestamp);
  pause = (queue: string, paused: boolean) =>
    pgControl.setPostgresPaused(this.context, queue, paused);
  setRateLimit = (
    q: string,
    limit: number | null,
    durationMs: number | null,
    ttlMs?: number | null
  ) => pgControl.setPostgresRateLimit(this.context, q, limit, durationMs, ttlMs);
  setConcurrency = (queue: string, limit: number | null, ttlMs?: number | null) =>
    pgControl.setPostgresConcurrency(this.context, queue, limit, ttlMs);
  setStallConfig = (q: string, config: Parameters<typeof pgControl.setPostgresStallConfig>[2]) =>
    pgControl.setPostgresStallConfig(this.context, q, config);
  setDlqConfig = (q: string, config: Parameters<typeof pgControl.setPostgresDlqConfig>[2]) =>
    pgControl.setPostgresDlqConfig(this.context, q, config);
  drain = (queue: string) => pgDestruction.drainPostgresQueue(this.context, queue);
  obliterate = (queue: string, opts?: ObliterateOptions) =>
    pgDestruction.obliteratePostgresQueue(this.context, queue, opts);
  promoteMany = (queue: string, count?: number) => promotePostgresJobs(this.context, queue, count);

  relayRegisterNode = (ns: string, id: string, info: RelayNodeInfo, leaseMs: number, max: number) =>
    pgRelay.registerPostgresRelayNode(this.context, ns, id, info, leaseMs, max);
  relayHeartbeatNode = (ns: string, id: string, leaseMs: number) =>
    pgRelay.heartbeatPostgresRelayNode(this.context, ns, id, leaseMs);
  relayUnregisterNode = (ns: string, id: string) =>
    pgRelay.unregisterPostgresRelayNode(this.context, ns, id);
  relaySweepExpiredNodes = (ns: string) => pgRelay.sweepPostgresRelayExpiredNodes(this.context, ns);
  relaySubscribe = (ns: string, id: string, ep: string, pattern: string) =>
    pgRelay.subscribePostgresRelay(this.context, ns, id, ep, pattern);
  relayUnsubscribe = (ns: string, id: string, ep: string, pattern?: string) =>
    pgRelay.unsubscribePostgresRelay(this.context, ns, id, ep, pattern);
  relayPublish = (
    ns: string,
    topic: string,
    data: string,
    opts: pgRelay.PostgresRelayPublishOpts
  ) => pgRelay.publishPostgresRelay(this.context, ns, topic, data, opts);
  relayReadInbox = (ns: string, id: string, afterSeq?: number, limit?: number) =>
    pgRelayAdmin.readPostgresRelayInbox(this.context, ns, id, afterSeq, limit);
  relayAckInbox = (ns: string, id: string, upToSeq: number) =>
    pgRelayAdmin.ackPostgresRelayInbox(this.context, ns, id, upToSeq);
  relayDeleteRetained = (ns: string, topic: string) =>
    pgRelayAdmin.deletePostgresRelayRetained(this.context, ns, topic);
  relayGetCounts = (ns: string) => pgRelayAdmin.getPostgresRelayCounts(this.context, ns);
  relayGetNodes = (ns: string, start?: number, end?: number) =>
    pgRelayAdmin.getPostgresRelayNodes(this.context, ns, start, end);
  relayGetSubscriptions = (ns: string, f?: RelaySubscriptionFilter, start?: number, end?: number) =>
    pgRelayAdmin.getPostgresRelaySubscriptions(this.context, ns, f, start, end);
  relayGetPatterns = (ns: string, start?: number, end?: number) =>
    pgRelayAdmin.getPostgresRelayPatterns(this.context, ns, start, end);
  relayGetRetained = (ns: string, start?: number, end?: number) =>
    pgRelayAdmin.getPostgresRelayRetained(this.context, ns, start, end);
  relayGetNamespaces = () => pgRelayAdmin.getPostgresRelayNamespaces(this.context);
}
