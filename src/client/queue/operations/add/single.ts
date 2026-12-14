import { rehydrateEmbeddedPushError, toPushError } from '../../../errors';
import { getSharedManager } from '../../../manager';
import { removeJobDeduplicationKey } from '../../../jobDeduplication';
import type { TcpConnectionPool } from '../../../tcpPool';
import type { Job, JobOptions } from '../../../types';
import { toPublicJob } from '../../../types';
import { jobId } from '../../../../domain/types/job';
import { normalizeKeepJobs } from '../../../../domain/types/jobs/retention';
import { createJobProxy } from '../../jobProxy';
import type { AddContext } from '../../types/add';
import {
  buildJobData,
  buildPushPayload,
  buildRepeatOptions,
  EMPTY_JOB_OPTIONS,
  mergeJobOptions,
  reflectionMeta,
  resolveGroupId,
} from './payload';
import { addOptionsError } from './validation';
import { progressUpdate } from '../../commandArgs';

export async function add<T>(
  context: AddContext,
  jobName: string,
  data: T,
  options?: JobOptions
): Promise<Job<T>> {
  const merged = mergeJobOptions(context.opts.defaultJobOptions, options);
  const optionsError = addOptionsError(merged);
  if (optionsError) throw new Error(optionsError);
  const jobData = buildJobData(data, merged);

  if (context.embedded) {
    const manager = getSharedManager(context.opts.dataPath);
    const removeOnComplete = normalizeKeepJobs(merged.removeOnComplete);
    const removeOnFail = normalizeKeepJobs(merged.removeOnFail);
    const repeat = merged.repeat ? buildRepeatOptions(merged.repeat) : undefined;

    let job;
    try {
      job = await manager.push(context.name, {
        name: jobName,
        data: jobData,
        priority: merged.group?.priority ?? merged.priority,
        delay: merged.delay,
        maxAttempts: merged.attempts,
        backoff: merged.backoff,
        ttl: merged.ttl,
        timeout: merged.timeout,
        uniqueKey: merged.deduplication?.id,
        customId: merged.jobId,
        dependsOn: merged.dependsOn?.map((id: string) => jobId(id)),
        tags: merged.tags,
        groupId: resolveGroupId(merged),
        groupMaxSize: merged.group?.maxSize,
        dedup: merged.deduplication
          ? {
              ttl: merged.deduplication.ttl,
              extend: merged.deduplication.extend,
              replace: merged.deduplication.replace,
              keepLastIfActive: merged.deduplication.keepLastIfActive,
            }
          : undefined,
        lifo: merged.lifo,
        removeOnComplete,
        removeOnFail,
        stallTimeout: merged.stallTimeout,
        durable: merged.durable,
        repeat,
        parentId: merged.parent ? jobId(merged.parent.id) : undefined,
        stackTraceLimit: merged.stackTraceLimit,
        keepLogs: merged.keepLogs,
        sizeLimit: merged.sizeLimit,
        failParentOnFailure: merged.failParentOnFailure,
        removeDependencyOnFailure: merged.removeDependencyOnFailure,
        continueParentOnFailure: merged.continueParentOnFailure,
        ignoreDependencyOnFailure: merged.ignoreDependencyOnFailure,
        timestamp: merged.timestamp,
        debounceId: merged.debounce?.id,
        debounceTtl: merged.debounce?.ttl,
        weight: merged.weight,
        telemetry: merged.telemetry,
      });
    } catch (error) {
      throw rehydrateEmbeddedPushError(error);
    }

    return toPublicJob<T>({
      job,
      name: jobName,
      updateProgress: async (id, progress, message) => {
        const update = progressUpdate(progress, message);
        await manager.updateProgress(jobId(id), update.progress, update.message);
      },
      // async without await: the public callback contract is asynchronous.
      log: async (id, message) => {
        manager.addLog(jobId(id), message);
      },
      stream: (id, data, opts) => manager.streamJobChunkAsync(jobId(id), data, opts?.event),
      getState: (id) => context.getJobState(id),
      remove: (id) => context.removeAsync(id),
      retry: (id) => context.retryJob(id),
      getChildrenValues: (id) => context.getChildrenValues(id),
      updateData: (id, value) => context.updateJobData(id, value),
      promote: (id) => context.promoteJob(id),
      changeDelay: (id, delay) => context.changeJobDelay(id, delay),
      changePriority: (id, value) => context.changeJobPriority(id, value),
      extendLock: (id, token, duration) => context.extendJobLock(id, token, duration),
      clearLogs: (id, keepLogs) => context.clearJobLogs(id, keepLogs),
      getDependencies: (id, opts) => context.getJobDependencies(id, opts),
      getDependenciesCount: (id, opts) => context.getJobDependenciesCount(id, opts),
      moveToCompleted: (id, result, token) => context.moveJobToCompleted(id, result, token),
      moveToFailed: (id, error, token) => context.moveJobToFailed(id, error, token),
      moveToWait: (id, token) => context.moveJobToWait(id, token),
      moveToDelayed: (id, timestamp, token) => context.moveJobToDelayed(id, timestamp, token),
      moveToWaitingChildren: (id, token, opts) => context.moveJobToWaitingChildren(id, token, opts),
      waitUntilFinished: (id, queueEvents, ttl) =>
        context.waitJobUntilFinished(id, queueEvents, ttl),
      removeDeduplicationKey: (id) => removeJobDeduplicationKey(id, true, null),
      discard: (id) => {
        void manager.discard(jobId(id)).catch(() => {});
      },
      getFailedChildrenValues: (id) => manager.getFailedChildrenValues(jobId(id)),
      getIgnoredChildrenFailures: (id) => manager.getIgnoredChildrenFailures(jobId(id)),
      removeChildDependency: (id) => manager.removeChildDependency(jobId(id)),
      removeUnprocessedChildren: async (id) => {
        await manager.removeUnprocessedChildren(jobId(id));
      },
    });
  }

  const tcp = context.tcp as TcpConnectionPool;
  const response = await tcp.send(buildPushPayload(context.name, jobName, jobData, merged));
  if (!response.ok) {
    throw toPushError((response.error as string | undefined) ?? 'Failed to add job');
  }

  return createJobProxy(
    response.id as string,
    jobName,
    data,
    context.jobProxyCtx ?? {
      queueName: context.name,
      tcp,
      getJobState: context.getJobState,
      removeAsync: context.removeAsync,
      retryJob: context.retryJob,
      getChildrenValues: context.getChildrenValues,
    },
    merged === EMPTY_JOB_OPTIONS ? undefined : reflectionMeta(merged)
  );
}
