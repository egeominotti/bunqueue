import { rehydrateEmbeddedPushError, toPushError } from '../../../errors';
import { getSharedManager } from '../../../manager';
import type { TcpConnectionPool } from '../../../tcpPool';
import type { Job, JobOptions } from '../../../types';
import { jobId } from '../../../../domain/types/job';
import { normalizeKeepJobs } from '../../../../domain/types/jobs/retention';
import { createJobProxy, createSimpleJob } from '../../jobProxy';
import type { AddContext, ExtendedJobOptions } from '../../types/add';
import {
  buildBulkWireJob,
  buildEmbeddedDedup,
  buildJobData,
  buildRepeatOptions,
  EMPTY_JOB_OPTIONS,
  mergeJobOptions,
  reflectionMeta,
  resolveContextPrefix,
  resolveGroupId,
} from './payload';
import { assertBulkOptions } from './validation';

export async function addBulk<T>(
  context: AddContext,
  jobs: Array<{ name: string; data: T; opts?: JobOptions }>,
  skipValidation = false
): Promise<Job<T>[]> {
  if (jobs.length === 0) return [];
  const now = Date.now();
  const defaults = context.opts.defaultJobOptions;
  const len = jobs.length;
  const merged = new Array<ExtendedJobOptions>(len);
  for (let i = 0; i < len; i++) {
    merged[i] = mergeJobOptions(defaults, jobs[i].opts);
  }
  // Reject the whole bulk before anything is sent or admitted, as PUSHB does.
  if (!skipValidation) assertBulkOptions(merged);

  if (context.embedded) {
    const manager = getSharedManager(context.opts.dataPath);
    const inputs = jobs.map(({ name, data }, index) => {
      const options = merged[index];
      const removeOnComplete = normalizeKeepJobs(options.removeOnComplete);
      const removeOnFail = normalizeKeepJobs(options.removeOnFail);
      return {
        name,
        data: buildJobData(data, options),
        priority: options.group?.priority ?? options.priority,
        delay: options.delay,
        maxAttempts: options.attempts,
        backoff: options.backoff,
        timeout: options.timeout,
        ttl: options.ttl,
        customId: options.jobId,
        uniqueKey: options.deduplication?.id,
        dependsOn: options.dependsOn?.map((id: string) => jobId(id)),
        parentId: options.parent ? jobId(options.parent.id) : undefined,
        tags: options.tags,
        groupId: resolveGroupId(options),
        groupMaxSize: options.group?.maxSize,
        stallTimeout: options.stallTimeout,
        timestamp: options.timestamp,
        removeOnComplete,
        removeOnFail,
        repeat: options.repeat ? buildRepeatOptions(options.repeat) : undefined,
        durable: options.durable,
        lifo: options.lifo,
        stackTraceLimit: options.stackTraceLimit,
        keepLogs: options.keepLogs,
        sizeLimit: options.sizeLimit,
        failParentOnFailure: options.failParentOnFailure,
        removeDependencyOnFailure: options.removeDependencyOnFailure,
        continueParentOnFailure: options.continueParentOnFailure,
        ignoreDependencyOnFailure: options.ignoreDependencyOnFailure,
        dedup: buildEmbeddedDedup(options.deduplication),
        deferredFailure: options.deferredFailure,
        debounceId: options.debounce?.id,
        debounceTtl: options.debounce?.ttl,
        weight: options.weight,
        telemetry: options.telemetry,
      };
    });

    let ids;
    try {
      ids = await manager.pushBatch(context.name, inputs);
    } catch (error) {
      throw rehydrateEmbeddedPushError(error);
    }
    const prefix = resolveContextPrefix(context as AddContext & { prefixKey?: string });
    const simpleCtx = {
      queueName: context.name,
      ...(prefix ? { prefix } : {}),
      embedded: context.embedded,
      tcp: context.tcp,
      getJobState: context.getJobState,
      removeAsync: context.removeAsync,
      retryJob: context.retryJob,
      getChildrenValues: context.getChildrenValues,
    };
    const result = new Array<Job<T>>(ids.length);
    for (let i = 0; i < ids.length; i++) {
      const opt = merged[i];
      result[i] = createSimpleJob(
        String(ids[i]),
        jobs[i].name,
        jobs[i].data,
        now,
        simpleCtx,
        opt === EMPTY_JOB_OPTIONS && !prefix ? undefined : reflectionMeta(opt, prefix)
      );
    }
    return result;
  }

  const tcp = context.tcp as TcpConnectionPool;
  const batchJobs = new Array<Record<string, unknown>>(len);
  for (let i = 0; i < len; i++) {
    batchJobs[i] = buildBulkWireJob(jobs[i].name, jobs[i].data, merged[i]);
  }

  const response = await tcp.send({ cmd: 'PUSHB', queue: context.name, jobs: batchJobs });
  if (response?.ok !== true) {
    throw toPushError(typeof response?.error === 'string' ? response.error : 'Failed to add jobs');
  }
  if (!Array.isArray(response.ids) || response.ids.length !== jobs.length) {
    const actual = Array.isArray(response.ids) ? response.ids.length : typeof response.ids;
    throw new Error(`Invalid PUSHB response: expected ${jobs.length} job IDs, got ${actual}`);
  }
  const ids = response.ids as string[];
  const prefix = resolveContextPrefix(context as AddContext & { prefixKey?: string });
  const proxyCtx = context.jobProxyCtx
    ? prefix
      ? { ...context.jobProxyCtx, prefix }
      : context.jobProxyCtx
    : {
        queueName: context.name,
        ...(prefix ? { prefix } : {}),
        tcp,
        getJobState: context.getJobState,
        removeAsync: context.removeAsync,
        retryJob: context.retryJob,
        getChildrenValues: context.getChildrenValues,
      };
  const result = new Array<Job<T>>(ids.length);
  for (let i = 0; i < ids.length; i++) {
    const opt = merged[i];
    result[i] = createJobProxy(
      ids[i],
      jobs[i].name,
      jobs[i].data,
      proxyCtx,
      opt === EMPTY_JOB_OPTIONS && !prefix ? undefined : reflectionMeta(opt, prefix),
      now
    );
  }
  return result;
}
