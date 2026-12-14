import type { JobInput, JobId } from '../domain/types/job';
import { normalizeKeepJobs, validateKeepJobs } from '../domain/types/jobs/retention';
import { normalizeGroupId } from './groupId';
import type { JobOptions } from './types';

/** Options intentionally unsupported by BullMQ-compatible atomic flows. */
export function assertAtomicFlowOptions(opts: JobOptions, isRoot = true): void {
  if (opts.repeat) throw new Error('repeat is not supported inside an atomic flow');
  if (opts.deduplication) {
    if (!isRoot) {
      throw new Error('deduplication is only supported on the root node of an atomic flow');
    }
    if (opts.deduplication.replace) {
      throw new Error('deduplication.replace is not supported inside an atomic flow');
    }
    if (opts.deduplication.keepLastIfActive) {
      throw new Error('deduplication.keepLastIfActive is not supported inside an atomic flow');
    }
  }
  if (opts.debounce && !isRoot) {
    throw new Error('debounce is only supported on the root node of an atomic flow');
  }
  if (opts.parent) throw new Error('FlowProducer owns parent links; opts.parent is not allowed');
  const rocError = validateKeepJobs(opts.removeOnComplete, 'removeOnComplete');
  if (rocError) throw new Error(rocError);
  const rofError = validateKeepJobs(opts.removeOnFail, 'removeOnFail');
  if (rofError) throw new Error(rofError);
}

/** Convert public JobOptions into the domain input used by the atomic broker command. */
export function flowJobInput(
  name: string,
  data: unknown,
  opts: JobOptions,
  links: {
    parentId?: JobId;
    dependsOn?: JobId[];
    childrenIds?: JobId[];
  } = {}
): JobInput {
  const isRoot = links.parentId === undefined;
  assertAtomicFlowOptions(opts, isRoot);
  const uniqueKey = opts.deduplication?.id ?? opts.debounce?.id;
  const dedup = opts.deduplication
    ? {
        ttl: opts.deduplication.ttl,
        extend: opts.deduplication.extend,
        keepLastIfActive: opts.deduplication.keepLastIfActive,
      }
    : opts.debounce
      ? { ttl: opts.debounce.ttl }
      : undefined;
  return {
    name,
    data,
    priority: opts.group?.priority ?? opts.priority,
    delay: opts.delay,
    maxAttempts: opts.attempts,
    backoff: opts.backoff,
    timeout: opts.timeout,
    customId: opts.jobId,
    uniqueKey,
    dedup,
    debounceId: opts.debounce?.id,
    debounceTtl: opts.debounce?.ttl,
    dependsOn: links.dependsOn,
    childrenIds: links.childrenIds,
    parentId: links.parentId,
    lifo: opts.lifo,
    removeOnComplete: normalizeKeepJobs(opts.removeOnComplete),
    removeOnFail: normalizeKeepJobs(opts.removeOnFail),
    durable: opts.durable,
    stallTimeout: opts.stallTimeout,
    stackTraceLimit: opts.stackTraceLimit,
    keepLogs: opts.keepLogs,
    sizeLimit: opts.sizeLimit,
    failParentOnFailure: opts.failParentOnFailure,
    removeDependencyOnFailure: opts.removeDependencyOnFailure,
    continueParentOnFailure: opts.continueParentOnFailure,
    ignoreDependencyOnFailure: opts.ignoreDependencyOnFailure,
    timestamp: opts.timestamp,
    weight: opts.weight,
    telemetry: opts.telemetry,
    groupId: opts.group ? normalizeGroupId(opts.group.id) : undefined,
    groupMaxSize: opts.group?.maxSize,
  };
}
