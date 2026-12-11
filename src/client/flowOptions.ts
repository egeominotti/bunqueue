import type { JobInput, JobId } from '../domain/types/job';
import { normalizeKeepJobs, validateKeepJobs } from '../domain/types/jobs/retention';
import { normalizeGroupId } from './groupId';
import type { JobOptions } from './types';

/** Options intentionally unsupported by BullMQ-compatible atomic flows. */
export function assertAtomicFlowOptions(opts: JobOptions): void {
  if (opts.repeat) throw new Error('repeat is not supported inside an atomic flow');
  if (opts.deduplication) {
    throw new Error('deduplication is not supported inside an atomic flow');
  }
  if (opts.debounce) throw new Error('debounce is not supported inside an atomic flow');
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
  assertAtomicFlowOptions(opts);
  return {
    name,
    data,
    priority: opts.group?.priority ?? opts.priority,
    delay: opts.delay,
    maxAttempts: opts.attempts,
    backoff: opts.backoff,
    timeout: opts.timeout,
    customId: opts.jobId,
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
    groupId: opts.group ? normalizeGroupId(opts.group.id) : undefined,
    groupMaxSize: opts.group?.maxSize,
  };
}
