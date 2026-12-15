import type { Job, JobJson, JobJsonRaw } from '../../types';
import { formatQueueQualifiedName } from '../../jobJson';
import type { JobReflectionMeta, ReflectedFields } from '../types/job';
import { serializeReturnvalue } from '../jobMetadata';

export function buildJobJson<T>(job: Job<T>): JobJson<T> {
  return {
    id: job.id,
    name: job.name,
    data: job.data,
    opts: job.opts,
    progress: job.progress,
    delay: job.delay,
    timestamp: job.timestamp,
    attemptsMade: job.attemptsMade,
    stacktrace: job.stacktrace,
    returnvalue: job.returnvalue,
    failedReason: job.failedReason,
    processedOn: job.processedOn,
    finishedOn: job.finishedOn,
    queueQualifiedName:
      job.queueQualifiedName ?? formatQueueQualifiedName(job.prefix, job.queueName),
    parentKey: job.parentKey,
    ...(job.gid !== undefined ? { gid: job.gid } : {}),
    ...(job.deferredFailure !== undefined ? { deferredFailure: job.deferredFailure } : {}),
  };
}

export function buildJobJsonRaw<T>(job: Job<T>): JobJsonRaw {
  return {
    id: job.id,
    name: job.name,
    data: JSON.stringify(job.data),
    opts: JSON.stringify(job.opts),
    progress: String(job.progress),
    delay: String(job.delay),
    timestamp: String(job.timestamp),
    attemptsMade: String(job.attemptsMade),
    stacktrace: job.stacktrace ? JSON.stringify(job.stacktrace) : null,
    returnvalue: serializeReturnvalue(job.returnvalue),
    failedReason: job.failedReason,
    processedOn: job.processedOn === undefined ? undefined : String(job.processedOn),
    finishedOn: job.finishedOn === undefined ? undefined : String(job.finishedOn),
    parentKey: job.parentKey,
    ...(job.gid !== undefined ? { gid: job.gid } : {}),
    ...(job.deferredFailure !== undefined ? { deferredFailure: job.deferredFailure } : {}),
  };
}

export function reflectFields(
  id: string,
  queueName: string,
  meta?: JobReflectionMeta
): ReflectedFields {
  const opts = meta?.opts ?? {};
  const parent = opts.parent;
  const repeat = opts.repeat;
  const pattern = repeat?.pattern ?? (repeat?.every ? `every:${repeat.every}` : '');
  return {
    delay: meta?.delay ?? 0,
    priority: meta?.priority ?? 0,
    opts,
    deduplicationId: opts.jobId ?? opts.deduplication?.id,
    parentKey: parent ? `${parent.queue}:${parent.id}` : undefined,
    parent: parent ? { id: parent.id, queueQualifiedName: parent.queue } : undefined,
    repeatJobKey: repeat ? `${queueName}:${id}:${pattern}` : undefined,
    stacktrace: meta?.stacktrace ?? null,
    returnvalue: meta?.returnvalue,
    failedReason: meta?.failedReason,
    gid: meta?.gid ?? (opts.group?.id !== undefined ? String(opts.group.id) : undefined),
    deferredFailure: meta?.deferredFailure ?? opts.deferredFailure,
  };
}
