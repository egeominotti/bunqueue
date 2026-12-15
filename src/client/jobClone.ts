import type { FlowEntry, JobJson, JobJsonRaw, JobJsonSandbox, JobQueueMethods } from './types/job';
import type { JobOptions } from './types/options';
import { normalizeJobPrefix, type ParsedJobFields } from './jobJson';

const jobRawPrefixBindings = new WeakMap<object, string>();

export function bindJobRawPrefix(job: object, rawPrefix: string | undefined): void {
  if (typeof rawPrefix === 'string' && rawPrefix.length > 0) {
    jobRawPrefixBindings.set(job, rawPrefix);
  }
}

export function getJobRawPrefix(job: object): string | undefined {
  return jobRawPrefixBindings.get(job);
}

export function resolveQueuePrefix(queue: JobQueueMethods | undefined): string {
  const raw = queue?.prefix ?? queue?.opts?.prefixKey ?? queue?.opts?.prefix;
  return normalizeJobPrefix(raw);
}

export function initJobFields<T, R, N extends string>(
  target: ParsedJobFields<T, R, N> & { queueName: string; prefix?: string },
  queue: JobQueueMethods | undefined,
  name: N | undefined,
  data: T | undefined,
  opts: JobOptions,
  id: string
): void {
  target.id = id;
  target.name = (name ?? '') as N;
  target.data = data as T;
  target.queueName = queue?.name ?? '';
  target.prefix = resolveQueuePrefix(queue);
  target.attemptsMade = 0;
  target.attemptsStarted = 0;
  target.timestamp = opts.timestamp ?? Date.now();
  target.progress = 0;
  target.delay = typeof opts.delay === 'number' && opts.delay > 0 ? opts.delay : 0;
  target.stacktrace = null;
  target.stalledCounter = 0;
  target.priority = typeof opts.priority === 'number' ? opts.priority : 0;
  target.opts = opts;
  target.deduplicationId = opts.jobId ?? opts.deduplication?.id;
  target.gid = opts.group?.id !== undefined ? String(opts.group.id) : undefined;
  target.deferredFailure = opts.deferredFailure;
}

export function buildJobFlowEntry(
  job: { id: string; prefix: string; queueName: string; asJSON(): JobJsonRaw },
  parentKeyOpts?: Record<string, unknown>
): FlowEntry {
  return {
    jobData: job.asJSON(),
    jobId: job.id,
    prefix: job.prefix,
    queueName: job.queueName,
    ...(parentKeyOpts !== undefined ? { parentKeyOpts } : {}),
  };
}

export async function runBoundJobAdd(
  queue: JobQueueMethods | undefined,
  job: { id: string; name: string; data: unknown; opts: JobOptions }
): Promise<string> {
  if (!queue?.add) throw new Error('addJob: no queue bound to this Job');
  const added = await queue.add(job.name, job.data, job.opts);
  job.id = added.id;
  return added.id;
}

export function runBoundWaitUntilFinished<R>(
  queue: JobQueueMethods | undefined,
  id: string,
  queueEvents: unknown,
  ttl?: number
): Promise<R> {
  if (!queue?.waitJobUntilFinished) {
    return Promise.reject(new Error('waitUntilFinished: no connection'));
  }
  return queue.waitJobUntilFinished(id, queueEvents, ttl) as Promise<R>;
}

export async function runBoundRemoveDedupKey(
  queue: JobQueueMethods | undefined,
  job: { deduplicationId?: string; opts?: JobOptions }
): Promise<boolean> {
  const dedupId = job.deduplicationId ?? job.opts?.deduplication?.id;
  if (!dedupId || !queue?.removeDeduplicationKey) return false;
  return (await queue.removeDeduplicationKey(dedupId)) > 0;
}

export function runStaticAddJobLog(
  queue: JobQueueMethods,
  jobId: string,
  logRow: string,
  keepLogs?: number
): Promise<number> {
  if (!queue.addJobLog) {
    return Promise.reject(new Error('addJobLog: queue does not support addJobLog'));
  }
  return queue.addJobLog(jobId, logRow, keepLogs);
}

export function hydrateJobFromJob<T, R, N extends string>(
  target: ParsedJobFields<T, R, N> & { queueName: string; token?: string; prefix?: string },
  queueName: string,
  source: ParsedJobFields<T, R, N> & { queueName?: string; token?: string; prefix?: string },
  queue?: JobQueueMethods
): void {
  if (!source || typeof source !== 'object' || Array.isArray(source)) {
    throw new TypeError('Job.fromJob requires a Job object');
  }
  const opts: JobOptions = source.opts
    ? {
        ...source.opts,
        ...(source.opts.group ? { group: { ...source.opts.group } } : {}),
      }
    : {};
  target.id = source.id;
  target.name = source.name;
  target.data = source.data;
  target.queueName = queueName || source.queueName || '';
  target.attemptsMade = source.attemptsMade;
  target.attemptsStarted = source.attemptsStarted ?? source.attemptsMade;
  target.timestamp = source.timestamp;
  target.progress = source.progress;
  target.delay = source.delay;
  target.stacktrace = source.stacktrace ? [...source.stacktrace] : null;
  target.stalledCounter = source.stalledCounter;
  target.priority = source.priority;
  target.opts = opts;
  target.deduplicationId = source.deduplicationId;
  target.returnvalue = source.returnvalue;
  target.failedReason = source.failedReason;
  target.finishedOn = source.finishedOn;
  target.processedOn = source.processedOn;
  target.parentKey = source.parentKey;
  target.parent = source.parent ? { ...source.parent } : undefined;
  target.processedBy = source.processedBy;
  target.repeatJobKey = source.repeatJobKey;
  target.token = source.token;
  target.gid = source.gid ?? (opts.group?.id !== undefined ? String(opts.group.id) : undefined);
  target.deferredFailure = source.deferredFailure ?? opts.deferredFailure;
  if (queue) target.prefix = resolveQueuePrefix(queue);
  else if (source.prefix) target.prefix = normalizeJobPrefix(source.prefix);
}

export function buildBaseJobJsonSandbox<T, R, N extends string>(
  job: {
    queueName: string;
    prefix?: string;
    token?: string;
    attemptsStarted: number;
    stalledCounter: number;
    priority: number;
    parent?: { id: string; queueQualifiedName: string };
    processedBy?: string;
    deduplicationId?: string;
    repeatJobKey?: string;
    gid?: string;
    deferredFailure?: string;
  },
  json: JobJson<T, R, N>
): JobJsonSandbox<T, R, N> {
  const gid =
    job.gid ??
    json.gid ??
    (json.opts?.group?.id !== undefined ? String(json.opts.group.id) : undefined);
  const deferredFailure = job.deferredFailure ?? json.deferredFailure;
  const debounceId = json.opts?.debounce?.id;
  return {
    ...json,
    queueName: job.queueName,
    prefix: normalizeJobPrefix(job.prefix),
    ...(job.token !== undefined ? { token: job.token } : {}),
    attemptsStarted: job.attemptsStarted,
    stalledCounter: job.stalledCounter,
    priority: job.priority,
    ...(job.parent !== undefined ? { parent: job.parent } : {}),
    ...(job.processedBy !== undefined ? { processedBy: job.processedBy } : {}),
    ...(job.deduplicationId !== undefined ? { deduplicationId: job.deduplicationId } : {}),
    ...(debounceId !== undefined ? { debounceId } : {}),
    ...(job.repeatJobKey !== undefined ? { repeatJobKey: job.repeatJobKey } : {}),
    ...(gid !== undefined ? { gid } : {}),
    ...(deferredFailure !== undefined ? { deferredFailure } : {}),
  };
}
