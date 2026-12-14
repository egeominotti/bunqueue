import type { JobJson, JobJsonSandbox, JobOptions } from './types';
import type { ParsedJobFields } from './jobJson';

export function hydrateJobFromJob<T, R, N extends string>(
  target: ParsedJobFields<T, R, N> & { queueName: string; token?: string },
  queueName: string,
  source: ParsedJobFields<T, R, N> & { queueName?: string; token?: string }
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
}

export function buildBaseJobJsonSandbox<T, R, N extends string>(
  job: {
    queueName: string;
    token?: string;
    attemptsStarted: number;
    stalledCounter: number;
    priority: number;
    parent?: { id: string; queueQualifiedName: string };
    processedBy?: string;
    deduplicationId?: string;
    repeatJobKey?: string;
    gid?: string;
  },
  json: JobJson<T, R, N>
): JobJsonSandbox<T, R, N> {
  const gid =
    job.gid ??
    json.gid ??
    (json.opts?.group?.id !== undefined ? String(json.opts.group.id) : undefined);
  return {
    ...json,
    queueName: job.queueName,
    prefix: 'bull',
    ...(job.token !== undefined ? { token: job.token } : {}),
    attemptsStarted: job.attemptsStarted,
    stalledCounter: job.stalledCounter,
    priority: job.priority,
    ...(job.parent !== undefined ? { parent: job.parent } : {}),
    ...(job.processedBy !== undefined ? { processedBy: job.processedBy } : {}),
    ...(job.deduplicationId !== undefined ? { deduplicationId: job.deduplicationId } : {}),
    ...(job.repeatJobKey !== undefined ? { repeatJobKey: job.repeatJobKey } : {}),
    ...(gid !== undefined ? { gid } : {}),
  };
}
