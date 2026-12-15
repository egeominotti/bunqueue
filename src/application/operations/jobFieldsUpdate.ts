import { attemptCount, clampDuration } from '../../domain/job/optionBounds';
import { JOB_DEFAULTS } from '../../domain/job/constants';
import { parseJitter, parseMaxDelay } from '../../domain/job/create';
import { normalizeProgress, validateUpdatedJobData } from '../../domain/job/mutations';
import type { BackoffConfig, Job, JobId } from '../../domain/types/job';
import type { SqliteStorage } from '../../infrastructure/persistence/sqlite';
import { withWriteLock } from '../../shared/lock';
import type { JobManagementContext } from './jobManagement';

export interface MoveToDelayedEngineOpts {
  readonly fieldsToUpdate?: Record<string, unknown>;
  readonly skipAttempt?: boolean;
}

export interface RetryJobEngineOpts {
  readonly fieldsToUpdate?: Record<string, unknown>;
  readonly resetAttemptsMade?: boolean;
  readonly resetAttemptsStarted?: boolean;
}

export interface AppliedJobFieldsUpdate {
  readonly dataChanged: boolean;
  readonly progressChanged: boolean;
  readonly priorityChanged: boolean;
  readonly optionsChanged: boolean;
  readonly delayOverride?: number;
}

const FLOW_METADATA_KEYS = [
  '__parentId',
  '__parentQueue',
  '__childrenIds',
  '__flowParentId',
  '__flowParentIds',
] as const;

function plainRecord(value: unknown): Record<string, unknown> | null {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function mergeSafeFlowData(job: Pick<Job, 'data'>, userData: unknown): unknown {
  const current = plainRecord(job.data);
  const metadata = current
    ? Object.fromEntries(
        FLOW_METADATA_KEYS.filter((key) => Object.hasOwn(current, key)).map((key) => [
          key,
          current[key],
        ])
      )
    : {};
  if (Object.keys(metadata).length === 0) return userData;
  const next = plainRecord(userData);
  if (!next) throw new Error('flow job data must be an object');
  for (const key of Object.keys(next)) {
    if (key.startsWith('__')) throw new Error(`flow job data key is reserved: ${key}`);
  }
  return { ...next, ...metadata };
}

/** Pre-validate caller-supplied `fieldsToUpdate` before mutating active job ownership. */
export function assertValidFieldsToUpdate(fields: Record<string, unknown> | undefined): void {
  if (!fields) return;
  if (Object.hasOwn(fields, 'data')) {
    const dataError = validateUpdatedJobData(fields.data);
    if (dataError) throw new Error(dataError);
  }
  if (
    Object.hasOwn(fields, 'progress') &&
    typeof fields.progress === 'number' &&
    !Number.isFinite(fields.progress)
  ) {
    throw new Error('fieldsToUpdate.progress must be a finite number');
  }
}

/** Validate `fieldsToUpdate` against a target job (including flow metadata rules) without mutating it. */
export function assertApplicableFieldsUpdate(
  job: Pick<Job, 'data'>,
  fields: Record<string, unknown> | undefined
): void {
  assertValidFieldsToUpdate(fields);
  if (fields && Object.hasOwn(fields, 'data')) mergeSafeFlowData(job, fields.data);
}

function applyBackoffUpdate(job: Job, rawBackoff: unknown): boolean {
  if (typeof rawBackoff === 'number' && Number.isFinite(rawBackoff) && rawBackoff >= 0) {
    (job as { backoff: number }).backoff = rawBackoff;
    (job as { backoffConfig: BackoffConfig | null }).backoffConfig = null;
    return true;
  }
  const obj = plainRecord(rawBackoff);
  if (obj && typeof obj.type === 'string' && obj.type.trim().length > 0) {
    const delay =
      typeof obj.delay === 'number' && Number.isFinite(obj.delay) && obj.delay >= 0
        ? obj.delay
        : JOB_DEFAULTS.backoff;
    const maxDelay = parseMaxDelay(obj.maxDelay);
    const jitter = parseJitter(obj.jitter);
    (job as { backoff: number }).backoff = delay;
    (job as { backoffConfig: BackoffConfig | null }).backoffConfig = {
      type: obj.type,
      delay,
      ...(maxDelay !== undefined && { maxDelay }),
      ...(jitter !== undefined && { jitter }),
    };
    return true;
  }
  return false;
}

function applyOptionSource(
  job: Job,
  source: Record<string, unknown>,
  state: { priorityChanged: boolean; optionsChanged: boolean; delayOverride?: number }
): void {
  if (
    Object.hasOwn(source, 'priority') &&
    typeof source.priority === 'number' &&
    Number.isFinite(source.priority)
  ) {
    (job as { priority: number }).priority = source.priority;
    state.priorityChanged = true;
  }
  if (
    Object.hasOwn(source, 'delay') &&
    typeof source.delay === 'number' &&
    Number.isFinite(source.delay) &&
    source.delay >= 0
  ) {
    state.delayOverride = clampDuration(source.delay);
  }
  const rawAttempts = Object.hasOwn(source, 'maxAttempts')
    ? source.maxAttempts
    : Object.hasOwn(source, 'attempts')
      ? source.attempts
      : undefined;
  if (typeof rawAttempts === 'number' && Number.isFinite(rawAttempts)) {
    (job as { maxAttempts: number }).maxAttempts = attemptCount(rawAttempts);
    state.optionsChanged = true;
  }
  if (Object.hasOwn(source, 'backoff') && applyBackoffUpdate(job, source.backoff)) {
    state.optionsChanged = true;
  }
}

/** Apply whitelisted BullMQ v6 `fieldsToUpdate` safely onto a Job in-place. */
export function applyJobFieldsUpdate(
  job: Job,
  fields: Record<string, unknown> | undefined
): AppliedJobFieldsUpdate {
  if (!fields) {
    return {
      dataChanged: false,
      progressChanged: false,
      priorityChanged: false,
      optionsChanged: false,
    };
  }
  assertApplicableFieldsUpdate(job, fields);
  const state: {
    dataChanged: boolean;
    progressChanged: boolean;
    priorityChanged: boolean;
    optionsChanged: boolean;
    delayOverride?: number;
  } = { dataChanged: false, progressChanged: false, priorityChanged: false, optionsChanged: false };

  if (Object.hasOwn(fields, 'data')) {
    (job as { data: unknown }).data = mergeSafeFlowData(job, fields.data);
    state.dataChanged = true;
  }
  if (Object.hasOwn(fields, 'progress') && typeof fields.progress === 'number') {
    const msg =
      Object.hasOwn(fields, 'progressMessage') && typeof fields.progressMessage === 'string'
        ? fields.progressMessage
        : undefined;
    const norm = normalizeProgress(fields.progress, msg);
    job.progress = Math.max(0, Math.min(100, norm.progress));
    if (norm.message !== undefined) job.progressMessage = norm.message;
    state.progressChanged = true;
  }
  if (Object.hasOwn(fields, 'progressMessage')) {
    if (fields.progressMessage === null || typeof fields.progressMessage === 'string') {
      job.progressMessage = fields.progressMessage;
      state.progressChanged = true;
    }
  }
  if (Object.hasOwn(fields, 'deferredFailure')) {
    if (typeof fields.deferredFailure === 'string' && fields.deferredFailure.length > 0) {
      job.deferredFailure = fields.deferredFailure;
      state.optionsChanged = true;
    } else if (
      fields.deferredFailure === null ||
      fields.deferredFailure === '' ||
      fields.deferredFailure === undefined
    ) {
      delete job.deferredFailure;
      state.optionsChanged = true;
    }
  }
  const nestedOpts = Object.hasOwn(fields, 'opts') ? plainRecord(fields.opts) : null;
  if (nestedOpts) applyOptionSource(job, nestedOpts, state);
  applyOptionSource(job, fields, state);
  return state;
}

/** Persist non-runAt columns touched by `applyJobFieldsUpdate` into SQLite. */
export function persistUpdatedJobFields(
  job: Job,
  applied: AppliedJobFieldsUpdate,
  storage: SqliteStorage | null
): void {
  if (!storage) return;
  if (applied.dataChanged) storage.updateJobData(job.id, job.data);
  if (applied.progressChanged) {
    storage.updateJobProgress(job.id, job.progress, job.progressMessage, job.lastHeartbeat);
  }
  if (applied.priorityChanged) storage.updateJobPriority(job.id, job.priority, job.lifo);
  if (applied.optionsChanged) storage.updateJobOptions(job);
}

/** Change delay + apply `fieldsToUpdate` atomically for a queued (non-active) job. */
export async function changeWaitingDelayWithOpts(
  jobId: JobId,
  delay: number,
  ctx: JobManagementContext,
  opts?: MoveToDelayedEngineOpts
): Promise<boolean> {
  assertValidFieldsToUpdate(opts?.fieldsToUpdate);
  const location = ctx.jobIndex.get(jobId);
  if (location?.type !== 'queue') return false;

  return withWriteLock(ctx.shardLocks[location.shardIdx], () => {
    const shard = ctx.shards[location.shardIdx];
    const q = shard.queues.get(location.queueName);
    const job = q?.find(jobId);
    if (!q || !job) return false;

    assertApplicableFieldsUpdate(job, opts?.fieldsToUpdate);
    const now = Date.now();
    const prevRunAt = job.runAt;
    const prevPriority = job.priority;
    const newRunAt = now + delay;
    const applied = applyJobFieldsUpdate(job, opts?.fieldsToUpdate);
    if (applied.priorityChanged && job.priority !== prevPriority) {
      const nextPriority = job.priority;
      (job as { priority: number }).priority = prevPriority;
      q.updatePriority(jobId, nextPriority, job.lifo);
    }
    q.updateRunAt(jobId, newRunAt);
    shard.updateDelayed(jobId, newRunAt, newRunAt > now);
    if (newRunAt <= now || newRunAt < prevRunAt) shard.notify(location.queueName);
    ctx.storage?.updateRunAt(jobId, newRunAt);
    persistUpdatedJobFields(job, applied, ctx.storage);
    return true;
  });
}
