import {
  normalizeKeepJobs,
  sanitizeJobTelemetry,
  validateKeepJobs,
  type BackoffConfig,
  type Job,
  type JobInput,
  type JobTelemetryOptions,
  type KeepJobsPolicy,
  type RepeatConfig,
} from '../../domain/types/job';
import { getGroupFifoOrder } from '../../domain/job/groupFifoOrder';
import { storageLog } from '../../shared/logger';
import { decodeMessagePack, encodeMessagePack } from '../../shared/msgpack';

export interface StoredJobOptions {
  attemptsStarted?: number;
  cronName?: string;
  manuallyParked?: boolean;
  weight?: number;
  processedBy?: string;
  deferredFailure?: string;
  telemetry?: JobTelemetryOptions;
  removeOnComplete?: KeepJobsPolicy;
  removeOnFail?: KeepJobsPolicy;
  backoffConfig: BackoffConfig | null;
  repeat: RepeatConfig | null;
  stackTraceLimit: number;
  keepLogs: number | null;
  sizeLimit: number | null;
  deduplicationTtl: number | null;
  deduplicationExtend: boolean;
  deduplicationReplace: boolean;
  deduplicationKeepLastIfActive?: boolean;
  deduplicationNextJob?: JobInput;
  deduplicationReschedule?: boolean;
  debounceId: string | null;
  debounceTtl: number | null;
  durable: boolean;
  groupFifoOrder: string | null;
}

const DEFAULTS: StoredJobOptions = {
  backoffConfig: null,
  repeat: null,
  stackTraceLimit: 10,
  keepLogs: null,
  sizeLimit: null,
  deduplicationTtl: null,
  deduplicationExtend: false,
  deduplicationReplace: false,
  debounceId: null,
  debounceTtl: null,
  durable: false,
  groupFifoOrder: null,
};

function validStoredOrder(value: unknown): string | null {
  return typeof value === 'string' && /^[1-9]\d*$/.test(value) ? value : null;
}

/** Persist generation policies that do not have dedicated legacy columns. */
export function encodeJobOptions(job: Job): Uint8Array {
  const options = {
    ...(typeof job.attemptsStarted === 'number' &&
      Number.isSafeInteger(job.attemptsStarted) &&
      job.attemptsStarted >= 0 && { attemptsStarted: job.attemptsStarted }),
    ...(job.cronName !== undefined && { cronName: job.cronName }),
    ...(job.manuallyParked && { manuallyParked: true }),
    ...(job.weight !== undefined && job.weight > 1 && { weight: job.weight }),
    ...(job.processedBy !== undefined && { processedBy: job.processedBy }),
    ...(typeof job.deferredFailure === 'string' &&
      job.deferredFailure.length > 0 && { deferredFailure: job.deferredFailure }),
    ...(job.telemetry !== undefined && { telemetry: job.telemetry }),
    ...(typeof job.removeOnComplete !== 'boolean' && { removeOnComplete: job.removeOnComplete }),
    ...(typeof job.removeOnFail !== 'boolean' && { removeOnFail: job.removeOnFail }),
    backoffConfig: job.backoffConfig,
    repeat: job.repeat,
    stackTraceLimit: job.stackTraceLimit,
    keepLogs: job.keepLogs,
    sizeLimit: job.sizeLimit,
    deduplicationTtl: job.deduplicationTtl,
    deduplicationExtend: job.deduplicationExtend,
    deduplicationReplace: job.deduplicationReplace,
    ...(job.deduplicationKeepLastIfActive && { deduplicationKeepLastIfActive: true }),
    ...(job.deduplicationNextJob !== undefined && {
      deduplicationNextJob: job.deduplicationNextJob,
    }),
    ...(job.deduplicationReschedule && { deduplicationReschedule: true }),
    debounceId: job.debounceId,
    debounceTtl: job.debounceTtl,
    durable: job.durable ?? false,
  } satisfies Omit<StoredJobOptions, 'groupFifoOrder'>;
  const order = getGroupFifoOrder(job);
  return encodeMessagePack(
    order === null ? options : { ...options, groupFifoOrder: String(order) }
  );
}

/** Decode current blobs while giving pre-v34 rows their historical defaults. */
export function decodeJobOptions(blob: Uint8Array | null, context: string): StoredJobOptions {
  if (!blob) return { ...DEFAULTS };
  try {
    const decoded = decodeMessagePack<Partial<StoredJobOptions>>(blob);
    const telemetry = sanitizeJobTelemetry(decoded.telemetry);
    return {
      ...(typeof decoded.attemptsStarted === 'number' &&
        Number.isSafeInteger(decoded.attemptsStarted) &&
        decoded.attemptsStarted >= 0 && { attemptsStarted: decoded.attemptsStarted }),
      ...(typeof decoded.cronName === 'string' && { cronName: decoded.cronName }),
      ...(decoded.manuallyParked === true && { manuallyParked: true }),
      ...(typeof decoded.weight === 'number' &&
        Number.isSafeInteger(decoded.weight) &&
        decoded.weight > 1 && { weight: decoded.weight }),
      ...(typeof decoded.processedBy === 'string' &&
        decoded.processedBy.length > 0 && { processedBy: decoded.processedBy }),
      ...(typeof decoded.deferredFailure === 'string' &&
        decoded.deferredFailure.length > 0 && { deferredFailure: decoded.deferredFailure }),
      ...(telemetry !== undefined && { telemetry }),
      ...(decoded.removeOnComplete !== undefined &&
        typeof decoded.removeOnComplete !== 'boolean' &&
        validateKeepJobs(decoded.removeOnComplete, 'removeOnComplete') === null && {
          removeOnComplete: normalizeKeepJobs(decoded.removeOnComplete),
        }),
      ...(decoded.removeOnFail !== undefined &&
        typeof decoded.removeOnFail !== 'boolean' &&
        validateKeepJobs(decoded.removeOnFail, 'removeOnFail') === null && {
          removeOnFail: normalizeKeepJobs(decoded.removeOnFail),
        }),
      backoffConfig: decoded.backoffConfig ?? null,
      repeat: decoded.repeat ?? null,
      stackTraceLimit: decoded.stackTraceLimit ?? 10,
      keepLogs: decoded.keepLogs ?? null,
      sizeLimit: decoded.sizeLimit ?? null,
      deduplicationTtl: decoded.deduplicationTtl ?? null,
      deduplicationExtend: decoded.deduplicationExtend ?? false,
      deduplicationReplace: decoded.deduplicationReplace ?? false,
      ...(decoded.deduplicationKeepLastIfActive === true && {
        deduplicationKeepLastIfActive: true,
      }),
      ...(decoded.deduplicationNextJob !== undefined &&
        typeof decoded.deduplicationNextJob === 'object' &&
        decoded.deduplicationNextJob !== null && {
          deduplicationNextJob: decoded.deduplicationNextJob,
        }),
      ...(decoded.deduplicationReschedule === true && { deduplicationReschedule: true }),
      debounceId: decoded.debounceId ?? null,
      debounceTtl: decoded.debounceTtl ?? null,
      durable: decoded.durable ?? false,
      groupFifoOrder: validStoredOrder(decoded.groupFifoOrder),
    };
  } catch (error) {
    storageLog.error('Job options decode error', { context, error: String(error) });
    return { ...DEFAULTS };
  }
}
