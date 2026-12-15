import type {
  BackoffConfig,
  Job,
  JobId,
  JobInput,
  JobTimelineEntry,
  RepeatConfig,
} from '../types/jobs/model';
import type { KeepJobsPolicy } from '../types/jobs/retention';
import type { JobTelemetryOptions } from '../types/jobs/telemetry';
import { decodeNativeMessagePack } from '../../shared/msgpack/decode';
import { RawMsgpackData } from '../../shared/msgpack/rawData';
import {
  type EncoderState,
  MSGPACK_ENCODE,
  type MsgpackValueWriter,
} from '../../shared/msgpack/slab';
import { encodeCompactJob } from './compactJobMsgpack';
import { COMPACT_JOB_PROTOTYPE_DEFAULTS, EMPTY_JOB_IDS, EMPTY_TAGS } from './constants';
import { copyGroupFifoOrder } from './groupFifoOrder';

export { EMPTY_JOB_IDS, EMPTY_TAGS };

const RAW_DATA_UNSET = Symbol('compactJobRawDataUnset');

const TIMELINE_STATES = ['', 'waiting', 'prioritized', 'delayed', 'waiting-children'] as const;
const TIMELINE_CODE: Record<string, number> = {
  waiting: 1,
  prioritized: 2,
  delayed: 3,
  'waiting-children': 4,
};

const writeScratchEntry = { state: '', timestamp: 0 };
const writeScratchTimeline: JobTimelineEntry[] = [writeScratchEntry];

/** Compact Job record with inline JSC slots and prototype defaults (`toJSON` materializes plain Job). */
export class CompactJob {
  readonly id: JobId;
  readonly queue: string;
  readonly name: string;
  _data: unknown;
  _rawData: Uint8Array | undefined;
  readonly createdAt: number;
  runAt: number;
  startedAt: number | null = null;
  completedAt: number | null = null;
  attempts = 0;
  lastHeartbeat: number;
  readonly priority: number;
  _tlState = 0;
  _tlTs = 0;
  _tl: JobTimelineEntry[] | undefined = undefined;

  declare attemptsStarted?: number;
  declare readonly maxAttempts: number;
  declare readonly backoff: number;
  declare readonly backoffConfig: BackoffConfig | null;
  declare readonly ttl: number | null;
  declare readonly timeout: number | null;
  declare readonly uniqueKey: string | null;
  declare readonly cronName?: string;
  declare readonly customId: string | null;
  declare readonly dependsOn: JobId[];
  declare readonly parentId: JobId | null;
  declare childrenIds: JobId[];
  declare childrenCompleted: number;
  declare readonly tags: string[];
  declare readonly groupId: string | null;
  declare readonly lifo: boolean;
  declare progress: number;
  declare progressMessage: string | null;
  declare stacktrace: string[] | null;
  declare readonly removeOnComplete: KeepJobsPolicy;
  declare readonly removeOnFail: KeepJobsPolicy;
  declare readonly repeat: RepeatConfig | null;
  declare readonly stallTimeout: number | null;
  declare stallCount: number;
  declare readonly stackTraceLimit: number;
  declare readonly keepLogs: number | null;
  declare readonly sizeLimit: number | null;
  declare readonly failParentOnFailure: boolean;
  declare readonly removeDependencyOnFailure: boolean;
  declare readonly continueParentOnFailure: boolean;
  declare readonly ignoreDependencyOnFailure: boolean;
  declare readonly deduplicationTtl: number | null;
  declare readonly deduplicationExtend: boolean;
  declare readonly deduplicationReplace: boolean;
  declare readonly deduplicationKeepLastIfActive?: boolean;
  declare deduplicationNextJob?: JobInput;
  declare readonly deduplicationReschedule?: boolean;
  declare readonly debounceId: string | null;
  declare readonly debounceTtl: number | null;
  declare readonly weight?: number;
  declare readonly durable?: boolean;
  declare manuallyParked?: boolean;
  declare dynamicChildStartedAt?: number;
  declare processedBy?: string;
  declare checkpointResult?: unknown;
  declare deferredFailure?: string;
  declare readonly telemetry?: JobTelemetryOptions;

  constructor(
    id: JobId,
    queue: string,
    name: string,
    data: unknown,
    createdAt: number,
    runAt: number,
    priority: number
  ) {
    this.id = id;
    this.queue = queue;
    this.name = name;
    const isRaw = data instanceof RawMsgpackData;
    this._data = isRaw ? RAW_DATA_UNSET : data;
    this._rawData = isRaw ? data.bytes : undefined;
    this.createdAt = createdAt;
    this.runAt = runAt;
    this.lastHeartbeat = createdAt;
    this.priority = priority;
  }

  get data(): unknown {
    if (this._data === RAW_DATA_UNSET && this._rawData !== undefined) {
      this._data = decodeNativeMessagePack(this._rawData, false);
      this._rawData = undefined;
    }
    return this._data;
  }

  set data(value: unknown) {
    const isRaw = value instanceof RawMsgpackData;
    this._data = isRaw ? RAW_DATA_UNSET : value;
    this._rawData = isRaw ? value.bytes : undefined;
  }

  get timeline(): JobTimelineEntry[] {
    if (this._tl === undefined) {
      this._tl =
        this._tlState !== 0
          ? [{ state: TIMELINE_STATES[this._tlState], timestamp: this._tlTs }]
          : [];
    }
    return this._tl;
  }

  set timeline(value: JobTimelineEntry[]) {
    this._tl = value;
    this._tlState = 0;
  }

  toJSON(): Job {
    return materializeJobInternal(this as unknown as Job, false);
  }

  [MSGPACK_ENCODE](s: EncoderState, writeValue: MsgpackValueWriter, depth: number): void {
    encodeCompactJob(this, s, writeValue, depth);
  }
}

Object.assign(CompactJob.prototype, COMPACT_JOB_PROTOTYPE_DEFAULTS);

/** Return untouched owned MessagePack bytes for a CompactJob's `data` if still undecoded. */
export function rawJobDataBytes(job: Job): Uint8Array | undefined {
  return job instanceof CompactJob ? job._rawData : undefined;
}

/** Record the first timeline state without allocating an array or entry object on CompactJob. */
export function recordInitialTimeline(
  job: Job,
  state: 'waiting' | 'prioritized' | 'delayed' | 'waiting-children',
  timestamp: number
): void {
  if (job instanceof CompactJob && job._tl === undefined && job._tlState === 0) {
    const code = TIMELINE_CODE[state];
    if (code !== undefined) {
      job._tlState = code;
      job._tlTs = timestamp;
      return;
    }
  }
  job.timeline.push({ state, timestamp });
}

/** Read the latest timeline state without materializing the lazy timeline array. */
export function latestTimelineState(job: Job): string | undefined {
  if (job instanceof CompactJob && job._tl === undefined) {
    return job._tlState !== 0 ? TIMELINE_STATES[job._tlState] : undefined;
  }
  const tl = job.timeline;
  return tl.length > 0 ? tl[tl.length - 1].state : undefined;
}

/** Read-only view of timeline entries for immediate serialization without materializing `_tl`. */
export function timelineForImmediatePack(job: Job): JobTimelineEntry[] | null {
  if (job instanceof CompactJob && job._tl === undefined) {
    if (job._tlState === 0) return null;
    writeScratchEntry.state = TIMELINE_STATES[job._tlState];
    writeScratchEntry.timestamp = job._tlTs;
    return writeScratchTimeline;
  }
  return job.timeline.length > 0 ? job.timeline : null;
}

function materializeJobInternal(job: Job, mutableEmptyArrays: boolean): Job {
  const plain: Job = {
    id: job.id,
    queue: job.queue,
    name: job.name,
    data: job.data,
    priority: job.priority,
    createdAt: job.createdAt,
    lifo: job.lifo,
    runAt: job.runAt,
    startedAt: job.startedAt,
    completedAt: job.completedAt,
    attempts: job.attempts,
    ...(job.attemptsStarted !== undefined && { attemptsStarted: job.attemptsStarted }),
    maxAttempts: job.maxAttempts,
    backoff: job.backoff,
    backoffConfig: job.backoffConfig,
    ttl: job.ttl,
    timeout: job.timeout,
    uniqueKey: job.uniqueKey,
    ...(job.cronName !== undefined && { cronName: job.cronName }),
    customId: job.customId,
    dependsOn: mutableEmptyArrays && job.dependsOn === EMPTY_JOB_IDS ? [] : job.dependsOn,
    parentId: job.parentId,
    childrenIds: mutableEmptyArrays && job.childrenIds === EMPTY_JOB_IDS ? [] : job.childrenIds,
    childrenCompleted: job.childrenCompleted,
    tags: mutableEmptyArrays && job.tags === EMPTY_TAGS ? [] : job.tags,
    groupId: job.groupId,
    progress: job.progress,
    progressMessage: job.progressMessage,
    stacktrace: job.stacktrace,
    removeOnComplete: job.removeOnComplete,
    removeOnFail: job.removeOnFail,
    repeat: job.repeat,
    lastHeartbeat: job.lastHeartbeat,
    stallTimeout: job.stallTimeout,
    stallCount: job.stallCount,
    stackTraceLimit: job.stackTraceLimit,
    keepLogs: job.keepLogs,
    sizeLimit: job.sizeLimit,
    failParentOnFailure: job.failParentOnFailure,
    removeDependencyOnFailure: job.removeDependencyOnFailure,
    continueParentOnFailure: job.continueParentOnFailure,
    ignoreDependencyOnFailure: job.ignoreDependencyOnFailure,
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
    ...(job.weight !== undefined && job.weight > 1 && { weight: job.weight }),
    durable: job.durable,
    ...(job.manuallyParked !== undefined && { manuallyParked: job.manuallyParked }),
    ...(job.processedBy !== undefined && { processedBy: job.processedBy }),
    ...(job.checkpointResult !== undefined && { checkpointResult: job.checkpointResult }),
    ...(job.deferredFailure !== undefined && { deferredFailure: job.deferredFailure }),
    ...(job.telemetry !== undefined && { telemetry: job.telemetry }),
    timeline: job.timeline,
  };
  return plain;
}

/** Materialize all standard Job fields onto a plain mutable object. */
export function materializeJob(job: Job): Job {
  return materializeJobInternal(job, true);
}

/** Shallow-clone a Job (preserving CompactJob prototype defaults) with optional overrides. */
export function cloneJob(job: Job, overrides?: Partial<Job>): Job {
  const out =
    job instanceof CompactJob
      ? (Object.assign(
          new CompactJob(
            job.id,
            job.queue,
            job.name,
            undefined,
            job.createdAt,
            job.runAt,
            job.priority
          ),
          job
        ) as unknown as Job)
      : ({ ...job } as Job);
  if (overrides) Object.assign(out, overrides);
  copyGroupFifoOrder(job, out);
  return out;
}
