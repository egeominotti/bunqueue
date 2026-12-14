/**
 * Zero-allocation direct MessagePack writer for CompactJob.
 *
 * Emits byte-for-byte identical standard MessagePack to `encodeMessagePack(job.toJSON())`
 * without allocating a 47-field plain object or materializing lazy `_tl`.
 */

import {
  type EncoderState,
  ensureRoom,
  type MsgpackValueWriter,
  writeNumber,
  writeRaw,
  writeString,
} from '../../shared/msgpack/slab';
import type { JobTimelineEntry, KeepJobsPolicy } from '../types/job';
import {
  BLOCK_A_DEFAULT,
  BLOCK_B_DEFAULT,
  BLOCK_C_DEFAULT,
  JOB_KEYS as K,
  TIMELINE_EMPTY,
  TIMELINE_SINGLE_PREFIX,
} from './compactJobMsgpackTables';
import { JOB_DEFAULTS } from './constants';

export interface CompactJobLike {
  readonly id: unknown;
  readonly queue: string;
  readonly name: string;
  readonly data: unknown;
  readonly priority: number;
  readonly createdAt: number;
  readonly lifo: boolean;
  readonly runAt: number;
  readonly startedAt: number | null;
  readonly completedAt: number | null;
  readonly attempts: number;
  readonly maxAttempts: number;
  readonly backoff: number;
  readonly backoffConfig: unknown;
  readonly ttl: number | null;
  readonly timeout: number | null;
  readonly uniqueKey: string | null;
  readonly cronName?: string;
  readonly customId: string | null;
  readonly dependsOn: readonly unknown[];
  readonly parentId: unknown;
  readonly childrenIds: readonly unknown[];
  readonly childrenCompleted: number;
  readonly tags: readonly string[];
  readonly groupId: string | null;
  readonly progress: number;
  readonly progressMessage: string | null;
  readonly stacktrace: readonly string[] | null;
  readonly removeOnComplete: KeepJobsPolicy;
  readonly removeOnFail: KeepJobsPolicy;
  readonly repeat: unknown;
  readonly lastHeartbeat: number;
  readonly stallTimeout: number | null;
  readonly stallCount: number;
  readonly stackTraceLimit: number;
  readonly keepLogs: number | null;
  readonly sizeLimit: number | null;
  readonly failParentOnFailure: boolean;
  readonly removeDependencyOnFailure: boolean;
  readonly continueParentOnFailure: boolean;
  readonly ignoreDependencyOnFailure: boolean;
  readonly deduplicationTtl: number | null;
  readonly deduplicationExtend: boolean;
  readonly deduplicationReplace: boolean;
  readonly deduplicationKeepLastIfActive?: boolean;
  readonly deduplicationNextJob?: unknown;
  readonly debounceId: string | null;
  readonly debounceTtl: number | null;
  readonly weight?: number;
  readonly durable?: boolean;
  readonly manuallyParked?: boolean;
  readonly processedBy?: string;
  readonly checkpointResult?: unknown;
  readonly telemetry?: unknown;
  readonly _tlState: number;
  readonly _tlTs: number;
  readonly _tl: JobTimelineEntry[] | undefined;
  readonly _rawData?: Uint8Array;
}

const wBool = (s: EncoderState, key: Uint8Array, val: boolean): void => {
  writeRaw(s, key);
  ensureRoom(s, 1);
  s.buf[s.pos++] = val ? 0xc3 : 0xc2;
};

const wNumOrNull = (s: EncoderState, key: Uint8Array, val: number | null): void => {
  writeRaw(s, key);
  if (val === null) {
    ensureRoom(s, 1);
    s.buf[s.pos++] = 0xc0;
  } else {
    writeNumber(s, val);
  }
};

const wField = (
  s: EncoderState,
  w: MsgpackValueWriter,
  key: Uint8Array,
  val: unknown,
  d: number
): void => {
  writeRaw(s, key);
  w(s, val, d);
};

export function encodeCompactJob(
  j: CompactJobLike,
  s: EncoderState,
  w: MsgpackValueWriter,
  depth: number
): void {
  const hasCron = j.cronName !== undefined;
  const hasKeepLast = j.deduplicationKeepLastIfActive === true;
  const hasNextJob = j.deduplicationNextJob !== undefined;
  const hasWeight = j.weight !== undefined && j.weight > 1;
  const hasParked = j.manuallyParked !== undefined;
  const hasProc = j.processedBy !== undefined;
  const hasCheckpoint = j.checkpointResult !== undefined;
  const hasTelemetry = j.telemetry !== undefined;
  const count =
    47 +
    (hasCron ? 1 : 0) +
    (hasKeepLast ? 1 : 0) +
    (hasNextJob ? 1 : 0) +
    (hasWeight ? 1 : 0) +
    (hasParked ? 1 : 0) +
    (hasProc ? 1 : 0) +
    (hasCheckpoint ? 1 : 0) +
    (hasTelemetry ? 1 : 0);
  const d = depth + 1;

  ensureRoom(s, 3);
  s.buf[s.pos++] = 0xde;
  s.buf[s.pos++] = 0;
  s.buf[s.pos++] = count;

  if (typeof j.id === 'string') {
    writeRaw(s, K.id);
    writeString(s, j.id);
  } else wField(s, w, K.id, j.id, d);
  writeRaw(s, K.queue);
  writeString(s, j.queue);
  writeRaw(s, K.name);
  writeString(s, j.name);
  if (j._rawData !== undefined) {
    writeRaw(s, K.data);
    writeRaw(s, j._rawData);
  } else {
    wField(s, w, K.data, j.data, d);
  }
  writeRaw(s, K.priority);
  writeNumber(s, j.priority);
  writeRaw(s, K.createdAt);
  writeNumber(s, j.createdAt);
  wBool(s, K.lifo, j.lifo);
  writeRaw(s, K.runAt);
  writeNumber(s, j.runAt);
  wNumOrNull(s, K.startedAt, j.startedAt);
  wNumOrNull(s, K.completedAt, j.completedAt);
  writeRaw(s, K.attempts);
  writeNumber(s, j.attempts);

  if (
    j.maxAttempts === JOB_DEFAULTS.maxAttempts &&
    j.backoff === JOB_DEFAULTS.backoff &&
    j.backoffConfig === null &&
    j.ttl === null &&
    j.timeout === null &&
    j.uniqueKey === null
  ) {
    writeRaw(s, BLOCK_A_DEFAULT);
  } else {
    writeRaw(s, K.maxAttempts);
    writeNumber(s, j.maxAttempts);
    writeRaw(s, K.backoff);
    writeNumber(s, j.backoff);
    wField(s, w, K.backoffConfig, j.backoffConfig, d);
    wNumOrNull(s, K.ttl, j.ttl);
    wNumOrNull(s, K.timeout, j.timeout);
    wField(s, w, K.uniqueKey, j.uniqueKey, d);
  }

  if (hasCron) {
    writeRaw(s, K.cronName);
    writeString(s, j.cronName!);
  }

  if (
    j.customId === null &&
    j.dependsOn.length === 0 &&
    j.parentId === null &&
    j.childrenIds.length === 0 &&
    j.childrenCompleted === 0 &&
    j.tags.length === 0 &&
    j.groupId === null &&
    j.progress === 0 &&
    j.progressMessage === null &&
    j.stacktrace === null &&
    j.removeOnComplete === JOB_DEFAULTS.removeOnComplete &&
    j.removeOnFail === JOB_DEFAULTS.removeOnFail &&
    j.repeat === null
  ) {
    writeRaw(s, BLOCK_B_DEFAULT);
  } else {
    wField(s, w, K.customId, j.customId, d);
    wField(s, w, K.dependsOn, j.dependsOn, d);
    wField(s, w, K.parentId, j.parentId, d);
    wField(s, w, K.childrenIds, j.childrenIds, d);
    writeRaw(s, K.childrenCompleted);
    writeNumber(s, j.childrenCompleted);
    wField(s, w, K.tags, j.tags, d);
    wField(s, w, K.groupId, j.groupId, d);
    writeRaw(s, K.progress);
    writeNumber(s, j.progress);
    wField(s, w, K.progressMessage, j.progressMessage, d);
    wField(s, w, K.stacktrace, j.stacktrace, d);
    if (typeof j.removeOnComplete === 'boolean') wBool(s, K.removeOnComplete, j.removeOnComplete);
    else wField(s, w, K.removeOnComplete, j.removeOnComplete, d);
    if (typeof j.removeOnFail === 'boolean') wBool(s, K.removeOnFail, j.removeOnFail);
    else wField(s, w, K.removeOnFail, j.removeOnFail, d);
    wField(s, w, K.repeat, j.repeat, d);
  }

  writeRaw(s, K.lastHeartbeat);
  writeNumber(s, j.lastHeartbeat);

  if (
    j.stallTimeout === null &&
    j.stallCount === 0 &&
    j.stackTraceLimit === JOB_DEFAULTS.stackTraceLimit &&
    j.keepLogs === null &&
    j.sizeLimit === null &&
    !j.failParentOnFailure &&
    !j.removeDependencyOnFailure &&
    !j.continueParentOnFailure &&
    !j.ignoreDependencyOnFailure &&
    j.deduplicationTtl === null &&
    !j.deduplicationExtend &&
    !j.deduplicationReplace &&
    !hasKeepLast &&
    !hasNextJob &&
    j.debounceId === null &&
    j.debounceTtl === null
  ) {
    writeRaw(s, BLOCK_C_DEFAULT);
  } else {
    wNumOrNull(s, K.stallTimeout, j.stallTimeout);
    writeRaw(s, K.stallCount);
    writeNumber(s, j.stallCount);
    writeRaw(s, K.stackTraceLimit);
    writeNumber(s, j.stackTraceLimit);
    wNumOrNull(s, K.keepLogs, j.keepLogs);
    wNumOrNull(s, K.sizeLimit, j.sizeLimit);
    wBool(s, K.failParentOnFailure, j.failParentOnFailure);
    wBool(s, K.removeDependencyOnFailure, j.removeDependencyOnFailure);
    wBool(s, K.continueParentOnFailure, j.continueParentOnFailure);
    wBool(s, K.ignoreDependencyOnFailure, j.ignoreDependencyOnFailure);
    wNumOrNull(s, K.deduplicationTtl, j.deduplicationTtl);
    wBool(s, K.deduplicationExtend, j.deduplicationExtend);
    wBool(s, K.deduplicationReplace, j.deduplicationReplace);
    if (hasKeepLast) wBool(s, K.deduplicationKeepLastIfActive, true);
    if (hasNextJob) wField(s, w, K.deduplicationNextJob, j.deduplicationNextJob, d);
    wField(s, w, K.debounceId, j.debounceId, d);
    wNumOrNull(s, K.debounceTtl, j.debounceTtl);
  }

  if (hasWeight) {
    writeRaw(s, K.weight);
    writeNumber(s, j.weight!);
  }
  wField(s, w, K.durable, j.durable, d);
  if (hasParked) wBool(s, K.manuallyParked, j.manuallyParked!);
  if (hasProc) {
    writeRaw(s, K.processedBy);
    writeString(s, j.processedBy!);
  }
  if (hasCheckpoint) wField(s, w, K.checkpointResult, j.checkpointResult, d);
  if (hasTelemetry) wField(s, w, K.telemetry, j.telemetry, d);

  if (j._tl === undefined) {
    if (j._tlState === 0) writeRaw(s, TIMELINE_EMPTY);
    else {
      writeRaw(s, TIMELINE_SINGLE_PREFIX[j._tlState]);
      writeNumber(s, j._tlTs);
    }
  } else wField(s, w, K.timeline, j._tl, d);
}
