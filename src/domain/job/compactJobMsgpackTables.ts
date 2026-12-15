/**
 * Pre-encoded static MessagePack key headers and default field-group blocks for CompactJob.
 * Computed once at module load from `JOB_DEFAULTS` so zero UTF-8 key encoding runs per job.
 */

import {
  ensureRoom,
  makeEncoderState,
  writeArrayHeader,
  writeNumber,
  writeString,
} from '../../shared/msgpack/slab';
import { JOB_DEFAULTS } from './constants';

const TL_STATES = ['', 'waiting', 'prioritized', 'delayed', 'waiting-children'] as const;

const encKey = (key: string): Uint8Array => {
  const s = makeEncoderState(64);
  writeString(s, key);
  return Uint8Array.prototype.slice.call(s.buf, 0, s.pos);
};

const encEntries = (entries: ReadonlyArray<readonly [string, unknown]>): Uint8Array => {
  const s = makeEncoderState(512);
  for (const [k, v] of entries) {
    writeString(s, k);
    if (v === null) {
      ensureRoom(s, 1);
      s.buf[s.pos++] = 0xc0;
    } else if (typeof v === 'boolean') {
      ensureRoom(s, 1);
      s.buf[s.pos++] = v ? 0xc3 : 0xc2;
    } else if (typeof v === 'number') {
      writeNumber(s, v);
    } else if (Array.isArray(v) && v.length === 0) {
      writeArrayHeader(s, 0);
    }
  }
  return Uint8Array.prototype.slice.call(s.buf, 0, s.pos);
};

export const JOB_KEYS = {
  id: encKey('id'),
  queue: encKey('queue'),
  name: encKey('name'),
  data: encKey('data'),
  priority: encKey('priority'),
  createdAt: encKey('createdAt'),
  lifo: encKey('lifo'),
  runAt: encKey('runAt'),
  startedAt: encKey('startedAt'),
  completedAt: encKey('completedAt'),
  attempts: encKey('attempts'),
  attemptsStarted: encKey('attemptsStarted'),
  maxAttempts: encKey('maxAttempts'),
  backoff: encKey('backoff'),
  backoffConfig: encKey('backoffConfig'),
  ttl: encKey('ttl'),
  timeout: encKey('timeout'),
  uniqueKey: encKey('uniqueKey'),
  cronName: encKey('cronName'),
  customId: encKey('customId'),
  dependsOn: encKey('dependsOn'),
  parentId: encKey('parentId'),
  childrenIds: encKey('childrenIds'),
  childrenCompleted: encKey('childrenCompleted'),
  tags: encKey('tags'),
  groupId: encKey('groupId'),
  progress: encKey('progress'),
  progressMessage: encKey('progressMessage'),
  stacktrace: encKey('stacktrace'),
  removeOnComplete: encKey('removeOnComplete'),
  removeOnFail: encKey('removeOnFail'),
  repeat: encKey('repeat'),
  lastHeartbeat: encKey('lastHeartbeat'),
  stallTimeout: encKey('stallTimeout'),
  stallCount: encKey('stallCount'),
  stackTraceLimit: encKey('stackTraceLimit'),
  keepLogs: encKey('keepLogs'),
  sizeLimit: encKey('sizeLimit'),
  failParentOnFailure: encKey('failParentOnFailure'),
  removeDependencyOnFailure: encKey('removeDependencyOnFailure'),
  continueParentOnFailure: encKey('continueParentOnFailure'),
  ignoreDependencyOnFailure: encKey('ignoreDependencyOnFailure'),
  deduplicationTtl: encKey('deduplicationTtl'),
  deduplicationExtend: encKey('deduplicationExtend'),
  deduplicationReplace: encKey('deduplicationReplace'),
  deduplicationKeepLastIfActive: encKey('deduplicationKeepLastIfActive'),
  deduplicationNextJob: encKey('deduplicationNextJob'),
  deduplicationReschedule: encKey('deduplicationReschedule'),
  debounceId: encKey('debounceId'),
  debounceTtl: encKey('debounceTtl'),
  weight: encKey('weight'),
  durable: encKey('durable'),
  manuallyParked: encKey('manuallyParked'),
  processedBy: encKey('processedBy'),
  checkpointResult: encKey('checkpointResult'),
  deferredFailure: encKey('deferredFailure'),
  telemetry: encKey('telemetry'),
  timeline: encKey('timeline'),
};

export const BLOCK_A_DEFAULT = encEntries([
  ['maxAttempts', JOB_DEFAULTS.maxAttempts],
  ['backoff', JOB_DEFAULTS.backoff],
  ['backoffConfig', null],
  ['ttl', null],
  ['timeout', null],
  ['uniqueKey', null],
]);

export const BLOCK_B_DEFAULT = encEntries([
  ['customId', null],
  ['dependsOn', []],
  ['parentId', null],
  ['childrenIds', []],
  ['childrenCompleted', 0],
  ['tags', []],
  ['groupId', null],
  ['progress', 0],
  ['progressMessage', null],
  ['stacktrace', null],
  ['removeOnComplete', JOB_DEFAULTS.removeOnComplete],
  ['removeOnFail', JOB_DEFAULTS.removeOnFail],
  ['repeat', null],
]);

export const BLOCK_C_DEFAULT = encEntries([
  ['stallTimeout', null],
  ['stallCount', 0],
  ['stackTraceLimit', JOB_DEFAULTS.stackTraceLimit],
  ['keepLogs', null],
  ['sizeLimit', null],
  ['failParentOnFailure', false],
  ['removeDependencyOnFailure', false],
  ['continueParentOnFailure', false],
  ['ignoreDependencyOnFailure', false],
  ['deduplicationTtl', null],
  ['deduplicationExtend', false],
  ['deduplicationReplace', false],
  ['debounceId', null],
  ['debounceTtl', null],
]);

export const TIMELINE_EMPTY = encEntries([['timeline', []]]);

export const TIMELINE_SINGLE_PREFIX: ReadonlyArray<Uint8Array> = TL_STATES.map((stateName, idx) => {
  if (idx === 0) return TIMELINE_EMPTY;
  const s = makeEncoderState(64);
  writeString(s, 'timeline');
  writeArrayHeader(s, 1);
  ensureRoom(s, 1);
  s.buf[s.pos++] = 0x82; // fixmap(2): { state, timestamp }
  writeString(s, 'state');
  writeString(s, stateName);
  writeString(s, 'timestamp');
  return Uint8Array.prototype.slice.call(s.buf, 0, s.pos);
});
