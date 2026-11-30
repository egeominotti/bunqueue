/**
 * SQLite Serialization Utilities
 * MessagePack encoding/decoding and row conversion
 * Uses msgpackr for 2-3x faster serialization
 */

import { type Job, type JobId, type JobTimelineEntry, jobId } from '../../domain/types/job';
import { type DlqEntry, type DlqRetryState, setDlqRetryState } from '../../domain/types/dlq';
import { normalizeLegacyJobPayload } from '../../domain/job/payload';
import { restoreGroupFifoOrder } from '../../domain/job/groupFifoOrder';
import type { DbJob } from './statements';
import { decodeJobOptions } from './jobOptionsBlob';
import { storageLog } from '../../shared/logger';
import {
  decodeMessagePack as msgpackDecode,
  encodeMessagePack as msgpackEncode,
} from '../../shared/msgpack';

/** Encode data to MessagePack buffer */
export function pack(data: unknown): Uint8Array {
  return msgpackEncode(data);
}

/** Decode MessagePack buffer to data */
export function unpack<T>(buffer: Uint8Array | null, fallback: T, context: string): T {
  if (!buffer) return fallback;
  try {
    return msgpackDecode(buffer) as T;
  } catch (err) {
    storageLog.error('MessagePack decode error', { context, error: String(err) });
    return fallback;
  }
}

/** Decode a modern named payload or a pre-v31 name-in-data envelope. */
export function decodeStoredNamedPayload(
  name: string | null | undefined,
  buffer: Uint8Array,
  context: string
): { name: string; data: unknown } {
  const data = unpack(buffer, {}, context);
  if (name !== null && name !== undefined) return { name, data };
  const legacy = normalizeLegacyJobPayload({ data });
  return { name: legacy.name, data: legacy.data };
}

/**
 * Normalize jobs constructed by pre-stallCount integrations at the persistence
 * boundary. The database keeps its NOT NULL invariant while an omitted legacy
 * field receives the same zero default as a freshly created Job.
 */
export function persistedStallCount(job: Pick<Job, 'stallCount'>): number {
  return job.stallCount ?? 0;
}

export type PersistedJobState =
  'active' | 'completed' | 'delayed' | 'prioritized' | 'waiting' | 'waiting-children';

const bufferedJobStates = new WeakMap<Job, PersistedJobState>();

/** Override inference after a buffered job changes lifecycle before its insert succeeds. */
export function setBufferedJobState(job: Job, state: PersistedJobState): void {
  bufferedJobStates.set(job, state);
}

/** Clear buffered-state override once a job leaves the WriteBuffer. */
export function clearBufferedJobState(job: Job): void {
  bufferedJobStates.delete(job);
}

/** The durable state of a job held in its queue: by run time, then by priority. */
export function queuedJobState(
  job: Pick<Job, 'runAt' | 'priority'>,
  now: number = Date.now()
): 'delayed' | 'prioritized' | 'waiting' {
  if (job.runAt > now) return 'delayed';
  return job.priority > 0 ? 'prioritized' : 'waiting';
}

/** Derive the current durable state when a buffered job is eventually inserted. */
export function persistedJobStateForWrite(job: Job, now: number = Date.now()): PersistedJobState {
  const bufferedState = bufferedJobStates.get(job);
  if (bufferedState) return bufferedState;
  if (job.completedAt !== null) return 'completed';
  if (job.startedAt !== null) return 'active';
  const latest = job.timeline[job.timeline.length - 1]?.state;
  if (
    latest === 'waiting-children' ||
    latest === 'waiting' ||
    latest === 'prioritized' ||
    latest === 'delayed'
  ) {
    return latest;
  }
  return queuedJobState(job, now);
}

/**
 * Symbol marker stamped on a Job whose `depends_on` blob failed to decode.
 *
 * A corrupt dependency list must NOT collapse into `dependsOn: []` (which the
 * recovery path treats as "ready, no deps" -> out-of-order execution). Rather
 * than parking the job behind a magic-string dependency (which could collide
 * with a real user-supplied jobId, and which leaks into waitingDeps forever),
 * we signal corruption with a Symbol-keyed flag that cannot collide with any
 * user data. The recovery path detects this flag and routes the job to the DLQ.
 *
 * A Symbol property is non-enumerable to JSON/msgpack and is never persisted,
 * so it only exists on the in-memory Job for the duration of recovery.
 */
export const CORRUPT_DEPENDS_ON = Symbol('bunqueue.corruptDependsOn');
const PERSISTED_JOB_STATE = Symbol('bunqueue.persistedJobState');

/** Read the authoritative SQLite state carried by a recovered job. */
export function persistedJobState(job: Job): PersistedJobState | undefined {
  return (job as { [PERSISTED_JOB_STATE]?: PersistedJobState })[PERSISTED_JOB_STATE];
}

/** True if a Job was recovered with a corrupt `depends_on` blob. */
export function isCorruptDependsOn(job: Job): boolean {
  return (job as { [CORRUPT_DEPENDS_ON]?: boolean })[CORRUPT_DEPENDS_ON] === true;
}

/**
 * Decode a job's `depends_on` blob, distinguishing a genuine decode FAILURE
 * from a legitimately empty list. On decode failure, returns `corrupt: true`
 * (with empty ids) instead of silently swallowing it into a healthy empty array.
 */
function decodeDependsOn(
  buffer: Uint8Array | null,
  context: string
): { ids: string[]; corrupt: boolean } {
  if (!buffer) return { ids: [], corrupt: false };
  try {
    const decoded = msgpackDecode(buffer);
    if (!Array.isArray(decoded)) {
      storageLog.error('Corrupt non-array depends_on blob (routing job to DLQ)', { context });
      return { ids: [], corrupt: true };
    }
    return { ids: decoded as string[], corrupt: false };
  } catch (err) {
    storageLog.error('Corrupt depends_on blob (routing job to DLQ)', {
      context,
      error: String(err),
    });
    return { ids: [], corrupt: true };
  }
}

function decodeOptionalArray<T>(buffer: Uint8Array | null, context: string): T[] | null {
  if (!buffer) return null;
  try {
    const decoded = msgpackDecode(buffer);
    if (Array.isArray(decoded)) return decoded as T[];
    storageLog.error('Corrupt non-array blob', { context });
  } catch (err) {
    storageLog.error('MessagePack decode error', { context, error: String(err) });
  }
  return null;
}

function unpackArray<T>(buffer: Uint8Array | null, context: string): T[] {
  return decodeOptionalArray<T>(buffer, context) ?? [];
}

function unpackNullableArray<T>(buffer: Uint8Array | null, context: string): T[] | null {
  return decodeOptionalArray<T>(buffer, context);
}

/** Convert database row to Job object */
export function rowToJob(row: DbJob): Job {
  const jobContext = `rowToJob:${row.id}`;
  const payload = decodeStoredNamedPayload(row.name, row.data, `${jobContext}:data`);
  // A corrupt depends_on blob must NOT be silently swallowed into [] (which the
  // recovery path treats as "ready, no deps" -> out-of-order execution).
  // decodeDependsOn() surfaces the corruption via a `corrupt` flag; we then
  // stamp the returned Job with the CORRUPT_DEPENDS_ON symbol so the recovery
  // path can route it to the DLQ instead of enqueuing it as ready.
  const decoded = decodeDependsOn(row.depends_on, `${jobContext}:dependsOn`);
  const dependsOn: string[] = decoded.ids;
  const childrenIds = unpackArray<string>(row.children_ids, `${jobContext}:childrenIds`);
  const tags = unpackArray<string>(row.tags, `${jobContext}:tags`);
  const extended = decodeJobOptions(row.extended_options, `${jobContext}:extendedOptions`);

  const job: Job = {
    id: jobId(row.id),
    queue: row.queue,
    name: payload.name,
    data: payload.data,
    priority: row.priority,
    createdAt: row.created_at,
    runAt: row.run_at,
    startedAt: row.started_at,
    completedAt: row.completed_at,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    backoff: row.backoff,
    backoffConfig: extended.backoffConfig,
    ttl: row.ttl,
    timeout: row.timeout,
    uniqueKey: row.unique_key,
    ...(extended.cronName !== undefined && { cronName: extended.cronName }),
    ...(extended.manuallyParked && { manuallyParked: true }),
    customId: row.custom_id,
    dependsOn: dependsOn.map((s) => jobId(s)),
    parentId: row.parent_id ? jobId(row.parent_id) : null,
    childrenIds: childrenIds.map((s) => jobId(s)),
    childrenCompleted: 0,
    tags,
    lifo: row.lifo === 1,
    groupId: row.group_id,
    progress: row.progress ?? 0,
    progressMessage: row.progress_msg,
    removeOnComplete: row.remove_on_complete === 1,
    removeOnFail: row.remove_on_fail === 1,
    repeat: extended.repeat,
    lastHeartbeat: row.last_heartbeat ?? row.created_at,
    stallTimeout: row.stall_timeout,
    stallCount: row.stall_count ?? 0,
    // BullMQ v5 additional fields
    stackTraceLimit: extended.stackTraceLimit,
    keepLogs: extended.keepLogs,
    sizeLimit: extended.sizeLimit,
    failParentOnFailure: row.fail_parent_on_failure === 1,
    removeDependencyOnFailure: row.remove_dependency_on_failure === 1,
    continueParentOnFailure: row.continue_parent_on_failure === 1,
    ignoreDependencyOnFailure: row.ignore_dependency_on_failure === 1,
    deduplicationTtl: extended.deduplicationTtl,
    deduplicationExtend: extended.deduplicationExtend,
    deduplicationReplace: extended.deduplicationReplace,
    debounceId: extended.debounceId,
    debounceTtl: extended.debounceTtl,
    durable: extended.durable,
    timeline: unpackArray<JobTimelineEntry>(row.timeline, `${jobContext}:timeline`),
    stacktrace: unpackNullableArray<string>(row.stacktrace, `${jobContext}:stacktrace`),
  };
  restoreGroupFifoOrder(job, extended.groupFifoOrder);
  const dlqRetryState = row.dlq_retry_state
    ? unpack<DlqRetryState | null>(row.dlq_retry_state, null, `${jobContext}:dlqRetryState`)
    : null;
  setDlqRetryState(job, dlqRetryState);
  Object.defineProperty(job, PERSISTED_JOB_STATE, {
    value: row.state as PersistedJobState,
    enumerable: false,
    configurable: false,
  });

  // Stamp a collision-proof corruption marker (non-enumerable Symbol, never
  // persisted) so the recovery path routes this job to the DLQ rather than
  // enqueuing it as ready. We keep dependsOn: [] here — the real deps are
  // unrecoverable — but the marker prevents out-of-order execution.
  if (decoded.corrupt) {
    Object.defineProperty(job, CORRUPT_DEPENDS_ON, {
      value: true,
      enumerable: false,
      configurable: true,
    });
  }

  return job;
}

/**
 * Brand a decoded id as a JobId, preserving its runtime type.
 *
 * Production ids are UUIDv7 strings (identity). msgpackr faithfully round-trips
 * the original runtime type (including bigint), so we only stringify when the
 * decoded value is genuinely non-string rather than unconditionally coercing —
 * which would otherwise rewrite a recovered job's id and break id equality on
 * the critical-loss -> DLQ -> restart recovery path.
 */
function brandId(id: unknown): JobId {
  return typeof id === 'string' ? jobId(id) : (id as JobId);
}

/** Reconstruct DlqEntry from MessagePack-decoded data */
export function reconstructDlqEntry(entry: DlqEntry): DlqEntry {
  const payload = normalizeLegacyJobPayload(entry.job);
  return {
    ...entry,
    job: {
      ...entry.job,
      name: payload.name,
      data: payload.data,
      id: brandId(entry.job.id),
      dependsOn: Array.isArray(entry.job.dependsOn)
        ? entry.job.dependsOn.map((id) => brandId(id))
        : [],
      parentId: entry.job.parentId != null ? brandId(entry.job.parentId) : null,
      childrenIds: Array.isArray(entry.job.childrenIds)
        ? entry.job.childrenIds.map((id) => brandId(id))
        : [],
      tags: Array.isArray(entry.job.tags) ? entry.job.tags : [],
      timeline: Array.isArray(entry.job.timeline) ? entry.job.timeline : [],
      // Pre-#74 blobs have no stacktrace field — restore the domain invariant
      stacktrace: Array.isArray(entry.job.stacktrace) ? entry.job.stacktrace : null,
    },
  };
}
