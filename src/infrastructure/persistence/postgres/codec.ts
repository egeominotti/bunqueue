import { type DlqEntry, type DlqRetryState, setDlqRetryState } from '../../../domain/types/dlq';
import { Buffer } from 'node:buffer';
import type { Job } from '../../../domain/types/job';
import { jobId } from '../../../domain/types/job';
import { pack, unpack } from '../sqliteSerializer';
import type {
  PostgresJobRow,
  PostgresStoredJob,
  PostgresStoreEvent,
  PostgresJobState,
} from './types';

export function numeric(value: number | string | bigint | null): number | null {
  if (value === null) return null;
  const converted = Number(value);
  if (!Number.isSafeInteger(converted)) {
    throw new Error(`PostgreSQL integer is outside the JavaScript safe range: ${String(value)}`);
  }
  return converted;
}

export function encodePostgresValue(value: unknown): Uint8Array {
  return pack(value);
}

export function postgresByteaBase64(value: Uint8Array): string {
  return Buffer.from(value).toString('base64');
}

export function decodePostgresValue<T>(value: Uint8Array | null, fallback: T, context: string): T {
  return value ? unpack<T>(value, fallback, context) : fallback;
}

/**
 * The result of a completion tombstone. Every completion stores an encoded value, an
 * undefined result included, so SQL NULL marks only a completed job removed by Cancel:
 * its result is gone and reads as undefined (issue #155).
 */
export function decodePostgresCompletionResult(value: Uint8Array | null, context: string): unknown {
  return value === null ? undefined : unpack<unknown>(value, null, context);
}

export interface PostgresJobStateMeta {
  readonly processedBy?: string | null;
  readonly progress?: number;
  readonly progressMessage?: string | null;
  readonly timeline?: Job['timeline'];
  readonly priority?: number;
  readonly lifo?: boolean;
  readonly attemptsStarted?: number;
  readonly clearedDedupNext?: boolean;
}

export function encodePostgresJobStateMeta(
  job: Job,
  options?: { readonly clearedDedupNext?: boolean }
): Uint8Array {
  const meta: PostgresJobStateMeta = {
    processedBy: job.processedBy === undefined ? null : job.processedBy,
    progress: job.progress,
    progressMessage: job.progressMessage,
    timeline: job.timeline,
    priority: job.priority,
    lifo: job.lifo,
    ...(job.attemptsStarted !== undefined && { attemptsStarted: job.attemptsStarted }),
    ...(options?.clearedDedupNext && { clearedDedupNext: true }),
  };
  return encodePostgresValue(meta);
}

function applyStateMetaOverlay(job: Job, row: PostgresJobRow): Job {
  const meta = row.state_meta
    ? decodePostgresValue<PostgresJobStateMeta | null>(
        row.state_meta,
        null,
        `postgresStateMeta:${row.id}`
      )
    : null;
  const normalized: Job = {
    ...job,
    id: jobId(String(job.id)),
    ...(meta?.priority !== undefined && { priority: meta.priority }),
    ...(meta?.lifo !== undefined && { lifo: meta.lifo }),
  };
  if (row.started_at !== undefined) normalized.startedAt = numeric(row.started_at);
  if (row.completed_at !== undefined) normalized.completedAt = numeric(row.completed_at);
  if (row.last_heartbeat !== undefined && row.last_heartbeat !== null) {
    normalized.lastHeartbeat = numeric(row.last_heartbeat) ?? normalized.lastHeartbeat;
  }
  if (!meta) return normalized;
  if (Object.hasOwn(meta, 'processedBy')) {
    if (meta.processedBy === null || meta.processedBy === undefined) delete normalized.processedBy;
    else normalized.processedBy = meta.processedBy;
  }
  if (meta.progress !== undefined) normalized.progress = meta.progress;
  if (Object.hasOwn(meta, 'progressMessage')) {
    normalized.progressMessage = meta.progressMessage ?? null;
  }
  if (meta.timeline !== undefined) normalized.timeline = meta.timeline;
  if (meta.attemptsStarted !== undefined) normalized.attemptsStarted = meta.attemptsStarted;
  if (meta.clearedDedupNext) delete normalized.deduplicationNextJob;
  return normalized;
}

export function decodePostgresJob(row: PostgresJobRow): PostgresStoredJob {
  const job = decodePostgresValue<Job | null>(row.payload, null, `postgresJob:${row.id}`);
  if (!job) throw new Error(`Corrupt PostgreSQL payload for job ${row.id}`);
  const dlqRetryState = decodePostgresValue<DlqRetryState | null>(
    row.dlq_retry_state,
    null,
    `postgresDlqRetry:${row.id}`
  );
  const normalizedJob = applyStateMetaOverlay(job, row);
  if (row.state === 'completed') {
    delete normalizedJob.checkpointResult;
  } else if (row.result !== null) {
    normalizedJob.checkpointResult = decodePostgresValue<unknown>(
      row.result,
      null,
      `postgresCheckpoint:${row.id}`
    );
  } else {
    delete normalizedJob.checkpointResult;
  }
  setDlqRetryState(normalizedJob, dlqRetryState);
  const decodedDlqEntry = decodePostgresValue<DlqEntry | null>(
    row.dlq_entry,
    null,
    `postgresDlq:${row.id}`
  );
  const dlqEntry = decodedDlqEntry ? { ...decodedDlqEntry, job: normalizedJob } : null;
  return {
    job: normalizedJob,
    state: row.state,
    result: decodePostgresValue(row.result, null, `postgresResult:${row.id}`),
    error: row.error,
    dlqEntry,
    dlqRetryState,
    token: row.lease_token,
    leaseOwner: row.lease_owner,
    leaseBrokerId: row.lease_broker_id,
    leaseUntil: numeric(row.lease_until),
    leaseDurationMs: row.lease_duration_ms === undefined ? null : numeric(row.lease_duration_ms),
    leaseRenewals: row.lease_renewals,
    version: numeric(row.version) ?? 0,
  };
}

interface EventPayload {
  job?: Job;
  invalidationQueue?: string;
  state?: PostgresJobState;
  result?: unknown;
  error?: string;
  removed?: boolean;
  dlqEntry?: DlqEntry | null;
  dlqRetryState?: DlqRetryState | null;
  prunedJobIds?: string[];
  token?: string | null;
  leaseOwner?: string | null;
  leaseBrokerId?: string | null;
  leaseUntil?: number | null;
  leaseDurationMs?: number | null;
  groupId?: string;
}

export function decodePostgresEvent(row: {
  id: number | string | bigint;
  queue: string;
  event_type: string;
  job_id: string;
  occurred_at: number | string | bigint;
  payload: Uint8Array | null;
}): PostgresStoreEvent & { readonly eventId: string } {
  const payload = decodePostgresValue<EventPayload>(row.payload, {}, `postgresEvent:${row.id}`);
  const id = numeric(row.id) ?? 0;
  const occurredAt = numeric(row.occurred_at) ?? 0;
  const decodedJob = payload.job ? { ...payload.job, id: jobId(String(payload.job.id)) } : null;
  const dlqEntry = payload.dlqEntry
    ? {
        ...payload.dlqEntry,
        job:
          decodedJob && String(payload.dlqEntry.job.id) === String(decodedJob.id)
            ? decodedJob
            : { ...payload.dlqEntry.job, id: jobId(String(payload.dlqEntry.job.id)) },
      }
    : payload.dlqEntry;
  return {
    id,
    eventId: `${occurredAt}-${id}`,
    queue: payload.invalidationQueue ?? row.queue,
    type: row.event_type,
    jobId: jobId(row.job_id),
    occurredAt,
    job: decodedJob,
    state: payload.state ?? null,
    ...(Object.hasOwn(payload, 'result') && { result: payload.result }),
    ...(payload.error !== undefined && { error: payload.error }),
    ...(payload.removed !== undefined && { removed: payload.removed }),
    ...(Object.hasOwn(payload, 'dlqEntry') && { dlqEntry }),
    ...(Object.hasOwn(payload, 'dlqRetryState') && {
      dlqRetryState: payload.dlqRetryState,
    }),
    ...(Array.isArray(payload.prunedJobIds) && {
      prunedJobIds: payload.prunedJobIds.map((id) => jobId(String(id))),
    }),
    ...(Object.hasOwn(payload, 'token') && { token: payload.token ?? null }),
    ...(Object.hasOwn(payload, 'leaseOwner') && { leaseOwner: payload.leaseOwner ?? null }),
    ...(Object.hasOwn(payload, 'leaseBrokerId') && {
      leaseBrokerId: payload.leaseBrokerId ?? null,
    }),
    ...(Object.hasOwn(payload, 'leaseUntil') && {
      leaseUntil: payload.leaseUntil === undefined ? null : numeric(payload.leaseUntil),
    }),
    ...(Object.hasOwn(payload, 'leaseDurationMs') && {
      leaseDurationMs:
        payload.leaseDurationMs === undefined ? null : numeric(payload.leaseDurationMs),
    }),
    ...(typeof payload.groupId === 'string' && { groupId: payload.groupId }),
  };
}

export function postgresStateForJob(
  job: Job,
  dependenciesSatisfied: boolean,
  now = Date.now()
): Extract<PostgresJobState, 'waiting' | 'prioritized' | 'delayed' | 'waiting-children'> {
  if (!dependenciesSatisfied) return 'waiting-children';
  if (job.runAt > now) return 'delayed';
  return job.priority > 0 ? 'prioritized' : 'waiting';
}

export function eventPayload(input: EventPayload): Uint8Array {
  return encodePostgresValue(input);
}
