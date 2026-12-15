import type { TransactionSQL } from 'bun';
import { MAX_TIMELINE_ENTRIES, type Job } from '../../../domain/types/job';
import { resolveJobWeight } from '../../../domain/types/jobWeight';
import type { PostgresAdmissionResult } from './admissionResult';
import { postgresAdvisoryLockName } from './advisoryLocks';
import {
  acquireBatchAdmissionPreamble,
  BATCH_ADMISSION_COLUMNS,
  type BatchAdmissionRecord,
  type BatchAdmissionState,
  insertSingleChunkAndRegisterQueues,
  postgresAdmissionLockKeys,
  rebasePostgresJobClock,
} from './batchAdmissionSql';
import {
  buildPostgresBatchEventPayload,
  finalizePostgresJobEventsAfterInsert,
  recordPostgresJobEvents,
} from './batchEvents';
import { encodePostgresValue, postgresStateForJob } from './codec';
import type { PostgresContext } from './context';
import { postgresPriorityColumn } from './priorityColumn';
import { postgresJobTags } from './jobTags';
import { retirePostgresCompletionGenerations } from './completionLifecycle';
import { registerPostgresAdmissionQueues } from './queueLifecycle';
import { assertPostgresOperationNotAborted } from './transactionRetry';

interface PreparedAdmission {
  readonly job: Job;
  readonly state: BatchAdmissionState;
  readonly timelineIndex?: number;
}

export class PostgresBatchAdmissionConflict extends Error {
  constructor() {
    super('PostgreSQL batch admission encountered an existing job ID');
    this.name = 'PostgresBatchAdmissionConflict';
  }
}

export function canBatchAdmitPostgresJobs(jobs: readonly Job[]): boolean {
  if (jobs.length === 0) return false;
  if (new Set(jobs.map((job) => String(job.id))).size !== jobs.length) return false;
  return jobs.every((job) => job.dependsOn.length === 0 && job.parentId === null);
}

/** Serialize every conflicting batch key in one canonically ordered round trip. */
export async function lockPostgresAdmissionKeys(
  tx: TransactionSQL,
  ctx: PostgresContext,
  jobs: readonly Job[]
): Promise<void> {
  const lockNames = postgresAdmissionLockKeys(jobs).map((key) =>
    postgresAdvisoryLockName('admission', ctx.config.namespace, key)
  );
  if (lockNames.length === 0) return;
  await tx`
    WITH ordered_keys AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(lock_name, 0) AS lock_key
      FROM unnest(${tx.array(lockNames, 'TEXT')}) AS admission(lock_name)
      ORDER BY lock_key
    ), locked_keys AS MATERIALIZED (
      SELECT lock_key, pg_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_keys
      ORDER BY lock_key
    )
    SELECT COUNT(*) FROM locked_keys
  `;
}

function prepareAdmissions(
  jobs: readonly Job[],
  now: number,
  rebaseTimestamps?: boolean
): PreparedAdmission[] {
  return jobs.map((job) => {
    const preparedJob: Job = rebasePostgresJobClock(job, now, rebaseTimestamps);
    if (!rebaseTimestamps && preparedJob.runAt === preparedJob.createdAt) preparedJob.runAt = now;
    const state = postgresStateForJob(preparedJob, true, now);
    const timelineIndex =
      preparedJob.timeline.length < MAX_TIMELINE_ENTRIES ? preparedJob.timeline.length : undefined;
    if (timelineIndex !== undefined) {
      preparedJob.timeline.push({ state, timestamp: now });
    }
    return { job: preparedJob, state, timelineIndex };
  });
}

function toRecords(
  tx: TransactionSQL,
  prepared: readonly PreparedAdmission[],
  namespace: string,
  now: number,
  groupOrders: ReadonlyMap<number, number | string | bigint>
): BatchAdmissionRecord[] {
  return prepared.map(({ job, state }, position) => ({
    namespace,
    id: String(job.id),
    queue: job.queue,
    payload: encodePostgresValue(job),
    state,
    priority: postgresPriorityColumn(job.priority),
    lifo: job.lifo,
    run_at: job.runAt,
    created_at: job.createdAt,
    started_at: job.startedAt,
    completed_at: job.completedAt,
    attempts: job.attempts,
    max_attempts: job.maxAttempts,
    ttl: job.ttl,
    timeout: job.timeout,
    unique_key: job.uniqueKey,
    unique_expires_at:
      job.uniqueKey && job.deduplicationTtl !== null ? now + job.deduplicationTtl : null,
    custom_id: job.customId,
    group_id: job.groupId,
    group_order: groupOrders.get(position) ?? null,
    weight: resolveJobWeight(job),
    tags: tx.array(postgresJobTags(job), 'TEXT'),
  }));
}

async function insertLargeBatchRows(
  tx: TransactionSQL,
  records: readonly BatchAdmissionRecord[],
  expectedLength: number,
  signal?: AbortSignal
): Promise<void> {
  let insertedCount = 0;
  for (let offset = 0; offset < records.length; offset += 1000) {
    assertPostgresOperationNotAborted(signal);
    const batch = records.slice(offset, offset + 1000);
    const inserted = await tx<{ id: string }[]>`
      INSERT INTO bunqueue_jobs ${tx(batch, ...BATCH_ADMISSION_COLUMNS)}
      ON CONFLICT DO NOTHING
      RETURNING id
    `;
    insertedCount += inserted.length;
  }
  if (insertedCount !== expectedLength) throw new PostgresBatchAdmissionConflict();
}

/** Admit independent jobs atomically with coalesced lock, insert, and event CTEs. */
export async function admitPostgresJobsBatchWithAdmissions(
  tx: TransactionSQL,
  ctx: PostgresContext,
  jobs: readonly Job[],
  signal?: AbortSignal,
  options?: { readonly rebaseTimestamps?: boolean }
): Promise<PostgresAdmissionResult[]> {
  const { now, groupOrders } = await acquireBatchAdmissionPreamble(tx, ctx, jobs);
  assertPostgresOperationNotAborted(signal);
  const prepared = prepareAdmissions(jobs, now, options?.rebaseTimestamps);
  const records = toRecords(tx, prepared, ctx.config.namespace, now, groupOrders);

  let eventIds: number[];
  if (records.length <= 1000) {
    const queues = prepared.map(({ job }) => job.queue);
    const jobIds = jobs.map((job) => String(job.id));
    const eventPayloads = prepared.map(({ job, state }) =>
      buildPostgresBatchEventPayload({ job, type: 'pushed', state })
    );
    const {
      insertedCount,
      hasPriorCompletions,
      eventIds: insertedEventIds,
    } = await insertSingleChunkAndRegisterQueues(
      tx,
      ctx,
      records,
      queues,
      jobIds,
      now,
      eventPayloads
    );
    if (insertedCount !== prepared.length) throw new PostgresBatchAdmissionConflict();
    if (hasPriorCompletions) {
      await retirePostgresCompletionGenerations(
        tx,
        ctx,
        jobs.map((job) => job.id)
      );
    }
    eventIds = await finalizePostgresJobEventsAfterInsert(tx, ctx, queues, insertedEventIds);
  } else {
    await insertLargeBatchRows(tx, records, prepared.length, signal);
    await registerPostgresAdmissionQueues(
      tx,
      ctx,
      prepared.map(({ job }) => job.queue)
    );
    await retirePostgresCompletionGenerations(
      tx,
      ctx,
      jobs.map((job) => job.id)
    );
    eventIds = await recordPostgresJobEvents(
      tx,
      ctx,
      prepared.map(({ job, state }) => ({ job, type: 'pushed', state })),
      now
    );
  }
  return prepared.map(({ job, state, timelineIndex }, index) => ({
    job,
    inserted: true,
    state,
    pushedEventId: eventIds[index],
    ...(timelineIndex !== undefined && { timelineIndex }),
  }));
}

/** Admit independent jobs atomically with one insert and one event write. */
export async function admitPostgresJobsBatch(
  tx: TransactionSQL,
  ctx: PostgresContext,
  jobs: readonly Job[],
  signal?: AbortSignal
): Promise<Job[]> {
  const admitted = await admitPostgresJobsBatchWithAdmissions(tx, ctx, jobs, signal);
  return admitted.map(({ job }) => job);
}
