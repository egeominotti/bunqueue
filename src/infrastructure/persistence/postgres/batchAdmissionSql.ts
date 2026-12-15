import type { TransactionSQL } from 'bun';
import { cloneJob, type Job } from '../../../domain/types/job';
import { postgresAdvisoryLockName } from './advisoryLocks';
import type { PostgresContext } from './context';
import type { PostgresJobState } from './types';

export type BatchAdmissionState = Extract<
  PostgresJobState,
  'waiting' | 'prioritized' | 'delayed' | 'waiting-children'
>;

export type BatchAdmissionRecord = Record<PropertyKey, unknown> & {
  readonly namespace: string;
  readonly id: string;
  readonly queue: string;
  readonly payload: Uint8Array;
  readonly state: BatchAdmissionState;
  readonly priority: number;
  readonly lifo: boolean;
  readonly run_at: number;
  readonly created_at: number;
  readonly started_at: number | null;
  readonly completed_at: number | null;
  readonly attempts: number;
  readonly max_attempts: number;
  readonly ttl: number | null;
  readonly timeout: number | null;
  readonly unique_key: string | null;
  readonly unique_expires_at: number | null;
  readonly custom_id: string | null;
  readonly group_id: string | null;
  readonly group_order: number | string | bigint | null;
  readonly weight: number;
  readonly tags: unknown;
};

export const BATCH_ADMISSION_COLUMNS = [
  'namespace',
  'id',
  'queue',
  'payload',
  'state',
  'priority',
  'lifo',
  'run_at',
  'created_at',
  'started_at',
  'completed_at',
  'attempts',
  'max_attempts',
  'ttl',
  'timeout',
  'unique_key',
  'unique_expires_at',
  'custom_id',
  'group_id',
  'group_order',
  'weight',
  'tags',
] as const;

export function rebasePostgresJobClock(job: Job, now: number, rebase?: boolean): Job {
  if (!rebase) return cloneJob(job, { timeline: [...job.timeline] });
  const delayOffset = job.runAt - job.createdAt;
  return cloneJob(job, {
    createdAt: now,
    runAt: now + delayOffset,
    lastHeartbeat: now,
    timeline: [...job.timeline],
  });
}

function sortedUnique(values: readonly string[]): string[] {
  return [...new Set(values)].sort();
}

export function postgresAdmissionLockKeys(jobs: readonly Job[]): string[] {
  return sortedUnique(
    jobs.flatMap((job) => [
      `id:${String(job.id)}`,
      ...(job.uniqueKey ? [`dedup:${job.queue}:${job.uniqueKey}`] : []),
    ])
  );
}

/**
 * Acquire all admission advisory locks in strict canonical hierarchy order
 * (`queue-lifecycle` shared -> `dependency-completion` -> `admission`), sample
 * `clock_timestamp()`, and allocate any FIFO `group_order` sequence slots in one round-trip.
 */
export async function acquireBatchAdmissionPreamble(
  tx: TransactionSQL,
  ctx: PostgresContext,
  jobs: readonly Job[]
): Promise<{ now: number; groupOrders: Map<number, number | string | bigint> }> {
  const ns = ctx.config.namespace;
  const queueLockNames = sortedUnique(jobs.map((job) => job.queue)).map((queue) =>
    postgresAdvisoryLockName('queue-lifecycle', ns, queue)
  );
  const depLockNames = sortedUnique(jobs.map((job) => String(job.id))).map((id) =>
    postgresAdvisoryLockName('dependency-completion', ns, id)
  );
  const admissionLockNames = postgresAdmissionLockKeys(jobs).map((key) =>
    postgresAdvisoryLockName('admission', ns, key)
  );
  const groupPositions = jobs.flatMap((job, index) => (job.groupId === null ? [] : [index]));

  const rows = await tx<
    Array<{
      now: number | string | bigint;
      position: number | null;
      group_order: number | string | bigint | null;
    }>
  >`
    WITH ordered_queues AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(lock_name, 0) AS lock_key
      FROM unnest(${tx.array(queueLockNames, 'TEXT')}) AS q(lock_name)
      ORDER BY lock_key
    ), locked_queues AS MATERIALIZED (
      SELECT pg_advisory_xact_lock_shared(lock_key) AS acquired
      FROM ordered_queues
      ORDER BY lock_key
    ), ordered_deps AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(lock_name, 0) AS lock_key
      FROM unnest(${tx.array(depLockNames, 'TEXT')}) AS d(lock_name)
      WHERE (SELECT COUNT(*) FROM locked_queues) >= 0
      ORDER BY lock_key
    ), locked_deps AS MATERIALIZED (
      SELECT pg_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_deps
      ORDER BY lock_key
    ), ordered_keys AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(lock_name, 0) AS lock_key
      FROM unnest(${tx.array(admissionLockNames, 'TEXT')}) AS a(lock_name)
      WHERE (SELECT COUNT(*) FROM locked_deps) >= 0
      ORDER BY lock_key
    ), locked_keys AS MATERIALIZED (
      SELECT pg_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_keys
      ORDER BY lock_key
    ), stamp AS MATERIALIZED (
      SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now
      WHERE (SELECT COUNT(*) FROM locked_keys) >= 0
    ), ordered_groups AS MATERIALIZED (
      SELECT position
      FROM unnest(${tx.array(groupPositions, 'INTEGER')}) AS g(position)
      WHERE (SELECT COUNT(*) FROM stamp) >= 0
      ORDER BY position
    ), allocated_groups AS MATERIALIZED (
      SELECT position, nextval('bunqueue_group_order_seq') AS group_order
      FROM ordered_groups
      ORDER BY position
    )
    SELECT stamp.now, allocated_groups.position, allocated_groups.group_order
    FROM stamp
    LEFT JOIN allocated_groups ON TRUE
    ORDER BY allocated_groups.position NULLS FIRST
  `;

  const now = Number(rows[0].now);
  const groupOrders = new Map<number, number | string | bigint>();
  for (const row of rows) {
    if (row.position !== null && row.group_order !== null) {
      groupOrders.set(Number(row.position), row.group_order);
    }
  }
  return { now, groupOrders };
}

/**
 * Single-round-trip insert + queue-state registration + pushed event insert +
 * prior completion tombstone probe for batches up to 1,000 jobs.
 */
export async function insertSingleChunkAndRegisterQueues(
  tx: TransactionSQL,
  ctx: PostgresContext,
  records: readonly BatchAdmissionRecord[],
  queues: readonly string[],
  jobIds: readonly string[],
  now: number,
  eventPayloads: readonly Uint8Array[]
): Promise<{ insertedCount: number; hasPriorCompletions: boolean; eventIds: number[] }> {
  const queueNames = sortedUnique(queues);
  const uniqueJobIds = sortedUnique(jobIds);
  const [row] = await tx<
    Array<{
      inserted_count: number;
      has_prior_completions: boolean;
      event_ids: Array<number | string | bigint> | null;
    }>
  >`
    WITH inserted AS (
      INSERT INTO bunqueue_jobs ${tx(records as BatchAdmissionRecord[], ...BATCH_ADMISSION_COLUMNS)}
      ON CONFLICT DO NOTHING
      RETURNING id
    ), inserted_count AS MATERIALIZED (
      SELECT COUNT(*)::integer AS cnt FROM inserted
    ), registered_queues AS (
      INSERT INTO bunqueue_queue_state (namespace, queue)
      SELECT ${ctx.config.namespace}, admitted.queue
      FROM unnest(${tx.array(queueNames, 'TEXT')}) AS admitted(queue)
      WHERE (SELECT cnt FROM inserted_count) = ${records.length}
      ON CONFLICT (namespace, queue) DO NOTHING
    ), inserted_events AS (
      INSERT INTO bunqueue_events
        (namespace, queue, event_type, job_id, occurred_at, payload)
      SELECT
        ${ctx.config.namespace}, batch.queue, 'pushed', batch.job_id, ${now}, batch.payload
      FROM unnest(
        ${tx.array([...queues], 'TEXT')},
        ${tx.array([...jobIds], 'TEXT')},
        ${tx.array([...eventPayloads], 'BYTEA')}
      ) WITH ORDINALITY AS batch(queue, job_id, payload, position)
      WHERE (SELECT cnt FROM inserted_count) = ${records.length}
      ORDER BY batch.position
      RETURNING id
    )
    SELECT
      (SELECT cnt FROM inserted_count) AS inserted_count,
      EXISTS (
        SELECT 1 FROM bunqueue_completions
        WHERE namespace = ${ctx.config.namespace}
          AND job_id = ANY(${tx.array(uniqueJobIds, 'TEXT')})
      ) AS has_prior_completions,
      COALESCE(
        (SELECT array_agg(id ORDER BY id) FROM inserted_events),
        ARRAY[]::BIGINT[]
      ) AS event_ids
  `;
  return {
    insertedCount: Number(row?.inserted_count ?? 0),
    hasPriorCompletions: Boolean(row?.has_prior_completions),
    eventIds: (row?.event_ids ?? []).map(Number),
  };
}
