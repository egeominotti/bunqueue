import type { TransactionSQL } from 'bun';
import { jobId, type Job, type JobId } from '../../../domain/types/job';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { buildPostgresBatchEventPayload } from './batchEvents';
import type { PostgresContext } from './context';
import type { PostgresJobRow } from './types';

export interface PreparedCompletionWrite {
  readonly job: Job;
  readonly result: unknown;
  readonly resultPayload: Uint8Array;
  readonly stateMeta: Uint8Array | null;
  readonly removed: boolean;
}

interface CompletionPreambleRow extends PostgresJobRow {
  readonly __now_ms: number | string | bigint;
  readonly __parent_ids: string[] | null;
}

/**
 * Statement 1a + 1b of completion:
 * 1a) Acquire sorted `dependency-completion` advisory locks (no table reads in this statement).
 * 1b) Under a fresh READ COMMITTED snapshot post-lock, discover waiting-children consumers,
 *     acquire sorted `flow` advisory locks, lock active job rows (`ORDER BY id FOR UPDATE OF job`),
 *     and sample post-lock `clock_timestamp()`.
 */
export async function lockCompletionPreamble(
  tx: TransactionSQL,
  ctx: PostgresContext,
  ids: readonly JobId[]
): Promise<{ now: number; parentIds: JobId[]; rows: PostgresJobRow[] }> {
  const ns = ctx.config.namespace;
  const sortedIds = [...new Set(ids.map(String))].sort();
  const depLockNames = sortedIds.map((id) =>
    postgresAdvisoryLockName('dependency-completion', ns, id)
  );
  const flowLockPrefix = postgresAdvisoryLockName('flow', ns);
  const sortedIdsArr = tx.array(sortedIds, 'TEXT');

  await tx`
    WITH ordered_dep_locks AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(lock_name, 0) AS lock_key
      FROM unnest(${tx.array(depLockNames, 'TEXT')}) AS d(lock_name)
      ORDER BY lock_key
    )
    SELECT pg_advisory_xact_lock(lock_key) AS acquired
    FROM ordered_dep_locks
    ORDER BY lock_key
  `;

  const rows = await tx<CompletionPreambleRow[]>`
    WITH consumers AS MATERIALIZED (
      SELECT DISTINCT dependency.job_id AS parent_id
      FROM bunqueue_dependencies AS dependency
      JOIN bunqueue_jobs AS parent
        ON parent.namespace = dependency.namespace AND parent.id = dependency.job_id
      WHERE dependency.namespace = ${ns}
        AND dependency.dependency_id = ANY(${sortedIdsArr})
        AND parent.state = 'waiting-children'
      ORDER BY dependency.job_id
    ), ordered_flow_locks AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(
        ${flowLockPrefix} || length(parent_id)::text || ':' || parent_id,
        0
      ) AS lock_key
      FROM consumers
      ORDER BY lock_key
    ), locked_flows AS MATERIALIZED (
      SELECT pg_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_flow_locks
      ORDER BY lock_key
    ), locked_jobs AS MATERIALIZED (
      SELECT job.*
      FROM bunqueue_jobs AS job
      WHERE (SELECT COUNT(*) FROM locked_flows) >= 0
        AND job.namespace = ${ns}
        AND job.id = ANY(${sortedIdsArr})
      ORDER BY job.id
      FOR UPDATE OF job
    ), meta AS MATERIALIZED (
      SELECT
        floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS __now_ms,
        COALESCE(
          (SELECT array_agg(parent_id ORDER BY parent_id) FROM consumers),
          ARRAY[]::TEXT[]
        ) AS __parent_ids
      WHERE (SELECT COUNT(*) FROM locked_jobs) >= 0
    )
    SELECT locked_jobs.*, meta.__now_ms, meta.__parent_ids
    FROM meta
    LEFT JOIN locked_jobs ON TRUE
    ORDER BY locked_jobs.id
  `;

  const now = Number(rows[0].__now_ms);
  const parentIds = (rows[0].__parent_ids ?? []).map((id) => jobId(id));
  const jobRows = rows.filter((row) => row.id !== null);
  return { now, parentIds, rows: jobRows };
}

/**
 * Statement 2 of completion: clear flow failures, upsert completion tombstones,
 * compute O(1) completion overflow, update retained jobs without rewriting `payload`,
 * delete immediately removed jobs/logs/dependencies, and insert completion events.
 * Metrics are staged in Statement 3 so COMMIT-time event-commit precedes metric_totals.
 */
export async function executeCompletionWriteCte(
  tx: TransactionSQL,
  ctx: PostgresContext,
  applied: readonly PreparedCompletionWrite[],
  now: number
): Promise<{ eventIds: number[]; completionOverflow: boolean }> {
  const ns = ctx.config.namespace;
  const appliedIds = applied.map(({ job }) => String(job.id));
  const appliedIdsArr = tx.array(appliedIds, 'TEXT');
  const retained = applied.filter((item) => !item.removed);
  const retainedIdsArr = tx.array(
    retained.map(({ job }) => String(job.id)),
    'TEXT'
  );
  const removedIdsArr = tx.array(
    applied.filter((item) => item.removed).map(({ job }) => String(job.id)),
    'TEXT'
  );
  const eventPayloads = applied.map(({ job, result, removed }) =>
    buildPostgresBatchEventPayload({
      job,
      type: 'completed',
      state: 'completed',
      result,
      removed,
    })
  );

  const rows = await tx<
    Array<{ id: number | string | bigint; job_id: string; completion_overflow: boolean }>
  >`
    WITH deleted_flow_failures AS (
      DELETE FROM bunqueue_flow_failures
      WHERE namespace = ${ns} AND parent_id = ANY(${appliedIdsArr})
    ), inserted_completions AS (
      INSERT INTO bunqueue_completions (namespace, job_id, queue, completed_at, result)
      SELECT ${ns}, batch.id, batch.queue, ${now}, batch.result
      FROM unnest(
        ${appliedIdsArr},
        ${tx.array(
          applied.map(({ job }) => job.queue),
          'TEXT'
        )},
        ${tx.array(
          applied.map(({ resultPayload }) => resultPayload),
          'BYTEA'
        )}
      ) AS batch(id, queue, result)
      ON CONFLICT (namespace, job_id) DO UPDATE SET
        queue = excluded.queue,
        completed_at = excluded.completed_at,
        result = excluded.result
      RETURNING job_id
    ), updated_retained AS (
      UPDATE bunqueue_jobs AS job
      SET state = 'completed',
          completed_at = ${now},
          last_heartbeat = ${now},
          result = batch.result,
          state_meta = batch.state_meta,
          lease_owner = NULL,
          lease_token = NULL,
          lease_broker_id = NULL,
          lease_broker_session_id = NULL,
          lease_until = NULL,
          lease_duration_ms = NULL,
          dlq_retry_state = NULL,
          version = job.version + 1
      FROM unnest(
        ${retainedIdsArr},
        ${tx.array(
          retained.map(({ resultPayload }) => resultPayload),
          'BYTEA'
        )},
        ${tx.array(
          retained.map(({ stateMeta }) => stateMeta!),
          'BYTEA'
        )}
      ) AS batch(id, result, state_meta)
      WHERE job.namespace = ${ns}
        AND job.id = batch.id
        AND job.id = ANY(${retainedIdsArr})
    ), deleted_logs AS (
      DELETE FROM bunqueue_job_logs
      WHERE namespace = ${ns} AND job_id = ANY(${removedIdsArr})
    ), deleted_deps AS (
      DELETE FROM bunqueue_dependencies
      WHERE namespace = ${ns} AND job_id = ANY(${removedIdsArr})
    ), deleted_jobs AS (
      DELETE FROM bunqueue_jobs
      WHERE namespace = ${ns} AND id = ANY(${removedIdsArr})
    ), inserted_events AS (
      INSERT INTO bunqueue_events
        (namespace, queue, event_type, job_id, occurred_at, payload)
      SELECT ${ns}, batch.queue, 'completed', batch.job_id, ${now}, batch.payload
      FROM unnest(
        ${tx.array(
          applied.map(({ job }) => job.queue),
          'TEXT'
        )},
        ${appliedIdsArr},
        ${tx.array(eventPayloads, 'BYTEA')}
      ) WITH ORDINALITY AS batch(queue, job_id, payload, position)
      ORDER BY batch.position
      RETURNING id, job_id
    )
    SELECT
      ev.id,
      ev.job_id,
      (
        COALESCE(
          (
            SELECT total_count
            FROM bunqueue_completion_retention_state
            WHERE namespace = ${ns}
          ),
          0
        )
        + COALESCE(
          (
            SELECT SUM(delta_count)
            FROM bunqueue_completion_retention_deltas
            WHERE namespace = ${ns}
          ),
          0
        )
        + (SELECT COUNT(*) FROM inserted_completions)
      ) > ${ctx.config.maxCompletedJobs} AS completion_overflow
    FROM inserted_events AS ev
    ORDER BY ev.id
  `;

  return {
    eventIds: rows.map((row) => Number(row.id)),
    completionOverflow: Boolean(rows[0]?.completion_overflow),
  };
}
