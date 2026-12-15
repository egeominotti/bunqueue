import type { TransactionSQL } from 'bun';
import type { Job, JobId } from '../../../domain/types/job';
import { decodePostgresJob, encodePostgresValue } from './codec';
import {
  buildPostgresEventPayload,
  finalizePostgresEventAfterInsert,
  type PostgresContext,
} from './context';
import { postgresPriorityColumn } from './priorityColumn';
import type { PostgresJobRow, PostgresJobState, PostgresMutationResult } from './types';

export interface LockedJobRow extends PostgresJobRow {
  readonly __now_ms: number | string | bigint;
}

export interface UpdatedJobEventRow extends PostgresJobRow {
  readonly __event_id: number | string | bigint;
}

/** Lock one job row `FOR UPDATE` and sample post-lock `clock_timestamp()` in 1 RTT. */
export async function lockPostgresJobWithNow(
  tx: TransactionSQL,
  ctx: PostgresContext,
  id: JobId
): Promise<{ row: PostgresJobRow; now: number } | null> {
  const rows = await tx<LockedJobRow[]>`
    WITH locked AS MATERIALIZED (
      SELECT * FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace} AND id = ${String(id)}
      FOR UPDATE
    )
    SELECT locked.*, floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS __now_ms
    FROM locked
  `;
  const row = rows[0];
  return row ? { row, now: Number(row.__now_ms) } : null;
}

export function readyPostgresState(job: Job, now: number): PostgresJobState {
  if (job.runAt > now) return 'delayed';
  return job.priority > 0 ? 'prioritized' : 'waiting';
}

/** Full-payload job update fused with journal event insert; clears v30 overlay columns. */
export async function savePostgresJobWithEvent(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: { job: Job; state: PostgresJobState; eventType: string; now: number }
): Promise<PostgresMutationResult> {
  const { job, state, eventType, now } = input;
  const ns = ctx.config.namespace;
  const eventBlob = buildPostgresEventPayload({
    queue: job.queue,
    type: eventType,
    jobId: job.id,
    occurredAt: now,
    job,
    state,
  });
  const [saved] = await tx<UpdatedJobEventRow[]>`
    WITH updated AS (
      UPDATE bunqueue_jobs
      SET payload = ${encodePostgresValue(job)}, last_heartbeat = NULL, state_meta = NULL,
          state = ${state}, priority = ${postgresPriorityColumn(job.priority)},
          lifo = ${job.lifo}, run_at = ${job.runAt}, started_at = ${job.startedAt},
          completed_at = ${job.completedAt}, attempts = ${job.attempts},
          max_attempts = ${job.maxAttempts},
          lease_owner = CASE WHEN ${state} = 'active' THEN lease_owner ELSE NULL END,
          lease_broker_id = CASE WHEN ${state} = 'active' THEN lease_broker_id ELSE NULL END,
          lease_broker_session_id = CASE
            WHEN ${state} = 'active' THEN lease_broker_session_id ELSE NULL
          END,
          lease_token = CASE WHEN ${state} = 'active' THEN lease_token ELSE NULL END,
          lease_until = CASE WHEN ${state} = 'active' THEN lease_until ELSE NULL END,
          lease_duration_ms = CASE WHEN ${state} = 'active' THEN lease_duration_ms ELSE NULL END,
          lease_renewals = CASE WHEN ${state} = 'active' THEN lease_renewals ELSE 0 END,
          version = version + 1
      WHERE namespace = ${ns} AND id = ${String(job.id)}
      RETURNING *
    ), ev AS (
      INSERT INTO bunqueue_events
        (namespace, queue, event_type, job_id, occurred_at, payload)
      SELECT ${ns}, ${job.queue}, ${eventType}, ${String(job.id)}, ${now}, ${eventBlob}
      WHERE EXISTS (SELECT 1 FROM updated)
      RETURNING id
    )
    SELECT updated.*, (SELECT id FROM ev) AS __event_id FROM updated
  `;
  const eventId = await finalizePostgresEventAfterInsert(
    tx,
    ctx,
    { queue: job.queue, type: eventType, occurredAt: now, state },
    Number(saved.__event_id)
  );
  return { row: decodePostgresJob(saved), eventId };
}
