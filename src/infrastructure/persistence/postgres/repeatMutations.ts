import type { TransactionSQL } from 'bun';
import type { JobId } from '../../../domain/types/job';
import { decodePostgresJob, encodePostgresValue } from './codec';
import {
  buildPostgresEventPayload,
  finalizePostgresEventAfterInsert,
  type PostgresContext,
} from './context';
import { updatedPostgresJobData } from './jobData';
import type { PostgresJobRow, PostgresMutationResult } from './types';

interface LockedRepeatRow extends PostgresJobRow {
  readonly __now_ms: number | string | bigint;
}

interface UpdatedRepeatRow extends PostgresJobRow {
  readonly __event_id: number | string | bigint;
}

/** Update the pending successor addressed through a completed repeat generation. */
export async function updatePostgresRepeatSuccessorDataWithResult(
  tx: TransactionSQL,
  ctx: PostgresContext,
  originalId: JobId,
  data: unknown
): Promise<PostgresMutationResult | null> {
  const ns = ctx.config.namespace;
  const rows = await tx<LockedRepeatRow[]>`
    WITH link AS MATERIALIZED (
      SELECT successor_id FROM bunqueue_repeat_links
      WHERE namespace = ${ns} AND original_id = ${String(originalId)}
    ), locked AS MATERIALIZED (
      SELECT job.* FROM bunqueue_jobs AS job
      JOIN link ON link.successor_id = job.id
      WHERE job.namespace = ${ns}
      FOR UPDATE OF job
    )
    SELECT locked.*, floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS __now_ms
    FROM locked
  `;
  const row = rows[0];
  if (!row || ['active', 'completed', 'failed'].includes(row.state)) return null;
  const now = Number(row.__now_ms);
  const job = decodePostgresJob(row).job;
  const updated = { ...job, data: updatedPostgresJobData(job, data) };
  const eventBlob = buildPostgresEventPayload({
    queue: job.queue,
    type: 'updated',
    jobId: job.id,
    occurredAt: now,
    job: updated,
    state: row.state,
  });
  const [saved] = await tx<UpdatedRepeatRow[]>`
    WITH updated_job AS (
      UPDATE bunqueue_jobs
      SET payload = ${encodePostgresValue(updated)}, last_heartbeat = NULL, state_meta = NULL,
          version = version + 1
      WHERE namespace = ${ns} AND id = ${row.id}
      RETURNING *
    ), ev AS (
      INSERT INTO bunqueue_events
        (namespace, queue, event_type, job_id, occurred_at, payload)
      SELECT ${ns}, ${job.queue}, 'updated', ${String(job.id)}, ${now}, ${eventBlob}
      WHERE EXISTS (SELECT 1 FROM updated_job)
      RETURNING id
    )
    SELECT updated_job.*, (SELECT id FROM ev) AS __event_id FROM updated_job
  `;
  const eventId = await finalizePostgresEventAfterInsert(
    tx,
    ctx,
    { queue: job.queue, type: 'updated', occurredAt: now, state: row.state },
    Number(saved.__event_id)
  );
  return { row: decodePostgresJob(saved), eventId };
}

export async function updatePostgresRepeatSuccessorData(
  tx: TransactionSQL,
  ctx: PostgresContext,
  originalId: JobId,
  data: unknown
): Promise<boolean> {
  return (await updatePostgresRepeatSuccessorDataWithResult(tx, ctx, originalId, data)) !== null;
}
