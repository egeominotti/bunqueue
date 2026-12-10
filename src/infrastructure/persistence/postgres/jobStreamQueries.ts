/** PostgreSQL read and retention queries for incremental per-job streaming. */

import type { JobId } from '../../../domain/types/job';
import {
  MAX_STREAM_CHUNKS_PER_JOB,
  STREAM_CLOSED_TTL_MS,
  normalizeAfterSeq,
  normalizeStreamLimit,
  type JobStreamChunk,
  type JobStreamResult,
} from '../../../domain/types/jobStream';
import { decodePostgresValue } from './codec';
import { databaseNow, type PostgresContext } from './context';

const STREAM_PRUNE_BATCH_LIMIT = 1_000;

export async function getPostgresJobStream(
  ctx: PostgresContext,
  id: JobId,
  afterSeq?: number,
  limit?: number
): Promise<JobStreamResult> {
  const normalizedAfter = normalizeAfterSeq(afterSeq);
  const normalizedLimit = normalizeStreamLimit(limit);
  const jobKey = String(id);
  const maxRows = normalizedLimit ?? MAX_STREAM_CHUNKS_PER_JOB;

  const { chunkRows, jobRows, completionRows } = await ctx.sql.begin(async (tx) => {
    await tx.unsafe('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY').simple();
    const chunksResult = await tx<
      Array<{
        seq: number | string | bigint;
        event: string;
        payload: Uint8Array;
        created_at: number | string | bigint;
      }>
    >`
      SELECT seq, event, payload, created_at
      FROM bunqueue_job_streams
      WHERE namespace = ${ctx.config.namespace} AND job_id = ${jobKey} AND seq > ${normalizedAfter}
      ORDER BY seq ASC
      LIMIT ${maxRows}
    `;
    const jobsResult = await tx<
      Array<{ state: string; result: Uint8Array | null; error: string | null }>
    >`
      SELECT state, result, error
      FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace} AND id = ${jobKey}
      LIMIT 1
    `;
    const completionsResult = await tx<Array<{ result: Uint8Array | null }>>`
      SELECT result
      FROM bunqueue_completions
      WHERE namespace = ${ctx.config.namespace} AND job_id = ${jobKey}
      LIMIT 1
    `;
    return {
      chunkRows: chunksResult,
      jobRows: jobsResult,
      completionRows: completionsResult,
    };
  });

  const chunks: JobStreamChunk[] = chunkRows.map((row) => ({
    seq: Number(row.seq),
    event: row.event,
    data: decodePostgresValue<unknown>(row.payload, null, 'job stream chunk payload'),
    timestamp: Number(row.created_at),
  }));
  const truncated = chunks.length > 0 && chunks[0].seq > normalizedAfter + 1;

  const jobRow = jobRows[0];
  if (jobRow) {
    const state = jobRow.state;
    const closed = state === 'completed' || state === 'failed';
    const result =
      state === 'completed' && jobRow.result !== null
        ? decodePostgresValue<unknown>(jobRow.result, undefined, 'job stream result')
        : undefined;
    const error = state === 'failed' && jobRow.error !== null ? jobRow.error : undefined;
    return {
      chunks,
      closed,
      state,
      ...(result !== undefined && { result }),
      ...(error !== undefined && { error }),
      truncated,
    };
  }

  const completionRow = completionRows[0];
  if (completionRow) {
    const result =
      completionRow.result !== null
        ? decodePostgresValue<unknown>(
            completionRow.result,
            undefined,
            'job stream completion result'
          )
        : undefined;
    return {
      chunks,
      closed: true,
      state: 'completed',
      ...(result !== undefined && { result }),
      truncated,
    };
  }

  return { chunks, closed: true, state: 'unknown', truncated };
}

export async function pruneExpiredPostgresJobStreams(
  ctx: PostgresContext,
  ttlMs = STREAM_CLOSED_TTL_MS
): Promise<number> {
  const now = await databaseNow(ctx.sql);
  const cutoff = now - ttlMs;
  const rows = await ctx.sql<Array<{ seq: number | string | bigint }>>`
    WITH per_job AS (
      SELECT namespace, job_id, MAX(created_at) AS max_created_at
      FROM bunqueue_job_streams
      WHERE namespace = ${ctx.config.namespace}
      GROUP BY namespace, job_id
    ),
    expired_jobs AS (
      SELECT p.namespace, p.job_id
      FROM per_job AS p
      LEFT JOIN bunqueue_jobs AS j
        ON j.namespace = p.namespace AND j.id = p.job_id
      LEFT JOIN bunqueue_completions AS c
        ON c.namespace = p.namespace AND c.job_id = p.job_id
      WHERE (j.id IS NULL OR j.state IN ('completed', 'failed'))
        AND COALESCE(j.completed_at, c.completed_at, p.max_created_at) <= ${cutoff}
      ORDER BY COALESCE(j.completed_at, c.completed_at, p.max_created_at) ASC
      LIMIT ${STREAM_PRUNE_BATCH_LIMIT}
    ),
    expired AS (
      SELECT s.namespace, s.job_id, s.seq
      FROM bunqueue_job_streams AS s
      JOIN expired_jobs AS e
        ON e.namespace = s.namespace AND e.job_id = s.job_id
      ORDER BY s.created_at ASC
      LIMIT ${STREAM_PRUNE_BATCH_LIMIT}
    )
    DELETE FROM bunqueue_job_streams AS target
    USING expired
    WHERE target.namespace = expired.namespace
      AND target.job_id = expired.job_id
      AND target.seq = expired.seq
    RETURNING target.seq
  `;
  return rows.length;
}
