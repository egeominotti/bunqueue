/** Single fenced SQL checkpoint update on `bunqueue_jobs.result` + HA journal notification. */

import type { JobId } from '../../../domain/types/job';
import { decodePostgresJob, encodePostgresValue } from './codec';
import { recordPostgresEvent, type PostgresContext } from './context';
import type { PostgresJobRow, PostgresMutationResult } from './types';

interface CheckpointRow extends PostgresJobRow {
  readonly __now_ms: number | string | bigint;
}

/**
 * Persist an incremental checkpoint value onto an active PostgreSQL job and record an
 * internal `'checkpoint'` journal event so peer HA brokers refresh their snapshot without
 * emitting spurious client events.
 */
export async function checkpointPostgresResultWithResult(
  ctx: PostgresContext,
  id: JobId,
  result: unknown,
  token?: string
): Promise<PostgresMutationResult | null> {
  const suppliedToken = token ?? null;
  const encoded = result === undefined ? null : encodePostgresValue(result);
  return await ctx.sql.begin(async (tx) => {
    const rows =
      encoded === null
        ? await tx<CheckpointRow[]>`
            WITH updated AS MATERIALIZED (
              UPDATE bunqueue_jobs
              SET result = NULL,
                  version = version + 1
              WHERE namespace = ${ctx.config.namespace}
                AND id = ${String(id)}
                AND state = 'active'
                AND (
                  (lease_token IS NULL AND CAST(${suppliedToken} AS TEXT) IS NULL)
                  OR (
                    lease_token = CAST(${suppliedToken} AS TEXT)
                    AND (
                      lease_until IS NULL
                      OR lease_until > floor(extract(epoch from clock_timestamp()) * 1000)::bigint
                    )
                  )
                )
              RETURNING *
            )
            SELECT updated.*,
              floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS __now_ms
            FROM updated
          `
        : await tx<CheckpointRow[]>`
            WITH updated AS MATERIALIZED (
              UPDATE bunqueue_jobs
              SET result = ${encoded},
                  version = version + 1
              WHERE namespace = ${ctx.config.namespace}
                AND id = ${String(id)}
                AND state = 'active'
                AND (
                  (lease_token IS NULL AND CAST(${suppliedToken} AS TEXT) IS NULL)
                  OR (
                    lease_token = CAST(${suppliedToken} AS TEXT)
                    AND (
                      lease_until IS NULL
                      OR lease_until > floor(extract(epoch from clock_timestamp()) * 1000)::bigint
                    )
                  )
                )
              RETURNING *
            )
            SELECT updated.*,
              floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS __now_ms
            FROM updated
          `;
    const row = rows[0];
    if (!row) return null;
    const decoded = decodePostgresJob(row);
    const now = Number(row.__now_ms);
    const eventId = await recordPostgresEvent(tx, ctx, {
      queue: row.queue,
      type: 'checkpoint',
      jobId: decoded.job.id,
      occurredAt: now,
      job: decoded.job,
      state: 'active',
    });
    return { row: decoded, eventId };
  });
}

export async function checkpointPostgresResult(
  ctx: PostgresContext,
  id: JobId,
  result: unknown,
  token?: string
): Promise<boolean> {
  return (await checkpointPostgresResultWithResult(ctx, id, result, token)) !== null;
}
