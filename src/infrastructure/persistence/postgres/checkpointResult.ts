/** Single fenced SQL checkpoint update on `bunqueue_jobs.result` + HA journal notification. */

import type { JobId } from '../../../domain/types/job';
import { decodePostgresJob, encodePostgresValue } from './codec';
import { databaseNow, recordPostgresEvent, type PostgresContext } from './context';
import type { PostgresJobRow } from './types';

/**
 * Persist an incremental checkpoint value onto an active PostgreSQL job and record an
 * internal `'checkpoint'` journal event so peer HA brokers refresh their snapshot without
 * emitting spurious client events.
 *
 * Fencing contract:
 * - Active rows holding a `lease_token` require an exact token match and an unexpired `lease_until`.
 * - Active rows without a `lease_token` require `token === undefined`.
 * - Non-active rows (`waiting`, `delayed`, `completed`, `failed`, missing) return `false`.
 */
export async function checkpointPostgresResult(
  ctx: PostgresContext,
  id: JobId,
  result: unknown,
  token?: string
): Promise<boolean> {
  const suppliedToken = token ?? null;
  const encoded = result === undefined ? null : encodePostgresValue(result);
  return await ctx.sql.begin(async (tx) => {
    const rows =
      encoded === null
        ? await tx<PostgresJobRow[]>`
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
          `
        : await tx<PostgresJobRow[]>`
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
          `;
    const row = rows[0];
    if (!row) return false;
    const decoded = decodePostgresJob(row);
    const now = await databaseNow(tx);
    await recordPostgresEvent(tx, ctx, {
      queue: row.queue,
      type: 'checkpoint',
      jobId: decoded.job.id,
      occurredAt: now,
      job: decoded.job,
      state: 'active',
    });
    return true;
  });
}
