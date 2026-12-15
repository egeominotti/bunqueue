import {
  assertValidCronWindow,
  createCronJob,
  type CronJob,
  type CronJobInput,
} from '../../../domain/types/cron';
import { expandCronShortcut, getNextCronRun, getNextIntervalRun } from '../../scheduler/cronParser';
import { assertPersistedCronSupported } from '../../scheduler/cron/persisted';
import { assertValidCronInput } from '../../scheduler/cron/validation';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { postgresBrokerStaleMs } from './brokerSessions';
import { decodePostgresValue, encodePostgresValue } from './codec';
import { databaseNow, type PostgresContext, type PostgresReadSql } from './context';
import { drainDuePostgresCrons } from './cronBatch';
import {
  isPostgresStartupAbortedError,
  isRetryablePostgresStartupConnectionError,
} from './startupRetry';
import { postgresErrorSqlState } from './transactionRetry';

const FATAL_CRON_SQLSTATE_PREFIXES = ['08', '28', '3D', '3F', '53', '57P', '58', 'XX'] as const;
const FATAL_CRON_CODE_PREFIXES = [
  'ERR_POSTGRES_CONNECTION',
  'ERR_POSTGRES_AUTHENTICATION',
  'ERR_POSTGRES_TLS',
] as const;
const CLOSED_CONNECTION_RE = /\b(connection|pool|client)\b.*\bclosed\b/i;

/** True for connection/pool/auth/shutdown failures that must abort cron draining immediately. */
export function isFatalPostgresCronError(error: unknown, depth = 0): boolean {
  if (depth > 4) return false;
  if (isPostgresStartupAbortedError(error) || isRetryablePostgresStartupConnectionError(error)) {
    return true;
  }
  const sqlState = postgresErrorSqlState(error);
  if (
    sqlState !== null &&
    (sqlState === '25006' || FATAL_CRON_SQLSTATE_PREFIXES.some((p) => sqlState.startsWith(p)))
  ) {
    return true;
  }
  if (typeof error !== 'object' || error === null) return false;
  const record = error as Record<string, unknown>;
  for (const field of ['code', 'errno']) {
    const value = record[field];
    if (
      typeof value === 'string' &&
      FATAL_CRON_CODE_PREFIXES.some((prefix) => value.startsWith(prefix))
    ) {
      return true;
    }
  }
  if (typeof record.message === 'string' && CLOSED_CONNECTION_RE.test(record.message)) return true;
  return (
    record.cause !== undefined &&
    record.cause !== error &&
    isFatalPostgresCronError(record.cause, depth + 1)
  );
}

export interface PostgresCronRow {
  name: string;
  payload: Uint8Array;
  next_run: number | string | bigint;
  executions: number;
  max_limit: number | null;
}

export function decodePostgresCron(row: PostgresCronRow): CronJob {
  const cron = decodePostgresValue<CronJob | null>(row.payload, null, `postgresCron:${row.name}`);
  if (!cron) throw new Error(`Corrupt PostgreSQL cron payload for ${row.name}`);
  cron.nextRun = Number(row.next_run);
  cron.executions = row.executions;
  assertPersistedCronSupported(cron);
  return cron;
}

function validateInput(input: CronJobInput): void {
  assertValidCronInput(input);
  assertValidCronWindow(input);
}

function clampWindow(candidate: number, endDate: number | null | undefined): number {
  if (!Number.isFinite(candidate) || candidate <= 0) return 0;
  if (endDate != null && candidate > endDate) return 0;
  return candidate;
}

function nextRun(input: CronJobInput, now: number, hasExisting: boolean): number {
  if (input.endDate != null && now > input.endDate) return 0;
  if (input.startDate != null && input.endDate != null && input.startDate > input.endDate) return 0;
  const futureStart = input.startDate != null && input.startDate > now ? input.startDate : null;
  let candidate: number;
  if (input.immediately && !hasExisting) {
    candidate = futureStart ?? now;
  } else if (input.schedule) {
    const from = futureStart !== null ? futureStart - 1 : now;
    candidate = getNextCronRun(expandCronShortcut(input.schedule), from, input.timezone);
  } else {
    candidate =
      futureStart !== null ? futureStart : getNextIntervalRun(input.repeatEvery as number, now);
  }
  return clampWindow(candidate, input.endDate);
}

export async function upsertPostgresCron(
  ctx: PostgresContext,
  input: CronJobInput
): Promise<CronJob> {
  validateInput(input);
  return await ctx.sql.begin(async (tx) => {
    const existing = await tx<PostgresCronRow[]>`
      SELECT name, payload, next_run, executions, max_limit
      FROM bunqueue_crons
      WHERE namespace = ${ctx.config.namespace} AND name = ${input.name}
      FOR UPDATE
    `;
    const now = await databaseNow(tx);
    const cron = createCronJob(input, nextRun(input, now, Boolean(existing[0])));
    cron.executions = existing[0]?.executions ?? 0;
    await tx`
      INSERT INTO bunqueue_crons
        (namespace, name, payload, next_run, executions, max_limit, updated_at)
      VALUES
        (${ctx.config.namespace}, ${cron.name}, ${encodePostgresValue(cron)}, ${cron.nextRun},
         ${cron.executions}, ${cron.maxLimit}, ${now})
      ON CONFLICT (namespace, name) DO UPDATE SET
        payload = excluded.payload,
        next_run = excluded.next_run,
        executions = excluded.executions,
        max_limit = excluded.max_limit,
        updated_at = excluded.updated_at
    `;
    return cron;
  });
}

export async function getPostgresCron(
  ctx: PostgresContext,
  name: string
): Promise<CronJob | undefined> {
  const rows = await ctx.sql<PostgresCronRow[]>`
    SELECT name, payload, next_run, executions, max_limit
    FROM bunqueue_crons
    WHERE namespace = ${ctx.config.namespace} AND name = ${name}
  `;
  return rows[0] ? decodePostgresCron(rows[0]) : undefined;
}

export async function listPostgresCrons(
  ctx: PostgresContext,
  sql: PostgresReadSql = ctx.sql
): Promise<CronJob[]> {
  const rows = await sql<PostgresCronRow[]>`
    SELECT name, payload, next_run, executions, max_limit
    FROM bunqueue_crons
    WHERE namespace = ${ctx.config.namespace}
    ORDER BY name
  `;
  return rows.map(decodePostgresCron);
}

export async function removePostgresCron(ctx: PostgresContext, name: string): Promise<boolean> {
  const rows = await ctx.sql<{ name: string }[]>`
    DELETE FROM bunqueue_crons
    WHERE namespace = ${ctx.config.namespace} AND name = ${name}
    RETURNING name
  `;
  return rows.length > 0;
}

export function followingPostgresCronRun(cron: CronJob, now: number): number {
  const start = cron.startDate ?? null;
  let candidate: number;
  if (cron.schedule) {
    const from = start !== null && now < start ? start - 1 : now;
    candidate = getNextCronRun(expandCronShortcut(cron.schedule), from, cron.timezone ?? undefined);
  } else {
    const interval = cron.repeatEvery as number;
    const scheduled = getNextIntervalRun(interval, cron.nextRun);
    candidate = scheduled <= now ? getNextIntervalRun(interval, now) : scheduled;
    if (start !== null && candidate < start) candidate = start;
  }
  return clampWindow(candidate, cron.endDate);
}

/** Recalculate missed rows only on the oldest live broker for this namespace. */
export async function reconcilePostgresCronsOnStartup(ctx: PostgresContext): Promise<number> {
  const lockName = postgresAdvisoryLockName('cron-startup', ctx.config.namespace);
  return await ctx.sql.begin(async (tx) => {
    await tx`
      SELECT pg_advisory_xact_lock(hashtextextended(${lockName}, 0))
    `;
    const now = await databaseNow(tx);
    const [leader] = await tx<{ elected: boolean }[]>`
      SELECT
        broker_id = ${ctx.config.brokerId}
          AND session_id IS NOT DISTINCT FROM ${ctx.config.brokerSessionId} AS elected
      FROM bunqueue_brokers
      WHERE namespace = ${ctx.config.namespace}
        AND heartbeat_at > ${now - postgresBrokerStaleMs(ctx)}
      ORDER BY started_at, broker_id, session_id NULLS FIRST
      LIMIT 1
    `;
    if (!leader?.elected) return 0;
    // Overdue unexhausted rows (including legacy/restart-reset next_run = 0) are advanced
    // to their next future slot; max_limit-exhausted crons are skipped.
    const rows = await tx<PostgresCronRow[]>`
      SELECT name, payload, next_run, executions, max_limit
      FROM bunqueue_crons
      WHERE namespace = ${ctx.config.namespace}
        AND next_run < ${now}
        AND (max_limit IS NULL OR executions < max_limit)
      ORDER BY next_run, name
      FOR UPDATE
    `;
    let reconciled = 0;
    for (const row of rows) {
      const cron = decodePostgresCron(row);
      if (cron.endDate != null && now > cron.endDate) {
        if (cron.nextRun !== 0) {
          cron.nextRun = 0;
          await tx`
            UPDATE bunqueue_crons
            SET payload = ${encodePostgresValue(cron)}, next_run = 0, updated_at = ${now}
            WHERE namespace = ${ctx.config.namespace} AND name = ${cron.name}
          `;
          reconciled++;
        }
        continue;
      }
      if (!cron.skipMissedOnRestart && !cron.skipIfNoWorker) continue;
      const start = cron.startDate ?? null;
      const rawNext = cron.schedule
        ? getNextCronRun(
            expandCronShortcut(cron.schedule),
            start !== null && now < start ? start - 1 : now,
            cron.timezone ?? undefined
          )
        : start !== null && start > now
          ? start
          : getNextIntervalRun(cron.repeatEvery as number, now);
      cron.nextRun = clampWindow(rawNext, cron.endDate);
      await tx`
        UPDATE bunqueue_crons
        SET payload = ${encodePostgresValue(cron)}, next_run = ${cron.nextRun}, updated_at = ${now}
        WHERE namespace = ${ctx.config.namespace} AND name = ${cron.name}
      `;
      reconciled++;
    }
    return reconciled;
  });
}

/** Advance and enqueue due crons in bounded batched transactions with per-cron fallback. */
export async function processPostgresCrons(ctx: PostgresContext, limit?: number): Promise<number> {
  return await drainDuePostgresCrons(ctx, limit);
}
