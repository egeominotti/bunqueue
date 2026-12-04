import type { TransactionSQL } from 'bun';
import {
  createCronJob,
  cronJobInput,
  type CronJob,
  type CronJobInput,
} from '../../../domain/types/cron';
import { createJob, generateJobId } from '../../../domain/types/job';
import { expandCronShortcut, getNextCronRun, getNextIntervalRun } from '../../scheduler/cronParser';
import { assertPersistedCronSupported } from '../../scheduler/cron/persisted';
import { assertValidCronInput } from '../../scheduler/cron/validation';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { admitPostgresJob } from './admission';
import { decodePostgresValue, encodePostgresValue } from './codec';
import { databaseNow, type PostgresContext, type PostgresReadSql } from './context';
import { hasActivePostgresWorker } from './workers';
import { postgresBrokerStaleMs } from './brokerSessions';
import { runPostgresTransactionWithRetry } from './transactionRetry';
import { storageLog } from '../../../shared/logger';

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
}

function nextRun(input: CronJobInput, now: number): number {
  if (input.schedule) {
    return getNextCronRun(expandCronShortcut(input.schedule), now, input.timezone);
  }
  return getNextIntervalRun(input.repeatEvery as number, now);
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
    const cron = createCronJob(
      input,
      input.immediately && !existing[0] ? now : nextRun(input, now)
    );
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

function followingRun(cron: CronJob, now: number): number {
  if (cron.schedule) {
    return getNextCronRun(expandCronShortcut(cron.schedule), now, cron.timezone ?? undefined);
  }
  const interval = cron.repeatEvery as number;
  const scheduled = getNextIntervalRun(interval, cron.nextRun);
  return scheduled <= now ? getNextIntervalRun(interval, now) : scheduled;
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
      if (!cron.skipMissedOnRestart && !cron.skipIfNoWorker) continue;
      cron.nextRun = cron.schedule
        ? getNextCronRun(expandCronShortcut(cron.schedule), now, cron.timezone ?? undefined)
        : getNextIntervalRun(cron.repeatEvery as number, now);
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

async function fireCron(
  tx: TransactionSQL,
  ctx: PostgresContext,
  row: PostgresCronRow,
  now: number
): Promise<boolean> {
  const cron = decodePostgresCron(row);
  const admitted = await admitPostgresJob(
    tx,
    ctx,
    createJob(generateJobId(), cron.queue, cronJobInput(cron), now),
    { linkParent: false }
  );
  if (!admitted.inserted && cron.preventOverlap) {
    await skipCron(tx, ctx, cron, now);
    return false;
  }
  cron.executions++;
  cron.nextRun = followingRun(cron, now);
  await tx`
    UPDATE bunqueue_crons
    SET payload = ${encodePostgresValue(cron)}, next_run = ${cron.nextRun},
        executions = ${cron.executions}, updated_at = ${now}
    WHERE namespace = ${ctx.config.namespace} AND name = ${cron.name}
  `;
  return true;
}

async function skipCron(
  tx: TransactionSQL,
  ctx: PostgresContext,
  cron: CronJob,
  now: number
): Promise<void> {
  cron.nextRun = followingRun(cron, now);
  await tx`
    UPDATE bunqueue_crons
    SET payload = ${encodePostgresValue(cron)}, next_run = ${cron.nextRun}, updated_at = ${now}
    WHERE namespace = ${ctx.config.namespace} AND name = ${cron.name}
  `;
}

/** Advance and enqueue each due cron once in its own retryable transaction. */
export async function processPostgresCrons(ctx: PostgresContext, limit = 100): Promise<number> {
  const now = await databaseNow(ctx.sql);
  const due = await ctx.sql<{ name: string }[]>`
    SELECT name FROM bunqueue_crons
    WHERE namespace = ${ctx.config.namespace}
      AND next_run > 0 AND next_run <= ${now}
      AND (max_limit IS NULL OR executions < max_limit)
    ORDER BY next_run, name
    LIMIT ${Math.max(1, limit)}
  `;
  let fired = 0;
  for (const { name } of due) {
    try {
      const didFire = await runPostgresTransactionWithRetry(ctx, async (tx) => {
        const txNow = await databaseNow(tx);
        const [row] = await tx<PostgresCronRow[]>`
          SELECT name, payload, next_run, executions, max_limit
          FROM bunqueue_crons
          WHERE namespace = ${ctx.config.namespace} AND name = ${name}
            AND next_run > 0 AND next_run <= ${txNow}
            AND (max_limit IS NULL OR executions < max_limit)
          FOR UPDATE SKIP LOCKED
        `;
        if (!row) return false;
        const cron = decodePostgresCron(row);
        if (cron.skipIfNoWorker && !(await hasActivePostgresWorker(tx, ctx, cron.queue, txNow))) {
          await skipCron(tx, ctx, cron, txNow);
          return false;
        }
        return await fireCron(tx, ctx, row, txNow);
      });
      if (didFire) fired++;
    } catch (error) {
      storageLog.error('PostgreSQL cron execution failed', {
        name,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }
  return fired;
}
