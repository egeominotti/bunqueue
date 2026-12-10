import type { TransactionSQL } from 'bun';
import { cronJobInput, type CronJob } from '../../../domain/types/cron';
import { createJob, generateJobId, type Job } from '../../../domain/types/job';
import { storageLog } from '../../../shared/logger';
import { admitPostgresJob } from './admission';
import {
  admitPostgresJobsBatchWithAdmissions,
  PostgresBatchAdmissionConflict,
} from './batchAdmission';
import { encodePostgresValue } from './codec';
import { databaseNow, type PostgresContext } from './context';
import {
  decodePostgresCron,
  followingPostgresCronRun,
  isFatalPostgresCronError,
  type PostgresCronRow,
} from './crons';
import { runPostgresTransactionWithRetry } from './transactionRetry';
import { hasActivePostgresWorker } from './workers';

const DEFAULT_CRON_CHUNK_SIZE = 100;
const DEFAULT_MAX_CRON_DRAIN = 1_000;
const ACTIVE_WORKER_TIMEOUT_MS = 30_000;

interface DuePostgresCronCursorRow {
  readonly name: string;
  readonly next_run: number | string | bigint;
}

function hasIntraBatchUniqueKeyCollision(jobs: readonly Job[]): boolean {
  const seen = new Set<string>();
  for (const job of jobs) {
    if (!job.uniqueKey) continue;
    const key = `${job.queue}\0${job.uniqueKey}`;
    if (seen.has(key)) return true;
    seen.add(key);
  }
  return false;
}

async function selectActiveWorkerQueues(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queues: string[],
  now: number
): Promise<Set<string>> {
  if (queues.length === 0) return new Set();
  const rows = await tx<{ queue: string }[]>`
    SELECT DISTINCT candidate.queue
    FROM unnest(${tx.array(queues, 'TEXT')}) AS candidate(queue)
    WHERE EXISTS (
      SELECT 1 FROM bunqueue_workers
      WHERE namespace = ${ctx.config.namespace}
        AND candidate.queue = ANY(queues)
        AND last_seen > ${now - ACTIVE_WORKER_TIMEOUT_MS}
    )
  `;
  return new Set(rows.map((row) => row.queue));
}

async function batchUpdatePostgresCrons(
  tx: TransactionSQL,
  ctx: PostgresContext,
  crons: readonly CronJob[],
  now: number
): Promise<void> {
  if (crons.length === 0) return;
  const cronNames = tx.array(
    crons.map((cron) => cron.name),
    'TEXT'
  );
  await tx`
    UPDATE bunqueue_crons AS cron
    SET payload = batch.payload,
        next_run = batch.next_run,
        executions = batch.executions,
        updated_at = ${now}
    FROM unnest(
      ${cronNames},
      ${tx.array(
        crons.map((cron) => encodePostgresValue(cron)),
        'BYTEA'
      )},
      ${tx.array(
        crons.map((cron) => cron.nextRun),
        'BIGINT'
      )},
      ${tx.array(
        crons.map((cron) => cron.executions),
        'INTEGER'
      )}
    ) AS batch(name, payload, next_run, executions)
    WHERE cron.namespace = ${ctx.config.namespace}
      AND cron.name = batch.name
      AND cron.name = ANY(${cronNames})
  `;
}

async function skipSinglePostgresCron(
  tx: TransactionSQL,
  ctx: PostgresContext,
  cron: CronJob,
  now: number
): Promise<void> {
  cron.nextRun = followingPostgresCronRun(cron, now);
  await tx`
    UPDATE bunqueue_crons
    SET payload = ${encodePostgresValue(cron)}, next_run = ${cron.nextRun}, updated_at = ${now}
    WHERE namespace = ${ctx.config.namespace} AND name = ${cron.name}
  `;
}

async function fireSinglePostgresCron(
  tx: TransactionSQL,
  ctx: PostgresContext,
  cron: CronJob,
  now: number
): Promise<boolean> {
  const admitted = await admitPostgresJob(
    tx,
    ctx,
    createJob(generateJobId(), cron.queue, cronJobInput(cron), now),
    { linkParent: false }
  );
  if (!admitted.inserted && cron.preventOverlap) {
    await skipSinglePostgresCron(tx, ctx, cron, now);
    return false;
  }
  cron.executions++;
  cron.nextRun = followingPostgresCronRun(cron, now);
  await tx`
    UPDATE bunqueue_crons
    SET payload = ${encodePostgresValue(cron)}, next_run = ${cron.nextRun},
        executions = ${cron.executions}, updated_at = ${now}
    WHERE namespace = ${ctx.config.namespace} AND name = ${cron.name}
  `;
  return true;
}

async function processCronNamesSerially(
  ctx: PostgresContext,
  names: readonly string[]
): Promise<number> {
  let fired = 0;
  for (const name of names) {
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
          await skipSinglePostgresCron(tx, ctx, cron, txNow);
          return false;
        }
        return await fireSinglePostgresCron(tx, ctx, cron, txNow);
      });
      if (didFire) fired++;
    } catch (error) {
      if (isFatalPostgresCronError(error)) throw error;
      storageLog.error('PostgreSQL cron execution failed', {
        name,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }
  return fired;
}

async function runPostgresCronChunkBatch(ctx: PostgresContext, names: string[]): Promise<number> {
  return await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const txNow = await databaseNow(tx);
    const rows = await tx<PostgresCronRow[]>`
      SELECT name, payload, next_run, executions, max_limit
      FROM bunqueue_crons
      WHERE namespace = ${ctx.config.namespace}
        AND name = ANY(${tx.array(names, 'TEXT')})
        AND next_run > 0 AND next_run <= ${txNow}
        AND (max_limit IS NULL OR executions < max_limit)
      ORDER BY name ASC
      FOR UPDATE SKIP LOCKED
    `;
    if (rows.length === 0) return 0;

    const decoded = rows.map(decodePostgresCron);
    const workerQueues = [
      ...new Set(decoded.filter((cron) => cron.skipIfNoWorker).map((cron) => cron.queue)),
    ];
    const activeQueues = await selectActiveWorkerQueues(tx, ctx, workerQueues, txNow);

    const jobsToAdmit: Job[] = [];
    const updatedCrons: CronJob[] = [];
    for (const cron of decoded) {
      if (cron.skipIfNoWorker && !activeQueues.has(cron.queue)) {
        cron.nextRun = followingPostgresCronRun(cron, txNow);
        updatedCrons.push(cron);
        continue;
      }
      jobsToAdmit.push(createJob(generateJobId(), cron.queue, cronJobInput(cron), txNow));
      cron.executions++;
      cron.nextRun = followingPostgresCronRun(cron, txNow);
      updatedCrons.push(cron);
    }

    if (jobsToAdmit.length > 0) {
      if (hasIntraBatchUniqueKeyCollision(jobsToAdmit)) {
        throw new PostgresBatchAdmissionConflict();
      }
      await admitPostgresJobsBatchWithAdmissions(tx, ctx, jobsToAdmit);
    }
    await batchUpdatePostgresCrons(tx, ctx, updatedCrons, txNow);
    return jobsToAdmit.length;
  });
}

async function selectDuePostgresCronChunk(
  ctx: PostgresContext,
  cutoffNow: number,
  stepLimit: number,
  cursorNextRun: number | null,
  cursorName: string | null
): Promise<DuePostgresCronCursorRow[]> {
  if (cursorNextRun === null || cursorName === null) {
    return await ctx.sql<DuePostgresCronCursorRow[]>`
      SELECT name, next_run FROM bunqueue_crons
      WHERE namespace = ${ctx.config.namespace}
        AND next_run > 0 AND next_run <= ${cutoffNow}
        AND (max_limit IS NULL OR executions < max_limit)
      ORDER BY next_run ASC, name ASC
      LIMIT ${stepLimit}
    `;
  }
  return await ctx.sql<DuePostgresCronCursorRow[]>`
    SELECT name, next_run FROM bunqueue_crons
    WHERE namespace = ${ctx.config.namespace}
      AND next_run > 0 AND next_run <= ${cutoffNow}
      AND (max_limit IS NULL OR executions < max_limit)
      AND (
        next_run > ${cursorNextRun}
        OR (next_run = ${cursorNextRun} AND name > ${cursorName})
      )
    ORDER BY next_run ASC, name ASC
    LIMIT ${stepLimit}
  `;
}

/** Drain due crons in bounded batched chunks with automatic per-cron rollback fallback. */
export async function drainDuePostgresCrons(ctx: PostgresContext, limit?: number): Promise<number> {
  if (limit !== undefined && (!Number.isFinite(limit) || limit <= 0)) return 0;
  const maxDrain = limit === undefined ? DEFAULT_MAX_CRON_DRAIN : Math.floor(limit);
  if (maxDrain <= 0) return 0;
  const chunkSize = Math.min(maxDrain, DEFAULT_CRON_CHUNK_SIZE);
  const cutoffNow = await databaseNow(ctx.sql);

  let fired = 0;
  let drained = 0;
  let cursorNextRun: number | null = null;
  let cursorName: string | null = null;

  while (drained < maxDrain) {
    const stepLimit = Math.min(chunkSize, maxDrain - drained);
    const due = await selectDuePostgresCronChunk(
      ctx,
      cutoffNow,
      stepLimit,
      cursorNextRun,
      cursorName
    );
    if (due.length === 0) break;

    const last = due[due.length - 1];
    cursorNextRun = Number(last.next_run);
    cursorName = last.name;
    drained += due.length;

    const names = due.map((row) => row.name);
    if (names.length === 1) {
      fired += await processCronNamesSerially(ctx, names);
    } else {
      try {
        fired += await runPostgresCronChunkBatch(ctx, names);
      } catch (error) {
        if (isFatalPostgresCronError(error)) throw error;
        fired += await processCronNamesSerially(ctx, names);
      }
    }

    if (due.length < stepLimit) break;
  }
  return fired;
}
