import type { JobId } from '../../../domain/types/job';
import type { JobLogEntry } from '../../../domain/types/worker';
import type { PostgresContext } from './context';
import { isRetryablePostgresTransactionError, sleepBeforeRetry } from './transactionRetry';

const MAX_LOG_ATTEMPTS = 2;

async function runSingleStatementWithRetry<T>(operation: () => Promise<T>): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await operation();
    } catch (error) {
      if (attempt >= MAX_LOG_ATTEMPTS || !isRetryablePostgresTransactionError(error)) {
        throw error;
      }
      const base = 10 * 2 ** (attempt - 1);
      await sleepBeforeRetry(base + Math.floor(Math.random() * base));
    }
  }
}

function normalizeMaxLogs(maxLogs: number): number | null {
  if (Number.isNaN(maxLogs)) return 100;
  if (maxLogs === Infinity) return null;
  if (maxLogs <= 0) return 0;
  return Math.floor(maxLogs);
}

/** Single autocommit RTT via linearizable PL/pgSQL helper: lock -> clock -> insert -> cap-prune. */
export async function addPostgresJobLog(
  ctx: PostgresContext,
  id: JobId,
  message: string,
  level: JobLogEntry['level'],
  maxLogs = 100
): Promise<boolean> {
  const ns = ctx.config.namespace;
  const targetId = String(id);
  const limit = normalizeMaxLogs(maxLogs);
  return await runSingleStatementWithRetry(async () => {
    const [row] = await ctx.sql<Array<{ added: boolean }>>`
      SELECT bunqueue_add_job_log(${ns}, ${targetId}, ${level}, ${message}, ${limit}) AS added
    `;
    return Boolean(row?.added);
  });
}

export async function getPostgresJobLogs(ctx: PostgresContext, id: JobId): Promise<JobLogEntry[]> {
  const rows = await ctx.sql<
    Array<{
      timestamp: number | string | bigint;
      level: JobLogEntry['level'];
      message: string;
    }>
  >`
    SELECT timestamp, level, message
    FROM bunqueue_job_logs
    WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(id)}
    ORDER BY id
  `;
  return rows.map((row) => ({
    timestamp: Number(row.timestamp),
    level: row.level,
    message: row.message,
  }));
}

/** Single autocommit RTT via linearizable PL/pgSQL helper: lock job -> prune or clear job logs. */
export async function clearPostgresJobLogs(
  ctx: PostgresContext,
  id: JobId,
  keepLogs?: number
): Promise<void> {
  if (keepLogs === Infinity) return;
  const ns = ctx.config.namespace;
  const targetId = String(id);
  const keep =
    keepLogs === undefined || Number.isNaN(keepLogs) || keepLogs <= 0 ? null : Math.floor(keepLogs);
  await runSingleStatementWithRetry(async () => {
    await ctx.sql`SELECT bunqueue_clear_job_logs(${ns}, ${targetId}, ${keep})`;
  });
}
