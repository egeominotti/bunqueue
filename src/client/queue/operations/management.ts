/**
 * Queue Management Operations
 * remove, retry, clean, promote, updateProgress, logs
 */
import { getSharedManager } from '../../manager';
import type { TcpConnectionPool } from '../../tcpPool';
import { jobId } from '../../../domain/types/job';
import { assertFlowTcpOk } from '../../flowJobTypes';
import {
  assertLogAdded,
  assertLogsCleared,
  assertLogsFetched,
  assertProgressUpdated,
  assertPromoted,
  progressUpdate,
  requireDataUpdated,
} from '../commandArgs';
import { runInBackground, sendInBackground, type BackgroundReporting } from '../backgroundCommand';
import { assertCancelReply, removeJob } from '../../jobRemoval';

export { changeJobDelay, changeJobPriority, extendJobLock } from './jobSetters';

interface ManagementContext extends BackgroundReporting {
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
}

// ============ Remove Operations ============

/**
 * Remove a job (sync, fire-and-forget; use removeAsync to await the removal). The
 * cancellation is not awaited here; its failure is reported (backgroundCommand.ts).
 */
export function remove(ctx: ManagementContext, id: string): void {
  if (ctx.embedded) runInBackground(ctx, 'Cancel', getSharedManager().cancel(jobId(id)));
  else sendInBackground(ctx, { cmd: 'Cancel', id });
}

/**
 * Remove a job (async): resolves once a pending or completed job is removed, or when the
 * job does not exist; rejects when it exists but cannot be removed (active, failed).
 */
export async function removeAsync(ctx: ManagementContext, id: string): Promise<void> {
  if (ctx.embedded) {
    // Must await: cancel() does the removal inside an async write-lock, so without
    // the await the returned promise resolves before the job is actually removed
    // (and any cancel error is swallowed) — inconsistent with the TCP path below.
    await removeJob(true, null, id);
    return;
  }
  // A legacy refusal is settled by a state read on the same pool (src/client/jobRemoval.ts).
  const tcp = ctx.tcp!;
  await assertCancelReply(tcp, id, await tcp.send({ cmd: 'Cancel', id }));
}

// ============ Retry Operations ============

/** Retry a specific job — BullMQ contract: failed → waiting. */
export async function retryJob(ctx: ManagementContext, id: string): Promise<void> {
  if (ctx.embedded) {
    const mgr = getSharedManager();
    const state = await mgr.getJobState(jobId(id));
    if (state === 'failed') {
      const count = mgr.retryDlq(ctx.name, jobId(id));
      if (count === 0) throw new Error(`Job ${id} is failed but not present in DLQ`);
      return;
    }
    if (state === 'active') {
      const ok = await mgr.moveActiveToWait(jobId(id));
      if (!ok) throw new Error(`Failed to retry active job ${id}`);
      return;
    }
    if (state === 'waiting' || state === 'prioritized' || state === 'delayed') return;
    throw new Error(`Cannot retry job ${id} from state '${state}'`);
  }
  const res = await ctx.tcp!.send({ cmd: 'MoveToWait', id });
  if (res.ok !== true) {
    const err = typeof res.error === 'string' ? res.error : 'retry failed';
    throw new Error(err);
  }
}

/** Retry jobs matching criteria */
export async function retryJobs(
  ctx: ManagementContext,
  opts?: { state?: 'failed' | 'completed'; count?: number; timestamp?: number }
): Promise<void> {
  const state = opts?.state ?? 'failed';
  if (ctx.embedded) {
    const manager = getSharedManager();
    if (state === 'completed') {
      manager.retryCompleted(ctx.name, undefined, {
        limit: opts?.count,
        timestamp: opts?.timestamp,
      });
    } else if (opts?.timestamp !== undefined) {
      manager.retryDlqByFilter(ctx.name, {
        olderThan: opts.timestamp,
        limit: opts.count,
      });
    } else {
      manager.retryDlq(ctx.name, undefined, opts?.count);
    }
    return;
  }

  if (state === 'completed') {
    const res = await ctx.tcp!.send({
      cmd: 'RetryCompleted',
      queue: ctx.name,
      count: opts?.count,
      timestamp: opts?.timestamp,
    });
    assertFlowTcpOk(res, 'RetryCompleted');
  } else {
    const filter =
      opts?.timestamp === undefined ? undefined : { olderThan: opts.timestamp, limit: opts.count };
    const res = await ctx.tcp!.send({
      cmd: 'RetryDlq',
      queue: ctx.name,
      count: opts?.count,
      filter,
    });
    assertFlowTcpOk(res, 'RetryDlq');
  }
}

// ============ Clean Operations ============

/** Clean old jobs (sync) */
export function clean(
  ctx: ManagementContext,
  grace: number,
  limit: number,
  type?: 'completed' | 'wait' | 'active' | 'paused' | 'delayed' | 'failed'
): string[] {
  if (!ctx.embedded) return [];
  return getSharedManager().clean(ctx.name, grace, type, limit);
}

/** Clean old jobs (async) */
export async function cleanAsync(
  ctx: ManagementContext,
  grace: number,
  limit: number,
  type?: 'completed' | 'wait' | 'active' | 'paused' | 'delayed' | 'failed'
): Promise<string[]> {
  if (ctx.embedded) return clean(ctx, grace, limit, type);

  const response = await ctx.tcp!.send({
    cmd: 'Clean',
    queue: ctx.name,
    grace,
    limit,
    // Handler reads `state`; sending `type` made the state filter a no-op.
    state: type,
  });

  assertFlowTcpOk(response, 'Clean');
  return (response.ids ?? []) as string[];
}

// ============ Promote Operations ============

/** Promote delayed jobs to waiting */
export async function promoteJobs(
  ctx: ManagementContext,
  opts?: { count?: number }
): Promise<number> {
  if (ctx.embedded) {
    return getSharedManager().promoteJobs(ctx.name, opts?.count);
  }

  const response = await ctx.tcp!.send({
    cmd: 'PromoteJobs',
    queue: ctx.name,
    count: opts?.count,
  });

  assertFlowTcpOk(response, 'PromoteJobs');
  // Handler returns `count`; reading `promoted` always yielded 0.
  return (response.count ?? 0) as number;
}

/** Promote a single job */
export async function promoteJob(ctx: ManagementContext, id: string): Promise<void> {
  // A job that is not delayed stays as it is in both modes; other rejections throw.
  if (ctx.embedded) {
    await getSharedManager().promote(jobId(id));
    return;
  }
  assertPromoted(await ctx.tcp!.send({ cmd: 'Promote', id }));
}

// ============ Progress Operations ============

/** Update job progress */
export async function updateJobProgress(
  ctx: ManagementContext,
  id: string,
  progress: number | object
): Promise<void> {
  // The job-object mapping: an object is 0 plus its JSON; NaN or a non-number throws.
  const update = progressUpdate(progress);
  if (ctx.embedded) {
    await getSharedManager().updateProgress(jobId(id), update.progress, update.message);
    return;
  }
  assertProgressUpdated(await ctx.tcp!.send({ cmd: 'Progress', id, ...update }));
}

// ============ Log Operations ============

/** Get job logs */
export async function getJobLogs(
  ctx: ManagementContext,
  id: string,
  start = 0,
  end = -1,
  asc = true
): Promise<{ logs: string[]; count: number }> {
  if (ctx.embedded) {
    const all = getSharedManager().getLogs(jobId(id));
    const ordered = asc ? all : [...all].reverse();
    const sliceStart = Math.max(0, start);
    const sliceEnd = end < 0 ? undefined : end + 1;
    const logStrings = ordered.slice(sliceStart, sliceEnd).map((l) => `[${l.level}] ${l.message}`);
    return { logs: logStrings, count: all.length };
  }

  const response = await ctx.tcp!.send({
    cmd: 'GetLogs',
    id,
    start,
    end,
    ...(asc ? {} : { asc: false }),
  });
  assertLogsFetched(response);

  // Server returns { ok: true, data: { logs, count } }
  const data = (
    response as { data?: { logs?: Array<{ message: string; level: string }>; count?: number } }
  ).data;
  const logs = data?.logs ?? [];
  const logStrings = logs.map((l) => `[${l.level}] ${l.message}`);
  return { logs: logStrings, count: data?.count ?? logs.length };
}

/** Add a log entry to a job */
export async function addJobLog(
  ctx: ManagementContext,
  id: string,
  logRow: string,
  keepLogs?: number
): Promise<number> {
  if (ctx.embedded) {
    const success = getSharedManager().addLog(jobId(id), logRow, 'info', keepLogs);
    return success ? 1 : 0;
  }

  const response = await ctx.tcp!.send({
    cmd: 'AddLog',
    id,
    message: logRow,
    ...(keepLogs === undefined ? {} : { keepLogs }),
  });
  return assertLogAdded(response) ? 1 : 0;
}

/** Clear job logs */
export async function clearJobLogs(
  ctx: ManagementContext,
  id: string,
  keepLogs?: number
): Promise<void> {
  if (ctx.embedded) {
    getSharedManager().clearLogs(jobId(id), keepLogs);
    return;
  }
  assertLogsCleared(await ctx.tcp!.send({ cmd: 'ClearLogs', id, keepLogs }));
}

// ============ Data Update Operations ============

/** Update job data */
export async function updateJobData(
  ctx: ManagementContext,
  id: string,
  data: unknown
): Promise<void> {
  if (ctx.embedded) {
    requireDataUpdated(await getSharedManager().updateJobData(jobId(id), data));
    return;
  }
  assertFlowTcpOk(await ctx.tcp!.send({ cmd: 'Update', id, data }), 'Update');
}
