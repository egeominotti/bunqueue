/**
 * Job Move Operations (BullMQ v5 compatible)
 */

import { assertTcpOk } from '../flowJobTypes';
import { getSharedManager } from '../manager';
import type { TcpConnectionPool } from '../tcpPool';
import type { MoveToDelayedOpts, RetryJobOpts } from '../types/job';
import { jobId } from '../../domain/types/job';
import { buildFailCommand, failEmbeddedArgs } from './failWire';
import { buildMoveToDelayedWireOpts, buildRetryWireOpts } from './jobMetadata';
import { delayUntil, moveToWaitResult, moveToWaitingChildrenResult } from './commandArgs';

interface JobMoveContext {
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
  getJobState: (
    id: string
  ) => Promise<
    | 'waiting'
    | 'prioritized'
    | 'delayed'
    | 'active'
    | 'completed'
    | 'failed'
    | 'waiting-children'
    | 'unknown'
  >;
  getJobDependencies: (
    id: string
  ) => Promise<{ processed: Record<string, unknown>; unprocessed: string[] }>;
}

function responseError(response: Record<string, unknown>, fallback: string): Error {
  return new Error(typeof response.error === 'string' ? response.error : fallback);
}

/** Move job to completed state */
export async function moveJobToCompleted(
  ctx: JobMoveContext,
  id: string,
  returnValue: unknown,
  token?: string
): Promise<unknown> {
  if (ctx.embedded) {
    await getSharedManager().ack(jobId(id), returnValue, token);
    return null;
  }
  const response = await ctx.tcp!.send({
    cmd: 'ACK',
    id,
    result: returnValue,
    ...(token === undefined ? {} : { token }),
  });
  if (response.ok !== true) throw responseError(response, 'Failed to complete job');
  return null;
}

/** Move job to failed state */
export async function moveJobToFailed(
  ctx: JobMoveContext,
  id: string,
  error: Error,
  token?: string
): Promise<void> {
  // Mirror the worker failure path: persist the stacktrace (#74) and honour
  // UnrecoverableError so a job explicitly failed via the Queue reflection API
  // is not silently retried and does not lose its stack. Previously both were
  // dropped on this path (same silent-loss class as #111).
  if (ctx.embedded) {
    await getSharedManager().fail(jobId(id), ...failEmbeddedArgs(error, token));
  } else {
    const response = await ctx.tcp!.send(buildFailCommand(id, error, token));
    if (response.ok !== true) throw responseError(response, 'Failed to fail job');
  }
}

/** Move job back to waiting state */
export async function moveJobToWait(
  ctx: JobMoveContext,
  id: string,
  token?: string
): Promise<boolean> {
  if (ctx.embedded) {
    const manager = getSharedManager();
    const state = await ctx.getJobState(id);

    if (state === 'failed') {
      // Job is in DLQ - use retryDlq to move back to waiting
      const job = await manager.getJob(jobId(id));
      if (!job) return false;
      const count = manager.retryDlq(job.queue, jobId(id));
      return count > 0;
    }

    if (state === 'active') {
      // Job is being processed - move back to queue
      return manager.moveActiveToWait(jobId(id), token);
    }

    if (state === 'delayed') {
      // Delayed job - promote to waiting
      return manager.promote(jobId(id));
    }

    if (state === 'waiting' || state === 'prioritized') {
      // Already in queue (waiting or prioritized)
      return true;
    }

    return false;
  }

  const response = await ctx.tcp!.send({
    cmd: 'MoveToWait',
    id,
    ...(token === undefined ? {} : { token }),
  });
  return moveToWaitResult(response);
}

/** Move job to delayed state */
export async function moveJobToDelayed(
  ctx: Pick<JobMoveContext, 'name' | 'embedded' | 'tcp' | 'getJobState'>,
  id: string,
  timestamp: number,
  token?: string,
  opts?: MoveToDelayedOpts
): Promise<void> {
  // A NaN timestamp used to become a NaN delay: a job that never came due.
  const delay = delayUntil(timestamp);
  const wireOpts = buildMoveToDelayedWireOpts(opts);
  if (ctx.embedded) {
    const manager = getSharedManager();
    const state = await ctx.getJobState(id);

    if (state === 'failed') {
      // Job is in DLQ - retry it first, then set delay
      const job = await manager.getJob(jobId(id));
      if (!job) return;
      const count = manager.retryDlq(job.queue, jobId(id));
      if (count > 0 && (delay > 0 || wireOpts !== undefined)) {
        await manager.changeDelay(jobId(id), delay, token, wireOpts);
      }
    } else if (state === 'waiting' || state === 'prioritized' || state === 'delayed') {
      // Job is in queue - update its runAt directly
      await manager.changeDelay(jobId(id), delay, token, wireOpts);
    } else {
      // Active or other state - use existing changeDelay (handles processing)
      await manager.changeDelay(jobId(id), delay, token, wireOpts);
    }
  } else {
    // The public API takes an ABSOLUTE timestamp, but the server works in relative
    // delay (runAt = now + delay) and both MoveToDelayedCommand and
    // handleMoveToDelayed read the wire field `delay`. Sending `timestamp` left
    // `delay` undefined server-side → runAt = now + undefined = NaN (an active job
    // was re-queued as `waiting` with the delay dropped) or a silent no-op (a
    // waiting job). The relative delay computed above is the wire field.
    const response = await ctx.tcp!.send({
      cmd: 'MoveToDelayed',
      id,
      delay,
      ...(token === undefined ? {} : { token }),
      ...wireOpts,
    });
    // Surface server-side failures instead of silently ignoring the response
    // (e.g. the job was completed/removed before the command arrived).
    assertTcpOk(response, 'MoveToDelayed');
  }
}

/** Move job to waiting-children state */
export async function moveJobToWaitingChildren(
  ctx: JobMoveContext,
  id: string,
  token?: string,
  opts?: { child?: { id: string; queue: string } }
): Promise<boolean> {
  if (ctx.embedded) {
    const manager = getSharedManager();
    return manager.moveToWaitingChildren(jobId(id), token, opts);
  }
  if (!ctx.tcp) return false;
  const response = await ctx.tcp.send({
    cmd: 'MoveToWaitingChildren',
    id,
    ...(token === undefined ? {} : { token }),
    ...(opts?.child ? { child: opts.child } : {}),
  });
  return moveToWaitingChildrenResult(response);
}

/** Retry a specific job (failed or completed) with optional BullMQ v6 `RetryJobOpts`. */
export async function executeRetryJob(
  ctx: { name: string; embedded: boolean; tcp: TcpConnectionPool | null },
  id: string,
  state?: 'completed' | 'failed',
  opts?: RetryJobOpts
): Promise<void> {
  const wireOpts = buildRetryWireOpts(opts);
  if (ctx.embedded) {
    const mgr = getSharedManager();
    const current = await mgr.getJobState(jobId(id));
    if (current === 'failed') {
      if (state === 'completed') throw new Error(`Cannot retry job ${id} from state 'failed'`);
      const count = mgr.retryDlq(ctx.name, jobId(id), undefined, wireOpts);
      if (count === 0) throw new Error(`Job ${id} is failed but not present in DLQ`);
      return;
    }
    if (current === 'completed' && state === 'completed') {
      const count = mgr.retryCompleted(ctx.name, jobId(id), wireOpts);
      if (count === 0) throw new Error(`Completed job ${id} cannot be retried`);
      return;
    }
    if (current === 'active') {
      const ok = await mgr.moveActiveToWait(jobId(id));
      if (!ok) throw new Error(`Failed to retry active job ${id}`);
      return;
    }
    if (current === 'waiting' || current === 'prioritized' || current === 'delayed') return;
    throw new Error(`Cannot retry job ${id} from state '${current}'`);
  }
  const res = await ctx.tcp!.send({
    cmd: 'MoveToWait',
    id,
    ...(state !== undefined ? { state } : {}),
    ...wireOpts,
  });
  if (res.ok !== true) {
    throw new Error(typeof res.error === 'string' ? res.error : 'retry failed');
  }
}
