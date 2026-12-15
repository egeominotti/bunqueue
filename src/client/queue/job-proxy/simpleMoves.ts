import { jobId } from '../../../domain/types/job';
import type { MoveToDelayedOpts } from '../../types/job';
import { assertFlowTcpOk } from '../../flowJobTypes';
import { getSharedManager } from '../../manager';
import * as args from '../commandArgs';
import { buildFailCommand, failEmbeddedArgs } from '../failWire';
import { buildMoveToDelayedWireOpts } from '../jobMetadata';
import type { SimpleJobContext } from '../types/job';

export async function simpleMoveToCompleted(
  ctx: SimpleJobContext,
  id: string,
  returnValue: unknown,
  token?: string
): Promise<null> {
  if (ctx.embedded) {
    await getSharedManager().ack(jobId(id), returnValue, token);
    return null;
  }
  if (ctx.tcp) {
    const res = await ctx.tcp.send({
      cmd: 'ACK',
      id,
      result: returnValue,
      ...(token === undefined ? {} : { token }),
    });
    if (res.ok !== true) throw new Error(typeof res.error === 'string' ? res.error : 'ACK failed');
  }
  return null;
}

export async function simpleMoveToFailed(
  ctx: SimpleJobContext,
  id: string,
  error: Error,
  token?: string
): Promise<void> {
  if (ctx.embedded) {
    await getSharedManager().fail(jobId(id), ...failEmbeddedArgs(error, token));
    return;
  }
  if (ctx.tcp) {
    const res = await ctx.tcp.send(buildFailCommand(id, error, token));
    if (res.ok !== true) throw new Error(typeof res.error === 'string' ? res.error : 'FAIL failed');
  }
}

export async function simpleMoveToWait(
  ctx: SimpleJobContext,
  id: string,
  token?: string
): Promise<boolean> {
  if (ctx.embedded) {
    const manager = getSharedManager();
    const state = await manager.getJobState(jobId(id));
    if (state === 'active') return await manager.moveActiveToWait(jobId(id), token);
    if (state === 'delayed') return await manager.promote(jobId(id));
    if (state === 'failed') {
      const job = await manager.getJob(jobId(id));
      return job ? manager.retryDlq(job.queue, jobId(id)) > 0 : false;
    }
    return state === 'waiting' || state === 'prioritized';
  }
  if (!ctx.tcp) return false;
  const res = await ctx.tcp.send({
    cmd: 'MoveToWait',
    id,
    ...(token === undefined ? {} : { token }),
  });
  return args.moveToWaitResult(res);
}

export async function simpleMoveToDelayed(
  ctx: SimpleJobContext,
  id: string,
  targetTimestamp: number,
  token?: string,
  opts?: MoveToDelayedOpts
): Promise<void> {
  const delay = args.delayUntil(targetTimestamp);
  const wireOpts = buildMoveToDelayedWireOpts(opts);
  if (ctx.embedded) {
    await getSharedManager().moveToDelayed(jobId(id), delay, token, wireOpts);
    return;
  }
  if (!ctx.tcp) return;
  const res = await ctx.tcp.send({
    cmd: 'MoveToDelayed',
    id,
    delay,
    ...(token === undefined ? {} : { token }),
    ...wireOpts,
  });
  if (res.ok !== true) {
    throw new Error(typeof res.error === 'string' ? res.error : 'MoveToDelayed failed');
  }
}

export async function simpleMoveToWaitingChildren(
  ctx: SimpleJobContext,
  id: string,
  token?: string,
  opts?: { child?: { id: string; queue: string } }
): Promise<boolean> {
  if (ctx.embedded) {
    return await getSharedManager().moveToWaitingChildren(jobId(id), token, opts);
  }
  if (!ctx.tcp) return false;
  const res = await ctx.tcp.send({
    cmd: 'MoveToWaitingChildren',
    id,
    ...(token === undefined ? {} : { token }),
    ...(opts?.child ? { child: opts.child } : {}),
  });
  return args.moveToWaitingChildrenResult(res);
}

export async function simpleChildrenValues(
  ctx: SimpleJobContext,
  id: string,
  kind: 'failed' | 'ignored'
): Promise<Record<string, string>> {
  if (ctx.embedded) {
    return kind === 'failed'
      ? await getSharedManager().getFailedChildrenValues(jobId(id))
      : await getSharedManager().getIgnoredChildrenFailures(jobId(id));
  }
  if (!ctx.tcp) return {};
  const cmd = kind === 'failed' ? 'GetFailedChildrenValues' : 'GetIgnoredChildrenFailures';
  const res = await ctx.tcp.send({ cmd, id });
  assertFlowTcpOk(res, cmd);
  return (res.values as Record<string, string> | undefined) ?? {};
}
