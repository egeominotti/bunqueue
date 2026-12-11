/** Queue limit and deduplication introspection handlers. */

import type { Command } from '../../../domain/types/command';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { sanitizeServerError } from '../errors';
import { validateQueueName } from '../protocol';
import type { HandlerContext } from '../types';
import { jobId } from '../../../domain/types/job';

export function handleGetQueueLimits(
  cmd: Extract<Command, { cmd: 'GetQueueLimits' }>,
  ctx: HandlerContext,
  reqId?: string
): Response {
  return resp.data({ limits: ctx.queueManager.getQueueLimitStatus(cmd.queue, cmd.maxJobs) }, reqId);
}

export function handleGetDeduplicationJobId(
  cmd: Extract<Command, { cmd: 'GetDeduplicationJobId' }>,
  ctx: HandlerContext,
  reqId?: string
): Response {
  return resp.data(
    { jobId: ctx.queueManager.getDeduplicationJobId(cmd.queue, cmd.deduplicationId) },
    reqId
  );
}

export async function handleRemoveDeduplicationKey(
  cmd: Extract<Command, { cmd: 'RemoveDeduplicationKey' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  const count = await ctx.queueManager.removeDeduplicationKey(cmd.queue, cmd.deduplicationId);
  return resp.data({ count }, reqId);
}

export async function handleRemoveJobDeduplicationKey(
  cmd: Extract<Command, { cmd: 'RemoveJobDeduplicationKey' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  const removed = await ctx.queueManager.removeJobDeduplicationKey(cmd.id);
  return resp.data({ removed }, reqId);
}

export async function handleMoveToWaitingChildren(
  cmd: Extract<Command, { cmd: 'MoveToWaitingChildren' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  let child: { id: string; queue: string } | undefined;
  if (cmd.child !== undefined) {
    if (!cmd.child || typeof cmd.child !== 'object' || Array.isArray(cmd.child)) {
      return resp.error('child must be an object with id and queue', reqId);
    }
    if (
      typeof cmd.child.id !== 'string' ||
      cmd.child.id.length === 0 ||
      cmd.child.id.length > 1024
    ) {
      return resp.error('child.id must be a non-empty string', reqId);
    }
    const queueErr = validateQueueName(cmd.child.queue);
    if (queueErr) return resp.error(queueErr, reqId);
    child = { id: cmd.child.id, queue: cmd.child.queue };
  }
  try {
    const outcome = await ctx.queueManager.moveToWaitingChildrenOutcome(
      jobId(cmd.id),
      cmd.token,
      child ? { child } : undefined
    );
    if (outcome === 'moved') return resp.data({ moved: true }, reqId);
    if (outcome === 'children-done') return resp.data({ moved: false }, reqId);
    if (outcome === 'invalid-token') return resp.error('Invalid lock token', reqId);
    return resp.error('Job is not active', reqId);
  } catch (err) {
    return resp.error(sanitizeServerError(err), reqId);
  }
}
