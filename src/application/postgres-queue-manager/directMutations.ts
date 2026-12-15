import type { JobId } from '../../domain/types/job';
import type { PostgresMutationResult } from '../../infrastructure/persistence/postgres/types';
import { applyPostgresJobProjection } from './batchSnapshot';
import type { PostgresDirectEvents } from './directEvents';
import type { PostgresProjectionRefreshes } from './projectionRefreshes';
import type { PostgresQueueSnapshot } from './snapshot';

export interface DirectMutationContext {
  readonly snapshot: PostgresQueueSnapshot;
  readonly activeTokens: Map<JobId, string>;
  readonly directEvents?: PostgresDirectEvents;
  readonly projectionRefreshes?: PostgresProjectionRefreshes;
  readonly invalidateQueueRefreshes: (queue: string, id: JobId) => void;
  readonly detachClient: (id: JobId) => void;
  readonly forgetToken: (id: JobId) => void;
  readonly refreshJob: (id: JobId, queue?: string, ownWrite?: boolean) => Promise<void>;
}

/**
 * Execute a single-job PostgreSQL mutation returning `{ row, eventId }` and install its
 * committed projection directly into the local read model without a post-commit reload RTT.
 */
export async function runDirectPostgresMutation(
  ctx: DirectMutationContext,
  id: JobId,
  execute: () => Promise<PostgresMutationResult | null>,
  options?: { readonly forgetToken?: string }
): Promise<boolean> {
  const knownQueue = ctx.snapshot.get(id)?.job.queue ?? '';
  const direct = Boolean(ctx.directEvents && ctx.projectionRefreshes);
  const startEpoch = direct && knownQueue ? ctx.directEvents!.epoch(knownQueue) : -1;
  const hadPending = direct ? ctx.projectionRefreshes!.has(id) : false;
  const ticket = direct ? ctx.projectionRefreshes!.beginDirect(id, knownQueue) : undefined;
  const directOp = direct ? ctx.directEvents!.beginDirectOp(id) : undefined;
  let outcome: PostgresMutationResult | null;
  try {
    outcome = await execute();
  } catch (error) {
    const delivered = directOp ? ctx.directEvents!.endDirectOp(id, directOp) : undefined;
    if (ticket) ctx.projectionRefreshes!.cancelDirect(ticket);
    if (direct && (hadPending || (delivered && delivered.length > 0))) {
      ctx.projectionRefreshes!.request(id, knownQueue);
    }
    throw error;
  }
  const delivered = directOp ? ctx.directEvents!.endDirectOp(id, directOp) : undefined;
  if (!outcome) {
    if (ticket) ctx.projectionRefreshes!.cancelDirect(ticket);
    if (direct && (hadPending || (delivered && delivered.length > 0))) {
      ctx.projectionRefreshes!.request(id, knownQueue);
    }
    return false;
  }
  if (options?.forgetToken !== undefined && ctx.activeTokens.get(id) === options.forgetToken) {
    ctx.forgetToken(id);
  }
  const queue = outcome.row.job.queue;
  const sameJob = outcome.row.job.id === id;
  const epochMatched =
    direct && sameJob && knownQueue === queue && ctx.directEvents!.epoch(queue) === startEpoch;
  if (
    ticket &&
    delivered &&
    epochMatched &&
    ctx.projectionRefreshes!.consumeDirect(ticket, queue)
  ) {
    ctx.invalidateQueueRefreshes(queue, id);
    applyPostgresJobProjection(
      ctx.snapshot,
      ctx.activeTokens,
      id,
      { row: outcome.row, completion: null },
      ctx.detachClient,
      ctx.forgetToken
    );
    if (
      !ctx.directEvents!.settleDirectWrite(id, queue, outcome.eventId, startEpoch, delivered, true)
    ) {
      await ctx.refreshJob(id, queue, true);
    }
  } else {
    if (ticket) ctx.projectionRefreshes!.cancelDirect(ticket);
    if (!sameJob && direct && (hadPending || (delivered && delivered.length > 0))) {
      ctx.projectionRefreshes!.request(id, knownQueue);
    }
    await ctx.refreshJob(outcome.row.job.id, queue, true);
  }
  return true;
}
