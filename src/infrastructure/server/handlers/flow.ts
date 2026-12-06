import type { Command } from '../../../domain/types/command';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { normalizeLegacyJobPayload } from '../../../domain/types/job';
import type { HandlerContext } from '../types';
import { sanitizeServerError } from '../errors';
import { MAX_BATCH_COMMAND_ITEMS } from '../tcp/constants';

/** Commit the whole graph in one broker operation; validation happens pre-mutation. */
export async function handlePushFlow(
  cmd: Extract<Command, { cmd: 'PUSHF' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  if (!Array.isArray(cmd.jobs)) {
    return resp.error('PUSHF jobs must be an array', reqId);
  }
  if (cmd.jobs.length > MAX_BATCH_COMMAND_ITEMS) {
    return resp.error(`PUSHF exceeds maximum batch size of ${MAX_BATCH_COMMAND_ITEMS}`, reqId);
  }
  for (let i = 0; i < cmd.jobs.length; i++) {
    const job = cmd.jobs[i] as unknown;
    if (!job || typeof job !== 'object' || Array.isArray(job)) {
      return resp.error(`PUSHF jobs[${i}] must be an object`, reqId);
    }
    const input = (job as { input?: unknown }).input;
    if (!input || typeof input !== 'object' || Array.isArray(input)) {
      return resp.error(`PUSHF jobs[${i}].input must be an object`, reqId);
    }
  }
  try {
    if (ctx.connectionSignal?.aborted) return resp.error('Connection closed', reqId);
    const jobs = cmd.jobs.map((job) => {
      const payload = normalizeLegacyJobPayload(job.input);
      return { ...job, input: { ...job.input, name: payload.name, data: payload.data } };
    });
    const result = await ctx.queueManager.pushFlow({ jobs }, ctx.connectionSignal);
    return resp.data(result, reqId);
  } catch (error) {
    if (ctx.connectionSignal?.aborted) return resp.error('Connection closed', reqId);
    return resp.error(sanitizeServerError(error), reqId);
  }
}
