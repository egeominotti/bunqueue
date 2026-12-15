import type { Command } from '../../../domain/types/command';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { jobId, normalizeLegacyJobPayload, type JobId } from '../../../domain/types/job';
import { normalizeKeepJobs, validateKeepJobs } from '../../../domain/types/jobs/retention';
import type { HandlerContext } from '../types';
import { tcpLog } from '../../../shared/logger';
import { sanitizeServerError, serverErrorDiagnostics } from '../errors';
import {
  validateQueueName,
  validateGroupId,
  validateJobData,
  validateJobOptions,
} from '../protocol';
import { validatePushBatchV6Fields, validatePushV6Fields } from '../protocol/validation';
import { validatePushBatchJobs, validatePushDependencies } from './pushBatchValidation';
import { MAX_BATCH_COMMAND_ITEMS } from '../tcp/constants';

export { handlePull, handlePullBatch } from './pull';

function releaseEndedClientJob(ctx: HandlerContext, id: JobId): void {
  if (typeof ctx.queueManager.detachEndedClientJob === 'function') {
    ctx.queueManager.detachEndedClientJob(id);
    return;
  }
  ctx.queueManager.unregisterClientJob(ctx.clientId, id);
}

export async function handlePush(
  cmd: Extract<Command, { cmd: 'PUSH' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  const queueError = validateQueueName(cmd.queue);
  if (queueError) return resp.error(queueError, reqId);

  const dataError = validateJobData(cmd.data);
  if (dataError) return resp.error(dataError, reqId);
  const groupError = validateGroupId(cmd.groupId);
  if (groupError) return resp.error(groupError, reqId);

  // Every bounded option of the command, stallTimeout and timestamp included.
  const optionsError = validateJobOptions(cmd) ?? validatePushV6Fields(cmd);
  if (optionsError) return resp.error(optionsError, reqId);

  try {
    if (ctx.connectionSignal?.aborted) return resp.error('Connection closed', reqId);
    const dependencyError = await validatePushDependencies(cmd.dependsOn, ctx);
    if (dependencyError) return resp.error(dependencyError, reqId);
    if (ctx.connectionSignal?.aborted) return resp.error('Connection closed', reqId);

    const payload = normalizeLegacyJobPayload(cmd);
    const job = await ctx.queueManager.push(
      cmd.queue,
      {
        name: payload.name,
        data: payload.data,
        priority: cmd.priority,
        delay: cmd.delay,
        maxAttempts: cmd.maxAttempts,
        backoff: cmd.backoff,
        ttl: cmd.ttl,
        timeout: cmd.timeout,
        uniqueKey: cmd.uniqueKey,
        customId: cmd.jobId,
        dependsOn: cmd.dependsOn?.map((id) => jobId(id)),
        childrenIds: cmd.childrenIds?.map((id) => jobId(id)),
        parentId: cmd.parentId ? jobId(cmd.parentId) : undefined,
        tags: cmd.tags,
        groupId: cmd.groupId,
        groupMaxSize: cmd.groupMaxSize,
        lifo: cmd.lifo,
        removeOnComplete: cmd.removeOnComplete,
        removeOnFail: cmd.removeOnFail,
        durable: cmd.durable,
        repeat: cmd.repeat,
        failParentOnFailure: cmd.failParentOnFailure,
        removeDependencyOnFailure: cmd.removeDependencyOnFailure,
        ignoreDependencyOnFailure: cmd.ignoreDependencyOnFailure,
        continueParentOnFailure: cmd.continueParentOnFailure,
        stallTimeout: cmd.stallTimeout,
        stackTraceLimit: cmd.stackTraceLimit,
        keepLogs: cmd.keepLogs,
        sizeLimit: cmd.sizeLimit,
        dedup: cmd.dedup,
        deferredFailure: cmd.deferredFailure,
        debounceId: cmd.debounceId,
        debounceTtl: cmd.debounceTtl,
        weight: cmd.weight,
        telemetry: cmd.telemetry,
        timestamp: cmd.timestamp,
      },
      ctx.connectionSignal
    );

    return resp.ok(job.id, reqId);
  } catch (err) {
    if (ctx.connectionSignal?.aborted) return resp.error('Connection closed', reqId);
    const message = sanitizeServerError(err);
    if (message === 'Internal server error') {
      tcpLog.error('PUSH failed', {
        ...serverErrorDiagnostics(err),
        queue: cmd.queue,
        ...(reqId && { reqId }),
      });
    }
    return resp.error(message, reqId);
  }
}

export async function handlePushBatch(
  cmd: Extract<Command, { cmd: 'PUSHB' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  const queueError = validateQueueName(cmd.queue);
  if (queueError) return resp.error(queueError, reqId);

  // PUSH parity: per-job data/option bounds + dependsOn existence gate
  // (extended to earlier same-batch custom ids for intra-batch chains).
  try {
    if (ctx.connectionSignal?.aborted) return resp.error('Connection closed', reqId);
    const jobsError =
      (await validatePushBatchJobs(cmd.jobs, ctx)) ?? validatePushBatchV6Fields(cmd.jobs);
    if (jobsError) return resp.error(jobsError, reqId);
    if (ctx.connectionSignal?.aborted) return resp.error('Connection closed', reqId);

    const inputs = cmd.jobs.map((job) => {
      const payload = normalizeLegacyJobPayload(job);
      return { ...job, name: payload.name, data: payload.data };
    });
    const ids = await ctx.queueManager.pushBatch(cmd.queue, inputs, ctx.connectionSignal);
    return resp.batch(ids, reqId);
  } catch (err) {
    if (ctx.connectionSignal?.aborted) return resp.error('Connection closed', reqId);
    const message = sanitizeServerError(err);
    if (message === 'Internal server error') {
      tcpLog.error('PUSHB failed', {
        ...serverErrorDiagnostics(err),
        queue: cmd.queue,
        batchSize: Array.isArray(cmd.jobs) ? cmd.jobs.length : 0,
        ...(reqId && { reqId }),
      });
    }
    return resp.error(message, reqId);
  }
}

/** Handle ACK command */
export async function handleAck(
  cmd: Extract<Command, { cmd: 'ACK' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  if (typeof cmd.id !== 'string' || cmd.id.length === 0) {
    return resp.error('ACK id must be a non-empty string', reqId);
  }
  const rocError = validateKeepJobs(cmd.removeOnComplete, 'removeOnComplete');
  if (rocError) return resp.error(rocError, reqId);
  try {
    const jid = jobId(cmd.id);
    const removeOnComplete =
      cmd.removeOnComplete !== undefined && cmd.removeOnComplete !== null
        ? normalizeKeepJobs(cmd.removeOnComplete)
        : undefined;
    const outcome = await ctx.queueManager.ack(jid, cmd.result, cmd.token, {
      removeOnComplete,
    });
    if (!outcome) releaseEndedClientJob(ctx, jid);
    return outcome ? resp.data(outcome, reqId) : resp.ok(undefined, reqId);
  } catch (err) {
    return resp.error(sanitizeServerError(err), reqId);
  }
}

/** Handle ACKB (batch ack) command - supports optional results and tokens */
export async function handleAckBatch(
  cmd: Extract<Command, { cmd: 'ACKB' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  if (!Array.isArray(cmd.ids)) return resp.error('ACKB ids must be an array', reqId);
  if (cmd.ids.length > MAX_BATCH_COMMAND_ITEMS) {
    return resp.error(`ACKB exceeds maximum batch size of ${MAX_BATCH_COMMAND_ITEMS}`, reqId);
  }
  for (const [field, arr] of [
    ['tokens', cmd.tokens],
    ['results', cmd.results],
    ['removeOnCompletes', cmd.removeOnCompletes],
  ] as const) {
    if (arr !== undefined && !Array.isArray(arr)) {
      return resp.error(`ACKB ${field} must be an array`, reqId);
    }
    if (arr && arr.length !== cmd.ids.length) {
      return resp.error(`ACKB ${field} length must match ids length`, reqId);
    }
  }
  if (cmd.removeOnCompletes) {
    for (let i = 0; i < cmd.removeOnCompletes.length; i++) {
      const err = validateKeepJobs(cmd.removeOnCompletes[i], `removeOnCompletes[${i}]`);
      if (err) return resp.error(err, reqId);
    }
  }
  for (const rawId of cmd.ids) {
    if (typeof rawId !== 'string' || rawId.length === 0) {
      return resp.error('ACKB ids must contain non-empty strings', reqId);
    }
  }
  const ids = cmd.ids.map((id) => jobId(id));

  try {
    // If results or per-job retention policies are provided, use ackBatchWithResults
    let outcome;
    if (
      cmd.results?.length === cmd.ids.length ||
      cmd.removeOnCompletes?.length === cmd.ids.length
    ) {
      const results = cmd.results;
      const tokens = cmd.tokens;
      const policies = cmd.removeOnCompletes;
      const items = ids.map((id, i) => ({
        id,
        result: results?.[i],
        token: tokens?.[i],
        removeOnComplete:
          policies?.[i] !== undefined && policies?.[i] !== null
            ? normalizeKeepJobs(policies[i])
            : undefined,
      }));
      outcome = await ctx.queueManager.ackBatchWithResults(items);
    } else {
      // Use optimized batch ack without results
      outcome = await ctx.queueManager.ackBatch(ids, cmd.tokens);
    }
    const ignoredIds = new Set(outcome?.ignoredIds ?? []);
    for (const id of ids) {
      if (!ignoredIds.has(id)) releaseEndedClientJob(ctx, id);
    }
    return outcome ? resp.data(outcome, reqId) : resp.ok(undefined, reqId);
  } catch (err) {
    const message = sanitizeServerError(err);
    if (message === 'Internal server error') {
      tcpLog.error('ACKB failed', {
        ...serverErrorDiagnostics(err),
        batchSize: ids.length,
        ...(reqId && { reqId }),
      });
    }
    return resp.error(message, reqId);
  }
}

/** Handle FAIL command */
export async function handleFail(
  cmd: Extract<Command, { cmd: 'FAIL' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  if (typeof cmd.id !== 'string' || cmd.id.length === 0) {
    return resp.error('FAIL id must be a non-empty string', reqId);
  }
  if (cmd.error !== undefined && typeof cmd.error !== 'string') {
    return resp.error('FAIL error must be a string', reqId);
  }
  const rofError = validateKeepJobs(cmd.removeOnFail, 'removeOnFail');
  if (rofError) return resp.error(rofError, reqId);
  if (
    cmd.retryDelay !== undefined &&
    (typeof cmd.retryDelay !== 'number' || !Number.isFinite(cmd.retryDelay) || cmd.retryDelay < 0)
  ) {
    return resp.error('FAIL retryDelay must be a non-negative finite number', reqId);
  }
  try {
    const jid = jobId(cmd.id);
    // #74: wire stack is string[] capped at 100 (authoritative cap in failJob).
    const stack = Array.isArray(cmd.stack)
      ? cmd.stack.filter((line): line is string => typeof line === 'string').slice(0, 100)
      : undefined;
    const removeOnFail =
      cmd.removeOnFail !== undefined && cmd.removeOnFail !== null
        ? normalizeKeepJobs(cmd.removeOnFail)
        : undefined;
    const outcome = await ctx.queueManager.fail(
      jid,
      cmd.error,
      cmd.token,
      cmd.unrecoverable,
      stack && stack.length > 0 ? stack : undefined,
      removeOnFail,
      cmd.retryDelay
    );
    if (!outcome) releaseEndedClientJob(ctx, jid);
    return outcome ? resp.data(outcome, reqId) : resp.ok(undefined, reqId);
  } catch (err) {
    return resp.error(sanitizeServerError(err), reqId);
  }
}
