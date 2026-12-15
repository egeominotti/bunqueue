import type { Command } from '../../../../domain/types/command';
import { jobId } from '../../../../domain/types/job';
import { EventType } from '../../../../domain/types/queue';
import type { Response } from '../../../../domain/types/response';
import * as response from '../../../../domain/types/response';
import {
  DATA_NOT_UPDATED_ERROR,
  DELAY_NOT_CHANGED_ERROR,
  JOB_NOT_DELAYED_ERROR,
  PRIORITY_NOT_CHANGED_ERROR,
} from '../../../../domain/job/mutations';
import { validateDelayArgument, validateNumericField } from '../../protocol';
import { validateMoveToDelayedOpts, validateMoveToWaitOpts } from '../../protocol/validation';
import type { RetryJobEngineOpts } from '../../../../application/operations/jobFieldsUpdate';
import type { RetryCompletedOptions } from '../../../../application/completedRetry';
import type { DlqFilter } from '../../../../domain/types/dlq';
import type { HandlerContext } from '../../types';
import { sanitizeServerError } from '../../errors';

export async function handleUpdate(
  command: Extract<Command, { cmd: 'Update' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const success = await context.queueManager.updateJobData(jobId(command.id), command.data);
  if (success) context.queueManager.emitDashboardEvent('job:data-updated', { jobId: command.id });
  return success
    ? response.ok(undefined, requestId)
    : response.error(DATA_NOT_UPDATED_ERROR, requestId);
}

export async function handleChangePriority(
  command: Extract<Command, { cmd: 'ChangePriority' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const success = await context.queueManager.changePriority(
    jobId(command.id),
    command.priority,
    command.lifo
  );
  if (success) {
    context.queueManager.emitDashboardEvent('job:priority-changed', {
      jobId: command.id,
      newPriority: command.priority,
    });
  }
  return success
    ? response.ok(undefined, requestId)
    : response.error(PRIORITY_NOT_CHANGED_ERROR, requestId);
}

export async function handlePromote(
  command: Extract<Command, { cmd: 'Promote' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const success = await context.queueManager.promote(jobId(command.id));
  if (success) context.queueManager.emitDashboardEvent('job:promoted', { jobId: command.id });
  return success
    ? response.ok(undefined, requestId)
    : response.error(JOB_NOT_DELAYED_ERROR, requestId);
}

export async function handleUpdateParent(
  command: Extract<Command, { cmd: 'UpdateParent' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  try {
    await context.queueManager.updateJobParent(jobId(command.childId), jobId(command.parentId));
    return response.ok(undefined, requestId);
  } catch (error) {
    return response.error(sanitizeServerError(error), requestId);
  }
}

export async function handleMoveToDelayed(
  command: Extract<Command, { cmd: 'MoveToDelayed' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const delayError = validateDelayArgument(command.delay);
  if (delayError) return response.error(delayError, requestId);
  const parsed = validateMoveToDelayedOpts(command);
  if (parsed.error) return response.error(parsed.error, requestId);
  const id = jobId(command.id);
  try {
    const success = await context.queueManager.moveToDelayed(
      id,
      command.delay,
      command.token,
      parsed.opts
    );
    if (success) {
      context.queueManager.emitDashboardEvent('job:moved-to-delayed', {
        jobId: command.id,
        delay: command.delay,
      });
      return response.ok(undefined, requestId);
    }
  } catch (err) {
    return response.error(sanitizeServerError(err), requestId);
  }
  const state = await context.queueManager.getJobState(id);
  if (state === 'unknown') return response.error('Job not found', requestId);
  return response.error(`Job is not active (current state: ${state})`, requestId);
}

export async function handleDiscard(
  command: Extract<Command, { cmd: 'Discard' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const success = await context.queueManager.discard(jobId(command.id), command.token);
  if (success) context.queueManager.emitDashboardEvent('job:discarded', { jobId: command.id });
  return success ? response.ok(undefined, requestId) : response.error('Job not found', requestId);
}

export async function handleWaitJob(
  command: Extract<Command, { cmd: 'WaitJob' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const id = jobId(command.id);
  const timeoutError = validateNumericField(command.timeout, 'timeout', {
    min: 0,
    max: 600000,
  });
  if (timeoutError) return response.error(timeoutError, requestId);
  const timeout = command.timeout ?? 30000;
  const completed = (result: unknown): Response =>
    ({ ok: true, completed: true, result, reqId: requestId }) as Response;
  const captured = { found: false, result: undefined as unknown };
  // Capture before the first async read: a removed job can complete during that
  // read even when removed-result retention is disabled. The normal waiter takes
  // over synchronously once the read confirms that the job still needs a hold.
  const unsubscribe = context.queueManager.subscribe((event) => {
    if (!captured.found && event.eventType === EventType.Completed && event.jobId === id) {
      captured.found = true;
      captured.result = event.data;
    }
  });
  // The manager names the captured completion's result: PostgreSQL can deliver the
  // event after a Cancel removed the job and its result (issue #162).
  const capturedCompletion = async (): Promise<Response> =>
    completed(await context.queueManager.capturedCompletionResult(id, captured.result));
  let controller: AbortController | undefined;
  try {
    const job = await context.queueManager.getJob(id);
    if (captured.found) return await capturedCompletion();
    if (!job) {
      const completion = await context.queueManager.getCompletionAsync(id);
      if (captured.found) return await capturedCompletion();
      return completion.found
        ? completed(completion.result)
        : response.error('Job not found', requestId);
    }
    if (job.completedAt) {
      // The async read can return an old completed generation after its custom ID
      // has been reused. Only the current completion lookup can confirm success.
      const completion = await context.queueManager.getCompletionAsync(id);
      if (captured.found) return await capturedCompletion();
      if (completion.found) return completed(completion.result);
      const currentJob = await context.queueManager.getJob(id);
      if (captured.found) return await capturedCompletion();
      if (!currentJob) return response.error('Job not found', requestId);
    }

    if (context.connectionSignal?.aborted) {
      return { ok: true, completed: false, reqId: requestId } as Response;
    }
    controller = new AbortController();
    const waitSignal = context.connectionSignal
      ? AbortSignal.any([controller.signal, context.connectionSignal])
      : controller.signal;
    const waiting = context.queueManager.waitForJobResult(id, timeout, waitSignal);
    unsubscribe();
    const outcome = await waiting;
    return outcome.completed
      ? completed(outcome.result)
      : ({ ok: true, completed: false, reqId: requestId } as Response);
  } finally {
    unsubscribe();
    controller?.abort();
  }
}

export async function handleChangeDelay(
  command: Extract<Command, { cmd: 'ChangeDelay' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const delayError = validateDelayArgument(command.delay);
  if (delayError) return response.error(delayError, requestId);
  const success = await context.queueManager.changeDelay(
    jobId(command.id),
    command.delay,
    command.token
  );
  if (success) {
    context.queueManager.emitDashboardEvent('job:delay-changed', {
      jobId: command.id,
      newDelay: command.delay,
    });
  }
  return success
    ? response.ok(undefined, requestId)
    : response.error(DELAY_NOT_CHANGED_ERROR, requestId);
}

export async function handleMoveToWait(
  command: Extract<Command, { cmd: 'MoveToWait' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const parsed = validateMoveToWaitOpts(command);
  if (parsed.error) return response.error(parsed.error, requestId);
  const id = jobId(command.id);
  if (command.token !== undefined) {
    const moved = await context.queueManager.moveActiveToWait(id, command.token);
    if (moved) return response.ok(undefined, requestId);
  }
  const state = await context.queueManager.getJobState(id);
  if (state === 'active') {
    if (command.token !== undefined) {
      return response.error('Job not found or not active', requestId);
    }
    const success = await context.queueManager.moveActiveToWait(id, command.token);
    return success
      ? response.ok(undefined, requestId)
      : response.error('Job not found or not active', requestId);
  }
  if (state === 'delayed') {
    const success = await context.queueManager.promote(id);
    return success
      ? response.ok(undefined, requestId)
      : response.error(JOB_NOT_DELAYED_ERROR, requestId);
  }
  if (state === 'failed') {
    if (command.state === 'completed') {
      return response.error("Cannot move job from state 'failed' to waiting", requestId);
    }
    const job = await context.queueManager.getJob(id);
    if (!job) return response.error('Job not found', requestId);
    try {
      const manager = context.queueManager as typeof context.queueManager & {
        retryDlqDurable?: (
          queue: string,
          jobId: typeof id,
          count?: number,
          filter?: DlqFilter,
          opts?: RetryJobEngineOpts
        ) => Promise<number>;
      };
      const count = manager.retryDlqDurable
        ? await manager.retryDlqDurable(job.queue, id, undefined, undefined, parsed.opts)
        : manager.retryDlq(job.queue, id, undefined, parsed.opts);
      return count > 0
        ? response.ok(undefined, requestId)
        : response.error('Failed job not in DLQ', requestId);
    } catch (err) {
      return response.error(sanitizeServerError(err), requestId);
    }
  }
  if (state === 'completed' && command.state === 'completed') {
    const job = await context.queueManager.getJob(id);
    if (!job) return response.error('Job not found', requestId);
    try {
      const manager = context.queueManager as typeof context.queueManager & {
        retryCompletedDurable?: (
          queue: string,
          jobId: typeof id,
          options?: RetryCompletedOptions
        ) => Promise<number>;
      };
      const count = manager.retryCompletedDurable
        ? await manager.retryCompletedDurable(job.queue, id, parsed.opts)
        : manager.retryCompleted(job.queue, id, parsed.opts);
      return count > 0
        ? response.ok(undefined, requestId)
        : response.error('Completed job cannot be retried', requestId);
    } catch (err) {
      return response.error(sanitizeServerError(err), requestId);
    }
  }
  if (state === 'waiting' || state === 'prioritized') return response.ok(undefined, requestId);
  return response.error(`Cannot move job from state '${state}' to waiting`, requestId);
}

export async function handlePromoteJobs(
  command: Extract<Command, { cmd: 'PromoteJobs' }>,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const count = await context.queueManager.promoteJobs(command.queue, command.count);
  return { ok: true, count, reqId: requestId };
}
