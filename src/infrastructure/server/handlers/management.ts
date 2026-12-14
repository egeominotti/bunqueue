/**
 * Management Command Handlers
 * Cancel, Progress, Pause, Resume, Drain, Stats, Metrics
 */

import type { Command } from '../../../domain/types/command';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { jobId } from '../../../domain/types/job';
import {
  PROGRESS_JOB_NOT_FOUND_ERROR,
  PROGRESS_NOT_ACTIVE_ERROR,
} from '../../../domain/job/mutations';
import {
  CANCEL_JOB_NOT_FOUND_ERROR,
  cancelRefusedError,
  cancelWithOutcome,
} from '../../../domain/job/cancellation';
import type { HandlerContext } from '../types';
import { throughputTracker } from '../../../application/throughputTracker';
import { latencyTracker } from '../../../application/latencyTracker';
import { validateQueueName } from '../protocol/validation';
import type { QueueMetrics, QueueMetricType } from '../../../domain/types/metrics';
import { clientStorageStatus } from '../../../shared/storageHealth';
import { sanitizeServerError } from '../errors';

/**
 * Handle Cancel command: removes a pending or completed job. When nothing was removed,
 * a missing job keeps the legacy reply (external SDKs match its "not found") and an
 * existing one names the state that refused it (active, failed).
 */
export async function handleCancel(
  cmd: Extract<Command, { cmd: 'Cancel' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  const outcome = await cancelWithOutcome(ctx.queueManager, jobId(cmd.id));
  if (outcome.removed) return resp.ok(undefined, reqId);
  return resp.error(
    outcome.state === 'unknown' ? CANCEL_JOB_NOT_FOUND_ERROR : cancelRefusedError(outcome.state),
    reqId
  );
}

/** Handle Progress command */
export async function handleProgress(
  cmd: Extract<Command, { cmd: 'Progress' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  const id = jobId(cmd.id);
  const success = await ctx.queueManager.updateProgress(id, cmd.progress, cmd.message);
  if (success) return resp.ok(undefined, reqId);
  // Disambiguate "not found" from "not active" so callers can act on the
  // distinction (e.g. retry on transient state vs surface a missing-ID error).
  const state = await ctx.queueManager.getJobState(id);
  if (state === 'unknown') {
    return resp.error(PROGRESS_JOB_NOT_FOUND_ERROR, reqId);
  }
  return resp.error(`${PROGRESS_NOT_ACTIVE_ERROR} (current state: ${state})`, reqId);
}

/** Handle UpdateResult command (lease-fenced incremental checkpoint). */
export async function handleUpdateResult(
  cmd: Extract<Command, { cmd: 'UpdateResult' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  if (typeof cmd.id !== 'string' || cmd.id.length === 0 || cmd.id.length > 256) {
    return resp.error('Job ID must be a non-empty string', reqId);
  }
  if (cmd.token !== undefined && typeof cmd.token !== 'string') {
    return resp.error('token must be a string', reqId);
  }
  try {
    const applied = await ctx.queueManager.checkpointResult(jobId(cmd.id), cmd.result, cmd.token);
    return { ok: true, applied, reqId };
  } catch (error) {
    return resp.error(sanitizeServerError(error), reqId);
  }
}

/** Handle GetProgress command */
export async function handleGetProgress(
  cmd: Extract<Command, { cmd: 'GetProgress' }>,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  const id = jobId(cmd.id);
  const progress = ctx.queueManager.getProgress(id);
  if (progress) {
    return {
      ok: true,
      progress: progress.progress,
      message: progress.message,
      reqId,
    };
  }
  const state = await ctx.queueManager.getJobState(id);
  if (state === 'unknown') {
    return resp.error('Job not found', reqId);
  }
  return resp.error(`Job is not active (current state: ${state})`, reqId);
}

/** Handle Pause command */
export function handlePause(
  cmd: Extract<Command, { cmd: 'Pause' }>,
  ctx: HandlerContext,
  reqId?: string
): Response | Promise<Response> {
  const manager = ctx.queueManager as typeof ctx.queueManager & {
    pauseDurable?: (queue: string, paused: boolean) => Promise<void>;
  };
  if (manager.pauseDurable) {
    return manager.pauseDurable(cmd.queue, true).then(() => resp.ok(undefined, reqId));
  }
  manager.pause(cmd.queue);
  return resp.ok(undefined, reqId);
}

/** Handle Resume command */
export function handleResume(
  cmd: Extract<Command, { cmd: 'Resume' }>,
  ctx: HandlerContext,
  reqId?: string
): Response | Promise<Response> {
  const manager = ctx.queueManager as typeof ctx.queueManager & {
    pauseDurable?: (queue: string, paused: boolean) => Promise<void>;
  };
  if (manager.pauseDurable) {
    return manager.pauseDurable(cmd.queue, false).then(() => resp.ok(undefined, reqId));
  }
  manager.resume(cmd.queue);
  return resp.ok(undefined, reqId);
}

/** Handle Drain command */
export function handleDrain(
  cmd: Extract<Command, { cmd: 'Drain' }>,
  ctx: HandlerContext,
  reqId?: string
): Response | Promise<Response> {
  const manager = ctx.queueManager as typeof ctx.queueManager & {
    drainDurable?: (queue: string) => Promise<number>;
  };
  if (manager.drainDurable) {
    return manager.drainDurable(cmd.queue).then((count) => ({ ok: true, count, reqId }));
  }
  return { ok: true, count: manager.drain(cmd.queue), reqId };
}

type DurableStatsManager = HandlerContext['queueManager'] & {
  getStatsDurable?: () => Promise<ReturnType<HandlerContext['queueManager']['getStats']>>;
};

function buildStatsResponse(
  s: ReturnType<HandlerContext['queueManager']['getStats']>,
  reqId?: string
): Response {
  const rates = throughputTracker.getRates();
  return resp.stats(
    {
      waiting: s.waiting,
      active: s.active,
      delayed: s.delayed,
      dlq: s.dlq,
      completed: s.completed,
      failed: Number(s.totalFailed),
      uptime: s.uptime,
      pushPerSec: rates.pushPerSec,
      pullPerSec: rates.pullPerSec,
    },
    reqId
  );
}

/** Handle Stats command */
export function handleStats(ctx: HandlerContext, reqId?: string): Response {
  return buildStatsResponse(ctx.queueManager.getStats(), reqId);
}

/** Handle Stats with authoritative database counts on durable stores. */
export function handleStatsDurable(
  ctx: HandlerContext,
  reqId?: string
): Response | Promise<Response> {
  const manager = ctx.queueManager as DurableStatsManager;
  if (manager.getStatsDurable) {
    return manager.getStatsDurable().then((stats) => buildStatsResponse(stats, reqId));
  }
  return handleStats(ctx, reqId);
}

/** Handle StorageStatus command - get real disk/storage health */
export function handleStorageStatus(
  _cmd: Extract<Command, { cmd: 'StorageStatus' }>,
  ctx: HandlerContext,
  reqId?: string
): Response {
  const status = clientStorageStatus(ctx.queueManager.getStorageStatus());
  return resp.data({ diskFull: status.diskFull, error: status.error, since: status.since }, reqId);
}

/** Handle Metrics command */
export function handleMetrics(ctx: HandlerContext, reqId?: string): Response {
  const s = ctx.queueManager.getStats();
  const avgLatencies = latencyTracker.getAverages();
  return resp.metrics(
    {
      totalPushed: Number(s.totalPushed),
      totalPulled: Number(s.totalPulled),
      totalCompleted: Number(s.totalCompleted),
      totalFailed: Number(s.totalFailed),
      avgLatencyMs: Math.round(((avgLatencies.pushMs + avgLatencies.pullMs) / 2) * 100) / 100,
      avgProcessingMs: Math.round(avgLatencies.ackMs * 100) / 100,
      memoryUsageMb: process.memoryUsage().heapUsed / 1024 / 1024,
      sqliteSizeMb: 0,
      activeConnections: 0,
    },
    reqId
  );
}

/** Handle the queue-scoped Metrics form. */
export function handleQueueMetrics(
  cmd: Extract<Command, { cmd: 'Metrics' }>,
  ctx: HandlerContext,
  reqId?: string
): Response | Promise<Response> {
  if (typeof cmd.queue !== 'string') return resp.error('Metrics queue is required', reqId);
  const queueError = validateQueueName(cmd.queue);
  if (queueError) return resp.error(queueError, reqId);
  if (cmd.type !== 'completed' && cmd.type !== 'failed') {
    return resp.error("Metrics type must be 'completed' or 'failed'", reqId);
  }
  const manager = ctx.queueManager as typeof ctx.queueManager & {
    getQueueMetricsDurable?: (
      queue: string,
      type: QueueMetricType,
      start?: number,
      end?: number
    ) => Promise<QueueMetrics>;
  };
  if (manager.getQueueMetricsDurable) {
    return manager
      .getQueueMetricsDurable(cmd.queue, cmd.type, cmd.start ?? 0, cmd.end ?? -1)
      .then((metrics) => resp.data(metrics, reqId))
      .catch((error) => resp.error(sanitizeServerError(error), reqId));
  }
  try {
    return resp.data(
      manager.getQueueMetrics(cmd.queue, cmd.type, cmd.start ?? 0, cmd.end ?? -1),
      reqId
    );
  } catch (error) {
    return resp.error(sanitizeServerError(error), reqId);
  }
}

/** Trim one queue's durable lifecycle-event journal. */
export function handleTrimEvents(
  cmd: Extract<Command, { cmd: 'TrimEvents' }>,
  ctx: HandlerContext,
  reqId?: string
): Response | Promise<Response> {
  const queueError = validateQueueName(cmd.queue);
  if (queueError) return resp.error(queueError, reqId);
  const manager = ctx.queueManager as typeof ctx.queueManager & {
    trimQueueEventsDurable?: (queue: string, maxLength: number) => Promise<number>;
  };
  if (manager.trimQueueEventsDurable) {
    return manager
      .trimQueueEventsDurable(cmd.queue, cmd.maxLength)
      .then((removed) => resp.data({ removed }, reqId))
      .catch((error) => resp.error(sanitizeServerError(error), reqId));
  }
  try {
    return resp.data({ removed: manager.trimQueueEvents(cmd.queue, cmd.maxLength) }, reqId);
  } catch (error) {
    return resp.error(sanitizeServerError(error), reqId);
  }
}
