import type {
  AddLogCommand,
  GetLogsCommand,
  HeartbeatCommand,
  HelloCommand,
  JobHeartbeatBatchCommand,
  JobHeartbeatCommand,
  PingCommand,
} from '../../../../domain/types/command';
import { LOG_JOB_NOT_FOUND_ERROR } from '../../../../domain/job/mutations';
import { jobId, type JobId } from '../../../../domain/types/job';
import {
  PROTOCOL_CAPABILITIES,
  PROTOCOL_VERSION,
  type ProtocolCapability,
} from '../../../../domain/types/protocol';
import type { Response } from '../../../../domain/types/response';
import * as response from '../../../../domain/types/response';
import { VERSION } from '../../../../shared/version';
import { validateLockDuration } from '../../protocol';
import { MAX_BATCH_COMMAND_ITEMS } from '../../tcp/constants';
import type { HandlerContext } from '../../types';

export { PROTOCOL_VERSION };
export const SUPPORTED_CAPABILITIES: ProtocolCapability[] = [...PROTOCOL_CAPABILITIES];

export function handleAddLog(
  command: AddLogCommand,
  context: HandlerContext,
  requestId?: string
): Response | Promise<Response> {
  if (
    command.keepLogs !== undefined &&
    (typeof command.keepLogs !== 'number' ||
      !Number.isFinite(command.keepLogs) ||
      command.keepLogs < 0)
  ) {
    return response.error('keepLogs must be a non-negative finite number', requestId);
  }
  const id = jobId(command.id);
  const level = command.level ?? 'info';
  const manager = context.queueManager as typeof context.queueManager & {
    addLogDurable?: (
      id: JobId,
      message: string,
      value: typeof level,
      keepLogs?: number
    ) => Promise<boolean>;
  };
  const complete = (success: boolean): Response =>
    success
      ? response.data({ added: true }, requestId)
      : response.error(LOG_JOB_NOT_FOUND_ERROR, requestId);
  return manager.addLogDurable
    ? manager.addLogDurable(id, command.message, level, command.keepLogs).then(complete)
    : complete(manager.addLog(id, command.message, level, command.keepLogs));
}

export function handleGetLogs(
  command: GetLogsCommand,
  context: HandlerContext,
  requestId?: string
): Response | Promise<Response> {
  if (command.start !== undefined && typeof command.start !== 'number') {
    return response.error('start must be a number', requestId);
  }
  if (command.end !== undefined && typeof command.end !== 'number') {
    return response.error('end must be a number', requestId);
  }
  if (command.asc !== undefined && typeof command.asc !== 'boolean') {
    return response.error('asc must be a boolean', requestId);
  }
  const id = jobId(command.id);
  const manager = context.queueManager as typeof context.queueManager & {
    getLogsDurable?: (id: JobId) => Promise<ReturnType<typeof context.queueManager.getLogs>>;
  };
  const complete = (all: ReturnType<typeof context.queueManager.getLogs>): Response => {
    const total = all.length;
    const ordered = command.asc === false ? [...all].reverse() : all;
    let logs: typeof all;
    if (command.start === undefined && command.end === undefined) {
      logs = ordered;
    } else {
      const start = Math.max(0, command.start ?? 0);
      const end = command.end === undefined || command.end < 0 ? undefined : command.end + 1;
      logs = ordered.slice(start, end);
    }
    return response.data({ logs, count: total }, requestId);
  };
  return manager.getLogsDurable
    ? manager.getLogsDurable(id).then(complete)
    : complete(manager.getLogs(id));
}

function isNonNegSafeInt(v: unknown): v is number {
  return typeof v === 'number' && Number.isSafeInteger(v) && v >= 0;
}

export function handleHeartbeat(
  command: HeartbeatCommand,
  context: HandlerContext,
  requestId?: string
): Response | Promise<Response> {
  if (typeof command.id !== 'string' || command.id.length === 0) {
    return response.error('Worker ID must be a non-empty string', requestId);
  }
  if (command.activeJobs !== undefined && !isNonNegSafeInt(command.activeJobs)) {
    return response.error('activeJobs must be a non-negative integer', requestId);
  }
  if (command.processed !== undefined && !isNonNegSafeInt(command.processed)) {
    return response.error('processed must be a non-negative integer', requestId);
  }
  if (command.failed !== undefined && !isNonNegSafeInt(command.failed)) {
    return response.error('failed must be a non-negative integer', requestId);
  }
  const stats =
    command.activeJobs !== undefined ||
    command.processed !== undefined ||
    command.failed !== undefined
      ? {
          activeJobs: command.activeJobs,
          processed: command.processed,
          failed: command.failed,
        }
      : undefined;
  const manager = context.queueManager as typeof context.queueManager & {
    heartbeatWorkerDurable?: (
      id: string,
      value?: typeof stats,
      clientId?: string
    ) => Promise<boolean>;
  };
  const complete = (success: boolean): Response => {
    if (success) {
      manager.emitDashboardEvent('worker:heartbeat', { workerId: command.id });
      return response.data({ ok: true }, requestId);
    }
    return response.error('Worker not found', requestId);
  };
  return manager.heartbeatWorkerDurable
    ? manager.heartbeatWorkerDurable(command.id, stats, context.clientId).then(complete)
    : complete(manager.workerManager.heartbeat(command.id, stats));
}

export function handleJobHeartbeat(
  command: JobHeartbeatCommand,
  context: HandlerContext,
  requestId?: string
): Response | Promise<Response> {
  // A lease duration, when given: 0 keeps meaning "heartbeat without renewing the TTL".
  const durationError =
    command.duration === 0 ? null : validateLockDuration(command.duration, 'duration');
  if (durationError) return response.error(durationError, requestId);
  const id = jobId(command.id);
  const manager = context.queueManager as typeof context.queueManager & {
    heartbeatDurable?: (id: JobId, token?: string, duration?: number) => Promise<boolean>;
  };
  if (manager.heartbeatDurable) {
    return manager
      .heartbeatDurable(id, command.token, command.duration === 0 ? undefined : command.duration)
      .then((success) =>
        success
          ? response.data({ ok: true }, requestId)
          : response.error('Job not found or not active (or invalid token)', requestId)
      );
  }
  if (command.duration) {
    if (!command.token) {
      return response.error('Job not found or not active (or invalid token)', requestId);
    }
    const success = context.queueManager.renewJobLock(id, command.token, command.duration);
    return success
      ? response.data({ ok: true }, requestId)
      : response.error('Job not found or not active (or invalid token)', requestId);
  }
  const success = context.queueManager.jobHeartbeat(id, command.token);
  return success
    ? response.data({ ok: true }, requestId)
    : response.error('Job not found or not active (or invalid token)', requestId);
}

function batchHeartbeatPayload(
  result: { count: number; stale: string[] },
  requestId?: string
): Response {
  return result.stale.length > 0
    ? response.data({ ok: true, count: result.count, stale: result.stale }, requestId)
    : response.data({ ok: true, count: result.count }, requestId);
}

export function handleJobHeartbeatBatch(
  command: JobHeartbeatBatchCommand,
  context: HandlerContext,
  requestId?: string
): Response | Promise<Response> {
  if (!Array.isArray(command.ids)) {
    return response.error('JobHeartbeatB ids must be an array', requestId);
  }
  if (command.ids.length > MAX_BATCH_COMMAND_ITEMS) {
    return response.error(
      `JobHeartbeatB exceeds maximum batch size of ${MAX_BATCH_COMMAND_ITEMS}`,
      requestId
    );
  }
  if (command.tokens !== undefined && !Array.isArray(command.tokens)) {
    return response.error('JobHeartbeatB tokens must be an array', requestId);
  }
  const ids = command.ids.map((id) => jobId(id));
  const manager = context.queueManager as typeof context.queueManager & {
    heartbeatBatchDetailedDurable?: (
      ids: JobId[],
      tokens?: string[]
    ) => Promise<{ count: number; stale: string[] }>;
    heartbeatBatchDurable?: (ids: JobId[], tokens?: string[]) => Promise<number>;
  };
  if (manager.heartbeatBatchDetailedDurable) {
    return manager
      .heartbeatBatchDetailedDurable(ids, command.tokens)
      .then((result) => batchHeartbeatPayload(result, requestId));
  }
  if (manager.heartbeatBatchDurable) {
    return manager
      .heartbeatBatchDurable(ids, command.tokens)
      .then((count) => response.data({ ok: true, count }, requestId));
  }
  return batchHeartbeatPayload(manager.jobHeartbeatBatchWithStale(ids, command.tokens), requestId);
}

export function handlePing(
  _command: PingCommand,
  _context: HandlerContext,
  requestId?: string
): Response {
  return response.data({ pong: true, time: Date.now() }, requestId);
}

export function handleHello(
  _command: HelloCommand,
  _context: HandlerContext,
  requestId?: string
): Response {
  return response.hello(PROTOCOL_VERSION, SUPPORTED_CAPABILITIES, 'bunqueue', VERSION, requestId);
}
