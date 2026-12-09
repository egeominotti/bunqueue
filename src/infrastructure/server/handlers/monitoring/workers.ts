import type {
  ListWorkersCommand,
  RegisterWorkerCommand,
  UnregisterWorkerCommand,
} from '../../../../domain/types/command';
import type { Response } from '../../../../domain/types/response';
import * as response from '../../../../domain/types/response';
import type { HandlerContext } from '../../types';
import type { CreateWorkerOptions, Worker } from '../../../../domain/types/worker';
import { validateWorkerName } from '../../../../domain/types/worker';
import { workerTimeoutMs } from '../../../../shared/workerTimeouts';

function isNonNegSafeInt(v: unknown): v is number {
  return typeof v === 'number' && Number.isSafeInteger(v) && v >= 0;
}

type DurableWorkerManager = HandlerContext['queueManager'] & {
  registerWorkerDurable?: (
    name: string,
    queues: string[],
    concurrency?: number,
    options?: CreateWorkerOptions
  ) => Promise<Worker>;
  unregisterWorkerDurable?: (id: string, clientId?: string) => Promise<boolean>;
  listWorkersDurable?: () => Promise<Worker[]>;
};

function computeWorkerStatus(lastSeen: number, now: number): 'active' | 'stale' {
  return now - lastSeen < workerTimeoutMs() ? 'active' : 'stale';
}

export function handleRegisterWorker(
  command: RegisterWorkerCommand,
  context: HandlerContext,
  requestId?: string
): Response | Promise<Response> {
  const nameError =
    command.name === undefined
      ? 'Worker name must be a non-empty string (max 256 chars)'
      : validateWorkerName(command.name, 'Worker name');
  if (nameError || typeof command.name !== 'string') {
    return response.error(
      nameError ?? 'Worker name must be a non-empty string (max 256 chars)',
      requestId
    );
  }
  if (!Array.isArray(command.queues) || command.queues.length > 1000) {
    return response.error('Worker queues must be an array of valid queue names', requestId);
  }
  for (const queue of command.queues) {
    if (typeof queue !== 'string' || queue.length === 0 || queue.length > 256) {
      return response.error(
        'Worker queues must contain non-empty strings (max 256 chars)',
        requestId
      );
    }
  }
  if (command.concurrency !== undefined && !isNonNegSafeInt(command.concurrency)) {
    return response.error('Worker concurrency must be a non-negative integer', requestId);
  }
  if (
    command.workerId !== undefined &&
    (typeof command.workerId !== 'string' || command.workerId.length > 256)
  ) {
    return response.error('Worker ID must be a string (max 256 chars)', requestId);
  }
  if (
    command.hostname !== undefined &&
    (typeof command.hostname !== 'string' || command.hostname.length > 256)
  ) {
    return response.error('Worker hostname must be a string (max 256 chars)', requestId);
  }
  if (command.pid !== undefined && !isNonNegSafeInt(command.pid)) {
    return response.error('Worker pid must be a non-negative integer', requestId);
  }
  if (command.startedAt !== undefined && !isNonNegSafeInt(command.startedAt)) {
    return response.error('Worker startedAt must be a non-negative integer', requestId);
  }
  const manager = context.queueManager as DurableWorkerManager;
  const options: CreateWorkerOptions = {
    workerId: command.workerId,
    hostname: command.hostname,
    pid: command.pid,
    startedAt: command.startedAt,
    clientId: context.clientId,
  };
  const complete = (worker: Worker): Response =>
    response.data(
      {
        workerId: worker.id,
        name: worker.name,
        queues: worker.queues,
        concurrency: worker.concurrency,
        hostname: worker.hostname,
        pid: worker.pid,
        status: 'active' as const,
        registeredAt: worker.registeredAt,
        lastSeen: worker.lastSeen,
        activeJobs: worker.activeJobs,
        processedJobs: worker.processedJobs,
        failedJobs: worker.failedJobs,
        currentJob: worker.currentJob,
      },
      requestId
    );
  const name = command.name.trim();
  return manager.registerWorkerDurable
    ? manager
        .registerWorkerDurable(name, command.queues, command.concurrency, options)
        .then(complete)
    : complete(manager.registerWorker(name, command.queues, command.concurrency, options));
}

export function handleUnregisterWorker(
  command: UnregisterWorkerCommand,
  context: HandlerContext,
  requestId?: string
): Response | Promise<Response> {
  const manager = context.queueManager as DurableWorkerManager;
  const complete = (removed: boolean): Response =>
    removed
      ? response.data({ removed: true }, requestId)
      : response.error('Worker not found', requestId);
  return manager.unregisterWorkerDurable
    ? manager.unregisterWorkerDurable(command.workerId, context.clientId).then(complete)
    : complete(manager.unregisterWorker(command.workerId));
}

interface WorkerLifetimeStats {
  readonly totalProcessed: number;
  readonly totalFailed: number;
  readonly activeJobs: number;
}

function workerListResponse(
  workers: Worker[],
  requestId?: string,
  lifetime?: WorkerLifetimeStats
): Response {
  const now = Date.now();
  const active = workers.filter((worker) => computeWorkerStatus(worker.lastSeen, now) === 'active');
  return response.data(
    {
      workers: workers.map((worker) => ({
        id: worker.id,
        name: worker.name,
        queues: worker.queues,
        concurrency: worker.concurrency,
        hostname: worker.hostname,
        pid: worker.pid,
        status: computeWorkerStatus(worker.lastSeen, now),
        registeredAt: worker.registeredAt,
        lastSeen: worker.lastSeen,
        activeJobs: worker.activeJobs,
        processedJobs: worker.processedJobs,
        failedJobs: worker.failedJobs,
        currentJob: worker.currentJob,
        uptime: now - worker.registeredAt,
      })),
      stats: {
        total: workers.length,
        active: active.length,
        totalProcessed:
          lifetime?.totalProcessed ??
          workers.reduce((sum, worker) => sum + worker.processedJobs, 0),
        totalFailed:
          lifetime?.totalFailed ?? workers.reduce((sum, worker) => sum + worker.failedJobs, 0),
        activeJobs:
          lifetime?.activeJobs ?? workers.reduce((sum, worker) => sum + worker.activeJobs, 0),
        concurrencySlots: active.reduce((sum, worker) => sum + worker.concurrency, 0),
      },
    },
    requestId
  );
}

export function handleListWorkers(
  _command: ListWorkersCommand,
  context: HandlerContext,
  requestId?: string
): Response | Promise<Response> {
  const manager = context.queueManager as DurableWorkerManager;
  return manager.listWorkersDurable
    ? manager.listWorkersDurable().then((workers) => workerListResponse(workers, requestId))
    : workerListResponse(manager.workerManager.list(), requestId, manager.workerManager.getStats());
}
