import type { EventEmitter } from 'node:events';
import { jobId, type Job as DomainJob } from '../../../domain/types/job';
import { getSharedManager, type SharedManager } from '../../manager';
import { createPublicJob } from '../../jobConversion';
import { waitJobUntilFinished } from '../../jobWait';
import { buildFailCommand, failEmbeddedArgs } from '../../queue/failWire';
import {
  assertJobDelay,
  assertLockExtension,
  delayUntil,
  progressUpdate,
  requireDataUpdated,
  requireDelayChanged,
} from '../../queue/commandArgs';
import type { FlowJobData, Job } from '../../types';
import type { TcpConnectionPool } from '../../tcpPool';
import { safeEmitWorkerEvent } from '../../worker/safeEmit';
import {
  createChangeDelayHandler,
  createChangePriorityHandler,
  createClearLogsHandler,
  createDiscardHandler,
  createExtendLockHandler,
  createGetChildrenValuesHandler,
  createGetDependenciesCountHandler,
  createGetDependenciesHandler,
  createGetFailedChildrenValuesHandler,
  createGetIgnoredChildrenFailuresHandler,
  createGetStateHandler,
  createLogHandler,
  createMoveToDelayedHandler,
  createMoveToWaitHandler,
  createMoveToWaitingChildrenHandler,
  createProgressHandler,
  createPromoteHandler,
  createRemoveChildDependencyHandler,
  createRemoveDeduplicationKeyHandler,
  createRemoveHandler,
  createRemoveUnprocessedChildrenHandler,
  createRetryHandler,
  createUpdateDataHandler,
  createWaitUntilFinishedHandler,
} from '../../worker/processorHandlers';

function createCustomManagerEventJob(
  domainJob: DomainJob,
  manager: SharedManager,
  emitter: EventEmitter,
  token?: string
): Job {
  const getDeps = async () => {
    const processed: Record<string, unknown> = {};
    const unprocessed: string[] = [];
    for (const childId of domainJob.childrenIds ?? []) {
      const state = await manager.getJobState(childId);
      const result = state === 'completed' ? manager.getResult(childId) : undefined;
      const key = `${domainJob.queue}:${String(childId)}`;
      if (state === 'completed' || state === 'failed') processed[key] = result ?? null;
      else unprocessed.push(key);
    }
    return { processed, unprocessed };
  };
  const jobHolder: { current: Job | null } = { current: null };
  const publicJob = createPublicJob({
    job: domainJob,
    name: domainJob.name,
    token,
    updateProgress: async (id, progress) => {
      const update = progressUpdate(progress);
      await manager.updateProgress(jobId(id), update.progress, update.message);
      if (jobHolder.current) {
        safeEmitWorkerEvent(
          emitter,
          'progress',
          'progress-listener',
          id,
          jobHolder.current,
          progress
        );
      }
    },
    log: async (id, message) => {
      manager.addLog(jobId(id), message);
      if (jobHolder.current) {
        safeEmitWorkerEvent(emitter, 'log', 'log-listener', id, jobHolder.current, message);
      }
    },
    getState: async (id) =>
      (await manager.getJobState(jobId(id))) as Awaited<ReturnType<Job['getState']>>,
    getChildrenValues: (id) => manager.getChildrenValues(jobId(id)),
    getFailedChildrenValues: (id) => manager.getFailedChildrenValues(jobId(id)),
    getIgnoredChildrenFailures: (id) => manager.getIgnoredChildrenFailures(jobId(id)),
    removeChildDependency: (id) => manager.removeChildDependency(jobId(id)),
    removeUnprocessedChildren: (id) => manager.removeUnprocessedChildren(jobId(id)),
    remove: async (id) => {
      const targetId = jobId(id);
      if (await manager.cancel(targetId)) return;
      const state = await manager.getJobState(targetId);
      if (state === 'unknown') return;
      throw new Error(`Job ${id} cannot be removed (current state: ${state})`);
    },
    retry: async (id) => {
      const targetId = jobId(id);
      const state = await manager.getJobState(targetId);
      if (state === 'failed') {
        if (manager.retryDlq(domainJob.queue, targetId) === 0) {
          throw new Error(`Job ${id} is failed but not present in DLQ`);
        }
        return;
      }
      if (state === 'active') {
        if (!(await manager.moveActiveToWait(targetId, token))) {
          throw new Error(`Failed to retry active job ${id}`);
        }
        return;
      }
      if (state === 'waiting' || state === 'prioritized' || state === 'delayed') return;
      throw new Error(`Cannot retry job ${id} from state '${state}'`);
    },
    updateData: async (id, data) =>
      requireDataUpdated(await manager.updateJobData(jobId(id), data)),
    promote: async (id) => void (await manager.promote(jobId(id))),
    changeDelay: async (id, delay) => {
      assertJobDelay(delay);
      requireDelayChanged(await manager.changeDelay(jobId(id), delay));
    },
    changePriority: async (id, opts) =>
      void (await manager.changePriority(jobId(id), opts.priority, opts.lifo)),
    extendLock: async (id, token, duration) => {
      assertLockExtension(duration);
      return (await manager.extendLock(jobId(id), token, duration)) ? duration : 0;
    },
    clearLogs: async (id, keepLogs) => void manager.clearLogs(jobId(id), keepLogs),
    moveToWait: (id, token) => manager.moveActiveToWait(jobId(id), token),
    moveToDelayed: async (id, timestamp, token) => {
      const delay = delayUntil(timestamp);
      if (!(await manager.moveToDelayed(jobId(id), delay, token))) {
        throw new Error(`Failed to move job ${id} to delayed`);
      }
    },
    moveToWaitingChildren: (id, token, opts) =>
      manager.moveToWaitingChildren(jobId(id), token, opts),
    waitUntilFinished: (id, queueEvents, ttl) =>
      waitJobUntilFinished({ embedded: true, tcp: null, manager }, id, queueEvents, ttl),
    discard: (id) => {
      void manager.discard(jobId(id)).catch(() => undefined);
    },
    getDependencies: () => getDeps(),
    getDependenciesCount: async () => {
      const deps = await getDeps();
      return {
        processed: Object.keys(deps.processed).length,
        unprocessed: deps.unprocessed.length,
      };
    },
    removeDeduplicationKey: (id) => manager.removeJobDeduplicationKey(id),
    moveToCompleted: async (id, returnValue, token) => {
      await manager.ack(jobId(id), returnValue, token);
      return null;
    },
    moveToFailed: async (id, error, token) => {
      await manager.fail(jobId(id), ...failEmbeddedArgs(error, token));
    },
  });
  jobHolder.current = publicJob;
  return publicJob;
}

/** Build a live PublicJob for SandboxedWorker events, honoring any custom embedded manager. */
export function buildSandboxedEventJob(
  domainJob: DomainJob,
  tcp: TcpConnectionPool | null,
  customManager: SharedManager | null,
  emitter: EventEmitter,
  token?: string
): Job {
  if (!tcp && customManager) {
    return createCustomManagerEventJob(domainJob, customManager, emitter, token);
  }
  const embedded = !tcp;
  const moveToCompleted = async (
    id: string,
    returnValue: unknown,
    token?: string
  ): Promise<unknown> => {
    if (embedded) await getSharedManager().ack(jobId(id), returnValue, token);
    else if (tcp) {
      const response = await tcp.send({
        cmd: 'ACK',
        id,
        result: returnValue,
        ...(token === undefined ? {} : { token }),
      });
      if (response.ok !== true) {
        throw new Error(typeof response.error === 'string' ? response.error : 'ACK failed');
      }
    }
    return null;
  };
  const moveToFailed = async (id: string, error: Error, token?: string): Promise<void> => {
    if (embedded) await getSharedManager().fail(jobId(id), ...failEmbeddedArgs(error, token));
    else if (tcp) {
      const response = await tcp.send(buildFailCommand(id, error, token));
      if (response.ok !== true) {
        throw new Error(typeof response.error === 'string' ? response.error : 'FAIL failed');
      }
    }
  };
  const jobHolder: { current: Job<FlowJobData> | null } = { current: null };
  const publicJob = createPublicJob({
    job: domainJob,
    name: domainJob.name,
    token,
    updateProgress: createProgressHandler(embedded, tcp, emitter, jobHolder),
    log: createLogHandler(embedded, tcp, emitter, jobHolder),
    getState: createGetStateHandler(embedded, tcp),
    getChildrenValues: createGetChildrenValuesHandler(embedded, tcp),
    getFailedChildrenValues: createGetFailedChildrenValuesHandler(embedded, tcp),
    getIgnoredChildrenFailures: createGetIgnoredChildrenFailuresHandler(embedded, tcp),
    removeChildDependency: createRemoveChildDependencyHandler(embedded, tcp),
    removeUnprocessedChildren: createRemoveUnprocessedChildrenHandler(embedded, tcp),
    remove: createRemoveHandler(embedded, tcp),
    retry: createRetryHandler(embedded, tcp, { internalJob: domainJob, token }),
    updateData: createUpdateDataHandler(embedded, tcp),
    promote: createPromoteHandler(embedded, tcp),
    changeDelay: createChangeDelayHandler(embedded, tcp),
    changePriority: createChangePriorityHandler(embedded, tcp),
    extendLock: createExtendLockHandler(embedded, tcp),
    clearLogs: createClearLogsHandler(embedded, tcp),
    moveToWait: createMoveToWaitHandler(embedded, tcp),
    moveToDelayed: createMoveToDelayedHandler(embedded, tcp),
    moveToWaitingChildren: createMoveToWaitingChildrenHandler(embedded, tcp),
    waitUntilFinished: createWaitUntilFinishedHandler(embedded, tcp),
    discard: createDiscardHandler(embedded, tcp),
    getDependencies: createGetDependenciesHandler(embedded, tcp, domainJob),
    getDependenciesCount: createGetDependenciesCountHandler(embedded, tcp, domainJob),
    removeDeduplicationKey: createRemoveDeduplicationKeyHandler(embedded, tcp),
    moveToCompleted,
    moveToFailed,
  });
  jobHolder.current = publicJob as Job<FlowJobData>;
  return publicJob;
}
