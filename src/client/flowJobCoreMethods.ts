import { jobId } from '../domain/types/job';
import type { ChangePriorityOpts } from './types';
import { getSharedManager } from './manager';
import { getFlowDependencies } from './flowJobDependencies';
import { assertFlowTcpOk, type FlowJobRuntime } from './flowJobTypes';
import { removeJob } from './jobRemoval';
import {
  assertDelayChanged,
  assertJobDelay,
  assertLockExtension,
  assertPriorityChanged,
  assertProgressUpdated,
  assertPromoted,
  lockExtensionResult,
  progressUpdate,
  requireDataUpdated,
} from './queue/commandArgs';

/** Core state, mutation, and dependency methods exposed by a FlowProducer Job. */
export function buildFlowJobCoreMethods(runtime: FlowJobRuntime) {
  const { id, queueName, callbacks, embedded, tcp, getState } = runtime;
  return {
    updateProgress: async (progress: number | object) => {
      if (callbacks?.updateProgress) return callbacks.updateProgress(id, progress);
      const update = progressUpdate(progress);
      if (embedded) {
        return void (await getSharedManager().updateProgress(
          jobId(id),
          update.progress,
          update.message
        ));
      }
      if (!tcp) return;
      assertProgressUpdated(await tcp.send({ cmd: 'Progress', id, ...update }));
    },
    log: async (message: string) => {
      if (callbacks?.log) return callbacks.log(id, message);
      if (embedded) return void getSharedManager().addLog(jobId(id), message);
      if (!tcp) return;
      assertFlowTcpOk(await tcp.send({ cmd: 'AddLog', id, message }), 'AddLog');
    },
    getState,
    // The Queue's removal rule (src/client/jobRemoval.ts): resolves when removed or
    // missing, rejects naming the state for a job Cancel refuses (active, failed).
    remove: async () => {
      if (callbacks?.remove) return callbacks.remove(id);
      await removeJob(embedded, tcp, id);
    },
    retry: async () => {
      if (callbacks?.retry) return callbacks.retry(id);
      if (embedded) {
        const manager = getSharedManager();
        const state = await manager.getJobState(jobId(id));
        if (state === 'failed') {
          if (manager.retryDlq(queueName, jobId(id)) === 0) {
            throw new Error(`Job ${id} is failed but not present in DLQ`);
          }
          return;
        }
        if (state === 'active') {
          if (!(await manager.moveActiveToWait(jobId(id)))) {
            throw new Error(`Failed to retry active job ${id}`);
          }
          return;
        }
        if (state === 'waiting' || state === 'prioritized' || state === 'delayed') return;
        throw new Error(`Cannot retry job ${id} from state '${state}'`);
      }
      if (!tcp) return;
      assertFlowTcpOk(await tcp.send({ cmd: 'MoveToWait', id }), 'MoveToWait');
    },
    getChildrenValues: async <R = unknown>() => {
      if (embedded) {
        return (await getSharedManager().getChildrenValues(jobId(id))) as Record<string, R>;
      }
      if (!tcp) return {};
      const response = await tcp.send({ cmd: 'GetChildrenValues', id });
      assertFlowTcpOk(response, 'GetChildrenValues');
      const values =
        (response as { data?: { values?: Record<string, unknown> } }).data?.values ?? {};
      return values as Record<string, R>;
    },
    isWaiting: async () => (await getState()) === 'waiting',
    isActive: async () => (await getState()) === 'active',
    isDelayed: async () => (await getState()) === 'delayed',
    isCompleted: async () => (await getState()) === 'completed',
    isFailed: async () => (await getState()) === 'failed',
    isWaitingChildren: async () => (await getState()) === 'waiting-children',
    updateData: async (data: unknown) => {
      if (callbacks?.updateData) return callbacks.updateData(id, data);
      if (embedded)
        return requireDataUpdated(await getSharedManager().updateJobData(jobId(id), data));
      if (!tcp) return;
      assertFlowTcpOk(await tcp.send({ cmd: 'Update', id, data }), 'Update');
    },
    promote: async () => {
      if (callbacks?.promote) return callbacks.promote(id);
      if (embedded) return void (await getSharedManager().promote(jobId(id)));
      if (!tcp) return;
      // A job that is not delayed stays as it is, as in embedded mode.
      assertPromoted(await tcp.send({ cmd: 'Promote', id }));
    },
    changeDelay: async (delay: number) => {
      assertJobDelay(delay);
      if (callbacks?.changeDelay) return callbacks.changeDelay(id, delay);
      // A job that cannot be changed is not changed (2.9.10 embedded); an invalid delay throws.
      if (embedded) return void (await getSharedManager().changeDelay(jobId(id), delay));
      if (!tcp) return;
      assertDelayChanged(await tcp.send({ cmd: 'ChangeDelay', id, delay }));
    },
    changePriority: async (opts: ChangePriorityOpts) => {
      const priority = opts.priority ?? 0;
      if (callbacks?.changePriority) {
        return callbacks.changePriority(id, { priority, lifo: opts.lifo });
      }
      if (embedded) {
        return void (await getSharedManager().changePriority(jobId(id), priority, opts.lifo));
      }
      if (!tcp) return;
      // A job that is not queued is not changed, as in embedded mode; anything else throws.
      assertPriorityChanged(
        await tcp.send({ cmd: 'ChangePriority', id, priority, lifo: opts.lifo })
      );
    },
    extendLock: async (token: string, duration: number) => {
      assertLockExtension(duration);
      if (embedded) {
        return (await getSharedManager().extendLock(jobId(id), token, duration)) ? duration : 0;
      }
      if (!tcp) return 0;
      // A missing lease is 0, as embedded; any other broker rejection throws.
      return lockExtensionResult(
        await tcp.send({ cmd: 'ExtendLock', id, token, duration }),
        duration
      );
    },
    clearLogs: async (keepLogs?: number) => {
      if (callbacks?.clearLogs) return callbacks.clearLogs(id, keepLogs);
      if (embedded) return void getSharedManager().clearLogs(jobId(id), keepLogs);
      if (!tcp) return;
      assertFlowTcpOk(await tcp.send({ cmd: 'ClearLogs', id, keepLogs }), 'ClearLogs');
    },
    getDependencies: () => getFlowDependencies(id, queueName, embedded, tcp),
    getDependenciesCount: async () => {
      const dependencies = await getFlowDependencies(id, queueName, embedded, tcp);
      return {
        processed: Object.keys(dependencies.processed).length,
        unprocessed: dependencies.unprocessed.length,
      };
    },
  };
}
