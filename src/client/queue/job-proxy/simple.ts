import { Job } from '../../job';
import type { ChangePriorityOpts } from '../../types';
import { removeJobDeduplicationKey } from '../../jobDeduplication';
import { waitJobUntilFinished } from '../../jobWait';
import { getSharedManager } from '../../manager';
import { jobId } from '../../../domain/types/job';
import { buildFailCommand, failEmbeddedArgs } from '../failWire';
// Argument checks and reply outcomes shared with every job object (commandArgs.ts).
import * as args from '../commandArgs';
import type { SimpleJobContext } from '../types/job';
import { runInBackground, sendInBackground } from '../backgroundCommand';
import { computeSimpleDependencies } from './dependencies';
import { reflectFields } from './reflection';
import { serializeReturnvalue } from '../jobMetadata';
import { assertFlowTcpOk } from '../../flowJobTypes';
import { sendJobStreamChunk } from '../operations/jobStream';
export function createSimpleJob<T, R = unknown, N extends string = string>(
  id: string,
  name: N,
  data: T,
  timestamp: number,
  ctx: SimpleJobContext
): Job<T, R, N> {
  const { queueName, embedded, tcp, meta } = ctx;
  const reflected = reflectFields(id, queueName, meta);
  const attemptsMade = meta?.attemptsMade ?? 0;
  const attemptsStarted = meta?.attemptsStarted ?? attemptsMade;
  const progress = meta?.progress ?? 0;
  const stalledCounter = meta?.stalledCounter ?? 0;
  const job: Job<T, R, N> = {
    id,
    name,
    data,
    queueName,
    attemptsMade,
    timestamp,
    progress,
    delay: reflected.delay,
    processedOn: meta?.processedOn,
    finishedOn: meta?.finishedOn,
    stacktrace: reflected.stacktrace,
    returnvalue: reflected.returnvalue as R | undefined,
    failedReason: reflected.failedReason,
    stalledCounter,
    priority: reflected.priority,
    parent: reflected.parent,
    parentKey: reflected.parentKey,
    opts: reflected.opts,
    token: undefined,
    processedBy: meta?.processedBy,
    deduplicationId: reflected.deduplicationId,
    repeatJobKey: reflected.repeatJobKey,
    attemptsStarted,
    updateProgress: async (progress, message) => {
      const update = args.progressUpdate(progress, message);
      if (embedded) {
        await getSharedManager().updateProgress(jobId(id), update.progress, update.message);
        return;
      }
      if (tcp) args.assertProgressUpdated(await tcp.send({ cmd: 'Progress', id, ...update }));
    },
    log: async (message) => {
      if (embedded) {
        getSharedManager().addLog(jobId(id), message);
        return;
      }
      if (tcp) args.assertLogAdded(await tcp.send({ cmd: 'AddLog', id, message }));
    },
    stream: (chunkData, opts) =>
      sendJobStreamChunk({ embedded: embedded ?? false, tcp: tcp ?? null }, id, chunkData, opts),
    getState: () => ctx.getJobState(id),
    remove: (_opts) => ctx.removeAsync(id),
    retry: (_state, _opts) => ctx.retryJob(id),
    getChildrenValues: <R = unknown>() => ctx.getChildrenValues(id) as Promise<Record<string, R>>,
    isWaiting: async () => (await ctx.getJobState(id)) === 'waiting',
    isActive: async () => (await ctx.getJobState(id)) === 'active',
    isDelayed: async () => (await ctx.getJobState(id)) === 'delayed',
    isCompleted: async () => (await ctx.getJobState(id)) === 'completed',
    isFailed: async () => (await ctx.getJobState(id)) === 'failed',
    isWaitingChildren: async () => (await ctx.getJobState(id)) === 'waiting-children',
    updateData: async (newData) => {
      if (embedded)
        args.requireDataUpdated(await getSharedManager().updateJobData(jobId(id), newData));
      else if (tcp) assertFlowTcpOk(await tcp.send({ cmd: 'Update', id, data: newData }), 'Update');
      job.data = newData;
    },
    promote: async () => {
      if (embedded) {
        await getSharedManager().promote(jobId(id));
        return;
      }
      if (tcp) args.assertPromoted(await tcp.send({ cmd: 'Promote', id }));
    },
    changeDelay: async (delay) => {
      args.assertJobDelay(delay);
      // A job that cannot be changed is not changed (2.9.10); an invalid delay throws.
      if (embedded) {
        await getSharedManager().changeDelay(jobId(id), delay);
        return;
      }
      if (tcp) args.assertDelayChanged(await tcp.send({ cmd: 'ChangeDelay', id, delay }));
    },
    changePriority: async (opts: ChangePriorityOpts) => {
      const priority = opts.priority ?? 0;
      if (embedded) {
        await getSharedManager().changePriority(jobId(id), priority, opts.lifo);
        return;
      }
      if (tcp) {
        args.assertPriorityChanged(
          await tcp.send({ cmd: 'ChangePriority', id, priority, lifo: opts.lifo })
        );
      }
    },
    extendLock: async (token, duration) => {
      args.assertLockExtension(duration);
      if (embedded) {
        const ok = await getSharedManager().extendLock(jobId(id), token, duration);
        return ok ? duration : 0;
      }
      if (!tcp) return 0;
      const response = await tcp.send({ cmd: 'ExtendLock', id, token, duration });
      return args.lockExtensionResult(response, duration);
    },
    clearLogs: async (keepLogs) => {
      if (embedded) {
        getSharedManager().clearLogs(jobId(id), keepLogs);
        return;
      }
      if (tcp) args.assertLogsCleared(await tcp.send({ cmd: 'ClearLogs', id, keepLogs }));
    },
    getDependencies: () => computeSimpleDependencies(id, queueName, embedded, tcp),
    getDependenciesCount: async () => {
      const dependencies = await computeSimpleDependencies(id, queueName, embedded, tcp);
      return {
        processed: Object.keys(dependencies.processed).length,
        unprocessed: dependencies.unprocessed.length,
      };
    },
    toJSON: () => ({
      id,
      name,
      data: job.data,
      opts: reflected.opts,
      progress,
      delay: reflected.delay,
      timestamp,
      attemptsMade,
      stacktrace: reflected.stacktrace,
      returnvalue: reflected.returnvalue as R | undefined,
      failedReason: reflected.failedReason,
      processedOn: meta?.processedOn,
      finishedOn: meta?.finishedOn,
      queueQualifiedName: `bull:${queueName}`,
      parentKey: reflected.parentKey,
    }),
    asJSON: () => ({
      id,
      name,
      data: JSON.stringify(job.data),
      opts: JSON.stringify(reflected.opts),
      progress: String(progress),
      delay: String(reflected.delay),
      timestamp: String(timestamp),
      attemptsMade: String(attemptsMade),
      stacktrace: reflected.stacktrace ? JSON.stringify(reflected.stacktrace) : null,
      returnvalue: serializeReturnvalue(reflected.returnvalue),
      failedReason: reflected.failedReason,
      processedOn: meta?.processedOn === undefined ? undefined : String(meta.processedOn),
      finishedOn: meta?.finishedOn === undefined ? undefined : String(meta.finishedOn),
      parentKey: reflected.parentKey,
    }),
    moveToCompleted: async (returnValue, token) => {
      if (embedded) {
        await getSharedManager().ack(jobId(id), returnValue, token);
        return null;
      }
      if (tcp) {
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
    },
    moveToFailed: async (error, token) => {
      if (embedded) {
        await getSharedManager().fail(jobId(id), ...failEmbeddedArgs(error, token));
        return;
      }
      if (tcp) {
        const response = await tcp.send(buildFailCommand(id, error, token));
        if (response.ok !== true) {
          throw new Error(typeof response.error === 'string' ? response.error : 'FAIL failed');
        }
      }
    },
    moveToWait: async (token) => {
      if (embedded) {
        const manager = getSharedManager();
        const state = await manager.getJobState(jobId(id));
        if (state === 'active') return await manager.moveActiveToWait(jobId(id), token);
        if (state === 'delayed') return await manager.promote(jobId(id));
        if (state === 'failed') {
          const job = await manager.getJob(jobId(id));
          return job ? manager.retryDlq(job.queue, jobId(id)) > 0 : false;
        }
        return state === 'waiting' || state === 'prioritized';
      }
      if (!tcp) return false;
      const response = await tcp.send({
        cmd: 'MoveToWait',
        id,
        ...(token === undefined ? {} : { token }),
      });
      if (response.ok === false && /token/i.test(String(response.error))) {
        throw new Error(typeof response.error === 'string' ? response.error : 'Invalid lock token');
      }
      return response.ok === true;
    },
    moveToDelayed: async (targetTimestamp, token) => {
      const delay = args.delayUntil(targetTimestamp);
      if (embedded) return void (await getSharedManager().moveToDelayed(jobId(id), delay, token));
      if (!tcp) return;
      const response = await tcp.send({
        cmd: 'MoveToDelayed',
        id,
        delay,
        ...(token === undefined ? {} : { token }),
      });
      if (response.ok !== true) {
        throw new Error(
          typeof response.error === 'string' ? response.error : 'MoveToDelayed failed'
        );
      }
    },
    moveToWaitingChildren: async (token, opts) => {
      if (embedded) return await getSharedManager().moveToWaitingChildren(jobId(id), token, opts);
      if (!tcp) return false;
      const response = await tcp.send({
        cmd: 'MoveToWaitingChildren',
        id,
        ...(token === undefined ? {} : { token }),
        ...(opts?.child ? { child: opts.child } : {}),
      });
      if (response.ok !== true) {
        if (typeof response.error === 'string' && response.error !== 'Job is not active') {
          throw new Error(response.error);
        }
        return false;
      }
      return (response.data as { moved?: boolean } | undefined)?.moved ?? true;
    },
    waitUntilFinished: (queueEvents, ttl) =>
      waitJobUntilFinished(ctx, id, queueEvents, ttl) as Promise<R>,
    discard: () => {
      // Not awaited (sync API); a failure is reported by backgroundCommand.ts.
      const reporting = { name: queueName };
      if (embedded) runInBackground(reporting, 'Discard', getSharedManager().discard(jobId(id)));
      else sendInBackground({ ...reporting, tcp: tcp ?? null }, { cmd: 'Discard', id });
    },
    getFailedChildrenValues: async () => {
      if (embedded) return await getSharedManager().getFailedChildrenValues(jobId(id));
      if (!tcp) return {};
      const response = await tcp.send({ cmd: 'GetFailedChildrenValues', id });
      assertFlowTcpOk(response, 'GetFailedChildrenValues');
      return (response.values as Record<string, string> | undefined) ?? {};
    },
    getIgnoredChildrenFailures: async () => {
      if (embedded) return await getSharedManager().getIgnoredChildrenFailures(jobId(id));
      if (!tcp) return {};
      const response = await tcp.send({ cmd: 'GetIgnoredChildrenFailures', id });
      assertFlowTcpOk(response, 'GetIgnoredChildrenFailures');
      return (response.values as Record<string, string> | undefined) ?? {};
    },
    removeChildDependency: async () => {
      if (embedded) return await getSharedManager().removeChildDependency(jobId(id));
      if (!tcp) return false;
      const response = await tcp.send({ cmd: 'RemoveChildDependency', id });
      assertFlowTcpOk(response, 'RemoveChildDependency');
      return (response.removed as boolean | undefined) ?? false;
    },
    removeDeduplicationKey: () => removeJobDeduplicationKey(id, embedded ?? false, tcp),
    removeUnprocessedChildren: async () => {
      if (embedded) return void (await getSharedManager().removeUnprocessedChildren(jobId(id)));
      if (!tcp) return;
      const response = await tcp.send({ cmd: 'RemoveUnprocessedChildren', id });
      assertFlowTcpOk(response, 'RemoveUnprocessedChildren');
    },
  };
  return Object.setPrototypeOf(job, Job.prototype) as Job<T, R, N>;
}
