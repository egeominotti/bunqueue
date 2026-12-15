import { jobId, type Job as InternalJob } from '../../../domain/types/job';
import { getSharedManager } from '../../manager';
import type { ChangePriorityOpts } from '../../types';
import type { MoveToDelayedOpts, RetryJobOpts } from '../../types/job';
import type { TcpConnection } from '../types';
import { assertFlowTcpOk } from '../../flowJobTypes';
import { removeJob } from '../../jobRemoval';
import { buildMoveToDelayedWireOpts, buildRetryWireOpts } from '../../queue/jobMetadata';
import {
  assertJobDelay,
  assertLockExtension,
  assertLogsCleared,
  assertPriorityChanged,
  assertPromoted,
  delayUntil,
  lockExtensionResult,
  moveToWaitResult,
  moveToWaitingChildrenResult,
  requireDataUpdated,
  requireDelayChanged,
} from '../../queue/commandArgs';

/** `job.remove()` of a processor job: the Queue's rule (src/client/jobRemoval.ts). */
export function createRemoveHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string) => Promise<void> {
  return (id: string) => removeJob(embedded, tcp, id);
}

export function createRetryHandler(
  embedded: boolean,
  tcp: TcpConnection | null,
  options: { internalJob: InternalJob; token?: string; onTransitionApplied?: () => void }
): (id: string, state?: 'completed' | 'failed', opts?: RetryJobOpts) => Promise<void> {
  const { internalJob, token, onTransitionApplied } = options;
  return async (id: string, targetState?: 'completed' | 'failed', opts?: RetryJobOpts) => {
    const wireOpts = buildRetryWireOpts(opts);
    if (embedded) {
      const manager = getSharedManager();
      const state = await manager.getJobState(jobId(id));
      if (state === 'failed') {
        if (targetState === 'completed') {
          throw new Error(`Cannot retry job ${id} from state 'failed'`);
        }
        const count = manager.retryDlq(internalJob.queue, jobId(id), undefined, wireOpts);
        if (count === 0) throw new Error(`Job ${id} is failed but not present in DLQ`);
        onTransitionApplied?.();
        return;
      }
      if (state === 'completed' && targetState === 'completed') {
        const count = manager.retryCompleted(internalJob.queue, jobId(id), wireOpts);
        if (count === 0) throw new Error(`Completed job ${id} cannot be retried`);
        onTransitionApplied?.();
        return;
      }
      if (state === 'active') {
        const ok = await manager.moveActiveToWait(jobId(id), token);
        if (!ok) throw new Error(`Failed to retry active job ${id}`);
        onTransitionApplied?.();
        return;
      }
      if (state === 'waiting' || state === 'prioritized' || state === 'delayed') return;
      throw new Error(`Cannot retry job ${id} from state '${state}'`);
    }
    if (!tcp) return;
    const response = await tcp.send({
      cmd: 'MoveToWait',
      id,
      ...(token === undefined ? {} : { token }),
      ...(targetState !== undefined ? { state: targetState } : {}),
      ...wireOpts,
    });
    if (response.ok !== true) {
      const error = typeof response.error === 'string' ? response.error : 'retry failed';
      throw new Error(error);
    }
    onTransitionApplied?.();
  };
}

export function createUpdateDataHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string, data: unknown) => Promise<void> {
  return async (id: string, data: unknown) => {
    if (embedded) {
      requireDataUpdated(await getSharedManager().updateJobData(jobId(id), data));
      return;
    }
    if (!tcp) return;
    assertFlowTcpOk(await tcp.send({ cmd: 'Update', id, data }), 'Update');
  };
}

export function createPromoteHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string) => Promise<void> {
  return async (id: string) => {
    if (embedded) {
      await getSharedManager().promote(jobId(id));
      return;
    }
    if (!tcp) return;
    assertPromoted(await tcp.send({ cmd: 'Promote', id }));
  };
}

export function createChangeDelayHandler(
  embedded: boolean,
  tcp: TcpConnection | null,
  token?: string,
  onTransitionApplied?: () => void
): (id: string, delay: number) => Promise<void> {
  return async (id: string, delay: number) => {
    assertJobDelay(delay);
    if (embedded) {
      // The broker's message, as over TCP (it used to be "Failed to change delay ...").
      requireDelayChanged(await getSharedManager().changeDelay(jobId(id), delay, token));
      onTransitionApplied?.();
      return;
    }
    if (!tcp) return;
    assertFlowTcpOk(
      await tcp.send({
        cmd: 'ChangeDelay',
        id,
        delay,
        ...(token === undefined ? {} : { token }),
      }),
      'ChangeDelay'
    );
    onTransitionApplied?.();
  };
}

export function createChangePriorityHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string, options: ChangePriorityOpts) => Promise<void> {
  return async (id: string, options: ChangePriorityOpts) => {
    const priority = options.priority ?? 0;
    if (embedded) {
      await getSharedManager().changePriority(jobId(id), priority, options.lifo);
      return;
    }
    if (!tcp) return;
    assertPriorityChanged(
      await tcp.send({
        cmd: 'ChangePriority',
        id,
        priority,
        lifo: options.lifo,
      })
    );
  };
}

export function createExtendLockHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string, token: string, duration: number) => Promise<number> {
  return async (id: string, token: string, duration: number) => {
    // Both modes: an invalid duration throws, a missing lease resolves 0, and any other
    // broker rejection throws (TCP used to resolve 0 for every rejection).
    assertLockExtension(duration);
    if (embedded) {
      const ok = await getSharedManager().extendLock(jobId(id), token, duration);
      return ok ? duration : 0;
    }
    if (!tcp) return 0;
    const response = await tcp.send({ cmd: 'ExtendLock', id, token, duration });
    return lockExtensionResult(response, duration);
  };
}

export function createClearLogsHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string, keepLogs?: number) => Promise<void> {
  return async (id: string, keepLogs?: number) => {
    if (embedded) {
      getSharedManager().clearLogs(jobId(id), keepLogs);
      return;
    }
    if (!tcp) return;
    assertLogsCleared(await tcp.send({ cmd: 'ClearLogs', id, keepLogs }));
  };
}

export function createMoveToWaitHandler(
  embedded: boolean,
  tcp: TcpConnection | null,
  onTransitionApplied?: () => void
): (id: string, token?: string) => Promise<boolean> {
  return async (id: string, token?: string) => {
    if (embedded) {
      const moved = await getSharedManager().moveActiveToWait(jobId(id), token);
      if (moved) onTransitionApplied?.();
      return moved;
    }
    if (!tcp) return false;
    const response = await tcp.send({
      cmd: 'MoveToWait',
      id,
      ...(token === undefined ? {} : { token }),
    });
    const moved = moveToWaitResult(response);
    if (moved) onTransitionApplied?.();
    return moved;
  };
}

export function createMoveToDelayedHandler(
  embedded: boolean,
  tcp: TcpConnection | null,
  onTransitionApplied?: () => void
): (id: string, timestamp: number, token?: string, opts?: MoveToDelayedOpts) => Promise<void> {
  return async (id: string, timestamp: number, token?: string, opts?: MoveToDelayedOpts) => {
    const delay = delayUntil(timestamp);
    const wireOpts = buildMoveToDelayedWireOpts(opts);
    if (embedded) {
      const moved = await getSharedManager().moveToDelayed(jobId(id), delay, token, wireOpts);
      if (!moved) throw new Error(`Failed to move job ${id} to delayed`);
      onTransitionApplied?.();
      return;
    }
    if (!tcp) return;
    const response = await tcp.send({
      cmd: 'MoveToDelayed',
      id,
      delay,
      ...(token === undefined ? {} : { token }),
      ...wireOpts,
    });
    if (response.ok !== true) {
      throw new Error(
        typeof response.error === 'string' ? response.error : 'Failed to move job to delayed'
      );
    }
    onTransitionApplied?.();
  };
}

export function createMoveToWaitingChildrenHandler(
  embedded: boolean,
  tcp: TcpConnection | null,
  onTransitionApplied?: () => void
): (
  id: string,
  token?: string,
  opts?: { child?: { id: string; queue: string } }
) => Promise<boolean> {
  return async (id: string, token?: string, opts?: { child?: { id: string; queue: string } }) => {
    if (embedded) {
      const moved = await getSharedManager().moveToWaitingChildren(jobId(id), token, opts);
      if (moved) onTransitionApplied?.();
      return moved;
    }
    if (!tcp) return false;
    const response = await tcp.send({
      cmd: 'MoveToWaitingChildren',
      id,
      ...(token === undefined ? {} : { token }),
      ...(opts?.child ? { child: opts.child } : {}),
    });
    const moved = moveToWaitingChildrenResult(response);
    if (moved) onTransitionApplied?.();
    return moved;
  };
}
