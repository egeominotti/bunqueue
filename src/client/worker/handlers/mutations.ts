import { jobId, type Job as InternalJob } from '../../../domain/types/job';
import { getSharedManager } from '../../manager';
import type { ChangePriorityOpts } from '../../types';
import type { TcpConnection } from '../types';
import { assertFlowTcpOk } from '../../flowJobTypes';
import { removeJob } from '../../jobRemoval';
import {
  assertJobDelay,
  assertLockExtension,
  assertLogsCleared,
  assertPriorityChanged,
  assertPromoted,
  delayUntil,
  lockExtensionResult,
  requireDataUpdated,
  requireDelayChanged,
} from '../../queue/commandArgs';

function tokenError(response: Record<string, unknown>): Error | null {
  if (response.ok === false && /token/i.test(String(response.error))) {
    return new Error(typeof response.error === 'string' ? response.error : 'Invalid lock token');
  }
  return null;
}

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
): (id: string) => Promise<void> {
  const { internalJob, token, onTransitionApplied } = options;
  return async (id: string) => {
    if (embedded) {
      const manager = getSharedManager();
      const state = await manager.getJobState(jobId(id));
      if (state === 'failed') {
        const count = manager.retryDlq(internalJob.queue, jobId(id));
        if (count === 0) throw new Error(`Job ${id} is failed but not present in DLQ`);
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
    const error = tokenError(response);
    if (error) throw error;
    const moved = response.ok === true;
    if (moved) onTransitionApplied?.();
    return moved;
  };
}

export function createMoveToDelayedHandler(
  embedded: boolean,
  tcp: TcpConnection | null,
  onTransitionApplied?: () => void
): (id: string, timestamp: number, token?: string) => Promise<void> {
  return async (id: string, timestamp: number, token?: string) => {
    const delay = delayUntil(timestamp);
    if (embedded) {
      const moved = await getSharedManager().moveToDelayed(jobId(id), delay, token);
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
    const error = tokenError(response);
    if (error) throw error;
    if (response.ok !== true) {
      if (typeof response.error === 'string' && response.error !== 'Job is not active') {
        throw new Error(response.error);
      }
      return false;
    }
    const moved = (response.data as { moved?: boolean } | undefined)?.moved ?? true;
    if (moved) onTransitionApplied?.();
    return moved;
  };
}
