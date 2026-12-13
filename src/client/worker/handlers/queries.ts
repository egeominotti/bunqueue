import type { EventEmitter } from 'node:events';
import { jobId } from '../../../domain/types/job';
import { getSharedManager } from '../../manager';
import type { FlowJobData, Job, JobStateType } from '../../types';
import type { TcpConnection } from '../types';
import { assertFlowTcpOk } from '../../flowJobTypes';
import { assertLogAdded, assertProgressUpdated, progressUpdate } from '../../queue/commandArgs';
import { mapJobState } from '../../queue/operations/query';
import { sendJobStreamChunk } from '../../queue/operations/jobStream';
import type { StreamChunkOptions } from '../../../domain/types/jobStream';

export function createProgressHandler<T extends FlowJobData>(
  embedded: boolean,
  tcp: TcpConnection | null,
  emitter: EventEmitter,
  jobHolder: { current: Job<T> | null }
) {
  return async (id: string, progress: number | object, message?: string) => {
    // Checked before sending: the TCP reply is not read, so NaN was dropped silently.
    const update = progressUpdate(progress, message);
    if (embedded) {
      const manager = getSharedManager();
      await manager.updateProgress(jobId(id), update.progress, update.message);
    } else if (tcp) {
      assertProgressUpdated(await tcp.send({ cmd: 'Progress', id, ...update }));
    }
    emitter.emit('progress', jobHolder.current, progress);
  };
}

export function createLogHandler<T extends FlowJobData>(
  embedded: boolean,
  tcp: TcpConnection | null,
  emitter: EventEmitter,
  jobHolder: { current: Job<T> | null }
) {
  return async (id: string, message: string) => {
    if (embedded) {
      const manager = getSharedManager();
      manager.addLog(jobId(id), message);
    } else if (tcp) {
      assertLogAdded(await tcp.send({ cmd: 'AddLog', id, message }));
    }
    emitter.emit('log', jobHolder.current, message);
  };
}

export function createStreamHandler(embedded: boolean, tcp: TcpConnection | null, token?: string) {
  return (id: string, data: unknown, opts?: StreamChunkOptions) =>
    sendJobStreamChunk({ embedded, tcp }, id, data, opts, token);
}

export function createGetStateHandler(embedded: boolean, tcp: TcpConnection | null) {
  return async (id: string): Promise<JobStateType> => {
    if (embedded) {
      const manager = getSharedManager();
      return mapJobState(await manager.getJobState(jobId(id)));
    } else if (tcp) {
      const response = await tcp.send({ cmd: 'GetState', id });
      if (response?.ok !== true) {
        if (typeof response?.error === 'string' && /not found/i.test(response.error)) {
          return 'unknown';
        }
        assertFlowTcpOk(response, 'GetState');
      }
      return mapJobState((response as { state?: string }).state);
    }
    return 'unknown';
  };
}

export function createGetChildrenValuesHandler(embedded: boolean, tcp: TcpConnection | null) {
  return async (id: string): Promise<Record<string, unknown>> => {
    if (embedded) {
      const manager = getSharedManager();
      return manager.getChildrenValues(jobId(id));
    } else if (tcp) {
      const response = await tcp.send({ cmd: 'GetChildrenValues', id });
      assertFlowTcpOk(response, 'GetChildrenValues');
      const data = (response as { data?: { values?: Record<string, unknown> } }).data;
      return data?.values ?? {};
    }
    return {};
  };
}

export function createGetFailedChildrenValuesHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string) => Promise<Record<string, string>> {
  return async (id: string) => {
    if (embedded) {
      const manager = getSharedManager();
      return manager.getFailedChildrenValues(jobId(id));
    }
    if (!tcp) return {};
    const response = await tcp.send({ cmd: 'GetFailedChildrenValues', id });
    assertFlowTcpOk(response, 'GetFailedChildrenValues');
    return (response.values as Record<string, string> | undefined) ?? {};
  };
}

export function createGetIgnoredChildrenFailuresHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string) => Promise<Record<string, string>> {
  return async (id: string) => {
    if (embedded) {
      const manager = getSharedManager();
      return manager.getIgnoredChildrenFailures(jobId(id));
    }
    if (!tcp) return {};
    const response = await tcp.send({ cmd: 'GetIgnoredChildrenFailures', id });
    assertFlowTcpOk(response, 'GetIgnoredChildrenFailures');
    return (response.values as Record<string, string> | undefined) ?? {};
  };
}

export function createRemoveChildDependencyHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string) => Promise<boolean> {
  return async (id: string) => {
    if (embedded) {
      const manager = getSharedManager();
      return manager.removeChildDependency(jobId(id));
    }
    if (!tcp) return false;
    const response = await tcp.send({ cmd: 'RemoveChildDependency', id });
    assertFlowTcpOk(response, 'RemoveChildDependency');
    return (response.removed as boolean | undefined) ?? false;
  };
}

export function createRemoveUnprocessedChildrenHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string) => Promise<void> {
  return async (id: string) => {
    if (embedded) {
      const manager = getSharedManager();
      return manager.removeUnprocessedChildren(jobId(id));
    }
    if (!tcp) return;
    const response = await tcp.send({ cmd: 'RemoveUnprocessedChildren', id });
    assertFlowTcpOk(response, 'RemoveUnprocessedChildren');
  };
}
