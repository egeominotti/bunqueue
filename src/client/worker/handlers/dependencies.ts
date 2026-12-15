import { jobId, type Job as InternalJob } from '../../../domain/types/job';
import { lastFailedReason } from '../../../domain/job/terminal';
import { assertTcpOk } from '../../flowJobTypes';
import {
  countFlowDependencies,
  paginateFlowDependencies,
  type FlowDependencies,
} from '../../flowJobDependencies';
import { removeJobDeduplicationKey } from '../../jobDeduplication';
import { waitJobUntilFinished } from '../../jobWait';
import { getSharedManager, type SharedManager } from '../../manager';
import { mapJobState } from '../../queue/operations/query';
import type { GetDependenciesOpts, JobDependencies, JobDependenciesCount } from '../../types';
import type { PendingTransitionSettlement, TcpConnection } from '../types';

export function createWaitUntilFinishedHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string, queueEvents: unknown, ttl?: number) => Promise<unknown> {
  return (id, queueEvents, ttl) => waitJobUntilFinished({ embedded, tcp }, id, queueEvents, ttl);
}

export function createDiscardHandler(
  embedded: boolean,
  tcp: TcpConnection | null,
  options: {
    token?: string;
    onPending?: (pending: Promise<PendingTransitionSettlement>) => void;
  } = {}
): (id: string) => void {
  let pending: Promise<PendingTransitionSettlement> | null = null;
  return (id: string) => {
    if (pending) return;
    const operation = (async (): Promise<PendingTransitionSettlement> => {
      try {
        if (embedded) {
          const applied = await getSharedManager().discard(jobId(id), options.token);
          return { status: applied ? 'applied' : 'ignored' };
        }
        if (!tcp) return { status: 'failed', error: new Error('Discard: no connection') };
        const response = await tcp.send({
          cmd: 'Discard',
          id,
          ...(options.token === undefined ? {} : { token: options.token }),
        });
        if (response.ok === true) return { status: 'applied' };
        const message = typeof response.error === 'string' ? response.error : 'Discard failed';
        if (/not found|not active|not in processing/i.test(message)) return { status: 'ignored' };
        return { status: 'failed', error: new Error(message) };
      } catch (error) {
        return {
          status: 'failed',
          error: error instanceof Error ? error : new Error(String(error)),
        };
      }
    })();
    pending = operation;
    options.onPending?.(operation);
  };
}

export async function loadManagerFlowDependencies(
  manager: SharedManager,
  internalJob: InternalJob
): Promise<FlowDependencies> {
  const childIds = internalJob.childrenIds ?? [];
  const processed: Record<string, unknown> = {};
  const unprocessed: string[] = [];
  const [f, ig] = await Promise.all([
    manager.getFailedChildrenValues(internalJob.id),
    manager.getIgnoredChildrenFailures(internalJob.id),
  ]);
  const failed: Record<string, string> = { ...f };
  const ignored: Record<string, string> = { ...ig };
  for (const childId of childIds) {
    const [child, state] = await Promise.all([
      manager.getJob(childId),
      manager.getJobState(childId),
    ]);
    const result = state === 'completed' ? manager.getResult(childId) : undefined;
    const failedReason = state === 'failed' && child ? lastFailedReason(child) : undefined;
    const key = `${child?.queue || internalJob.queue}:${String(childId)}`;
    if (state === 'completed' || state === 'failed') {
      processed[key] = result ?? null;
      if (state === 'failed' && !Object.hasOwn(ignored, key) && !Object.hasOwn(failed, key)) {
        failed[key] = failedReason ?? 'Job failed';
      }
    } else {
      unprocessed.push(key);
    }
  }
  return { processed, unprocessed, failed, ignored };
}

async function loadWorkerFlowDependencies(
  embedded: boolean,
  tcp: TcpConnection | null,
  internalJob: InternalJob
): Promise<FlowDependencies> {
  if (embedded) return loadManagerFlowDependencies(getSharedManager(), internalJob);
  const childIds = internalJob.childrenIds ?? [];
  const processed: Record<string, unknown> = {};
  const unprocessed: string[] = [];
  let failed: Record<string, string> = {};
  let ignored: Record<string, string> = {};
  if (tcp) {
    const [fRes, igRes] = await Promise.all([
      tcp.send({ cmd: 'GetFailedChildrenValues', id: String(internalJob.id) }),
      tcp.send({ cmd: 'GetIgnoredChildrenFailures', id: String(internalJob.id) }),
    ]);
    if (fRes?.ok === true) {
      failed = { ...((fRes.values as Record<string, string>) ?? {}) };
    } else if (!(typeof fRes?.error === 'string' && /not found/i.test(fRes.error))) {
      assertTcpOk(fRes, 'GetFailedChildrenValues');
    }
    if (igRes?.ok === true) {
      ignored = { ...((igRes.values as Record<string, string>) ?? {}) };
    } else if (!(typeof igRes?.error === 'string' && /not found/i.test(igRes.error))) {
      assertTcpOk(igRes, 'GetIgnoredChildrenFailures');
    }
  }
  for (const childId of childIds) {
    let state: string = 'unknown';
    let result: unknown;
    let failedReason: string | undefined;
    let childQueue = internalJob.queue;
    if (tcp) {
      const stateResponse = await tcp.send({ cmd: 'GetState', id: String(childId) });
      if (stateResponse?.ok !== true) {
        if (typeof stateResponse?.error === 'string' && /not found/i.test(stateResponse.error)) {
          state = 'unknown';
        } else {
          assertTcpOk(stateResponse, 'GetState');
        }
      } else {
        state = mapJobState((stateResponse as { state?: string }).state);
      }
      const jobResponse = await tcp.send({ cmd: 'GetJob', id: String(childId) });
      if (jobResponse?.ok !== true) {
        if (!(typeof jobResponse?.error === 'string' && /not found/i.test(jobResponse.error))) {
          assertTcpOk(jobResponse, 'GetJob');
        }
      } else {
        const child = jobResponse.job as
          { queue?: string; state?: string; failedReason?: string } | undefined;
        if (child?.queue) childQueue = child.queue;
        if (state === 'unknown' && child?.state) state = mapJobState(child.state);
        if (typeof child?.failedReason === 'string' && child.failedReason.length > 0) {
          failedReason = child.failedReason;
        }
      }
      if (state === 'completed') {
        const resultResponse = await tcp.send({ cmd: 'GetResult', id: String(childId) });
        if (resultResponse?.ok !== true) {
          if (!(
            typeof resultResponse?.error === 'string' && /not found/i.test(resultResponse.error)
          )) {
            assertTcpOk(resultResponse, 'GetResult');
          }
        } else {
          result = (resultResponse as { result?: unknown }).result;
        }
      }
    }
    const key = `${childQueue}:${String(childId)}`;
    if (state === 'completed' || state === 'failed') {
      processed[key] = result ?? null;
      if (state === 'failed' && !Object.hasOwn(ignored, key) && !Object.hasOwn(failed, key)) {
        failed[key] = failedReason ?? 'Job failed';
      }
    } else {
      unprocessed.push(key);
    }
  }
  return { processed, unprocessed, failed, ignored };
}

export function createGetDependenciesHandler(
  embedded: boolean,
  tcp: TcpConnection | null,
  internalJob: InternalJob
): (_id: string, opts?: GetDependenciesOpts) => Promise<JobDependencies> {
  return async (_id: string, opts?: GetDependenciesOpts) =>
    paginateFlowDependencies(await loadWorkerFlowDependencies(embedded, tcp, internalJob), opts);
}

export function createGetDependenciesCountHandler(
  embedded: boolean,
  tcp: TcpConnection | null,
  internalJob: InternalJob
): (_id: string, opts?: GetDependenciesOpts) => Promise<JobDependenciesCount> {
  return async (_id: string, opts?: GetDependenciesOpts) =>
    countFlowDependencies(await loadWorkerFlowDependencies(embedded, tcp, internalJob), opts);
}

export function createRemoveDeduplicationKeyHandler(
  embedded: boolean,
  tcp: TcpConnection | null
): (id: string) => Promise<boolean> {
  return (id) => removeJobDeduplicationKey(id, embedded, tcp);
}
