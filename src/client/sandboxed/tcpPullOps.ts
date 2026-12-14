/**
 * Abortable single and batch (`PULL` / `PULLB`) operations for SandboxedWorker.
 */

import type { Job as DomainJob, JobId } from '../../domain/types/job';
import type { GroupPullOptions } from '../../domain/types/group';
import type { PullFilterOptions } from '../../domain/types/pullFilter';
import type { TcpConnectionPool } from '../tcpPool';
import { parseJobFromResponse } from '../worker/jobParser';
import { PullRefusedError } from '../worker/workerPull';
import type { SandboxedPullOptions } from './queueOps';

/** Static group pull options or a live getter evaluated on every pull. */
export type GroupPullOptionsSource = GroupPullOptions | (() => GroupPullOptions | undefined);

/** Resolve a static or dynamic group pull options source. */
export function resolveGroupPullOptions(
  group: GroupPullOptionsSource | undefined
): GroupPullOptions | undefined {
  return typeof group === 'function' ? group() : group;
}

export interface PulledDelivery {
  readonly job: DomainJob;
  readonly token: string | null;
}

/**
 * Race an in-flight pull promise against an AbortSignal so `stop(true)` exits
 * immediately instead of stalling up to `timeout` ms, releasing any late delivery.
 */
export function racePullWithAbort(
  pullPromise: Promise<{ job: DomainJob | null; token: string | null }>,
  signal: AbortSignal | undefined,
  onLateJob: (id: JobId, token: string | null) => void
): Promise<{ job: DomainJob | null; token: string | null }> {
  if (!signal) return pullPromise;
  if (signal.aborted) {
    pullPromise.then(
      ({ job, token }) => {
        if (job) onLateJob(job.id, token);
      },
      () => undefined
    );
    return Promise.resolve({ job: null, token: null });
  }
  return new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) return;
      settled = true;
      resolve({ job: null, token: null });
    };
    signal.addEventListener('abort', onAbort, { once: true });
    pullPromise.then(
      (result) => {
        signal.removeEventListener('abort', onAbort);
        if (settled) {
          if (result.job) onLateJob(result.job.id, result.token);
          return;
        }
        settled = true;
        resolve(result);
      },
      (err) => {
        signal.removeEventListener('abort', onAbort);
        if (settled) return;
        settled = true;
        reject(err);
      }
    );
  });
}

/** Race an in-flight batch pull promise against an AbortSignal, releasing late deliveries. */
export function racePullBatchWithAbort(
  pullPromise: Promise<PulledDelivery[]>,
  signal: AbortSignal | undefined,
  onLateJob: (id: JobId, token: string | null) => void
): Promise<PulledDelivery[]> {
  if (!signal) return pullPromise;
  if (signal.aborted) {
    pullPromise.then(
      (items) => {
        for (const item of items) onLateJob(item.job.id, item.token);
      },
      () => undefined
    );
    return Promise.resolve([]);
  }
  return new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) return;
      settled = true;
      resolve([]);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    pullPromise.then(
      (items) => {
        signal.removeEventListener('abort', onAbort);
        if (settled) {
          for (const item of items) onLateJob(item.job.id, item.token);
          return;
        }
        settled = true;
        resolve(items);
      },
      (err) => {
        signal.removeEventListener('abort', onAbort);
        if (settled) return;
        settled = true;
        reject(err);
      }
    );
  });
}

function buildPullCmd(
  cmdName: 'PULL' | 'PULLB',
  queue: string,
  workerId: string,
  timeout: number,
  count: number | undefined,
  opts: SandboxedPullOptions | undefined,
  pullFilter: PullFilterOptions | undefined,
  workerName: string | undefined,
  group: GroupPullOptions | undefined
): Record<string, unknown> {
  const useLocks = opts?.useLocks !== false;
  const cmd: Record<string, unknown> = { cmd: cmdName, queue, timeout };
  if (count !== undefined) cmd.count = count;
  if (useLocks) cmd.owner = workerId;
  if (useLocks && opts?.lockTtl !== undefined) cmd.lockTtl = opts.lockTtl;
  if (workerName) cmd.workerName = workerName;
  if (group) cmd.group = group;
  if (pullFilter?.minWaitMs) cmd.minWaitMs = pullFilter.minWaitMs;
  if (pullFilter?.minWaiting) cmd.minWaiting = pullFilter.minWaiting;
  if (pullFilter?.tags?.length) cmd.tags = pullFilter.tags;
  return cmd;
}

/** Create TCP single (`PULL`) and batch (`PULLB`) operations. */
export function createTcpPullOps(
  tcp: TcpConnectionPool,
  release: (id: JobId, token?: string) => Promise<void>,
  pullFilter?: PullFilterOptions,
  workerName?: string,
  group?: GroupPullOptionsSource
) {
  const onLateJob = (id: JobId, token: string | null) => {
    void release(id, token ?? undefined).catch(() => undefined);
  };
  return {
    pull(queue: string, workerId: string, timeout: number, opts?: SandboxedPullOptions) {
      const sendOpts = timeout > 0 ? { minTimeout: timeout + 10_000 } : undefined;
      const cmd = buildPullCmd(
        'PULL',
        queue,
        workerId,
        timeout,
        undefined,
        opts,
        pullFilter,
        workerName,
        resolveGroupPullOptions(group)
      );
      const useLocks = opts?.useLocks !== false;
      const pullPromise = tcp.send(cmd, sendOpts).then((res) => {
        if (res.ok !== true) throw new PullRefusedError('PULL', res);
        if (!res.job) return { job: null, token: null };
        return {
          job: parseJobFromResponse(res.job as Record<string, unknown>, queue),
          token: useLocks ? ((res.token as string | null | undefined) ?? null) : null,
        };
      });
      return racePullWithAbort(pullPromise, opts?.signal, onLateJob);
    },
    pullBatch(
      queue: string,
      workerId: string,
      count: number,
      timeout: number,
      opts?: SandboxedPullOptions
    ) {
      const sendOpts = timeout > 0 ? { minTimeout: timeout + 10_000 } : undefined;
      const useLocks = opts?.useLocks !== false;
      const cmd = buildPullCmd(
        'PULLB',
        queue,
        workerId,
        timeout,
        count,
        opts,
        pullFilter,
        workerName,
        resolveGroupPullOptions(group)
      );
      const pullPromise = tcp.send(cmd, sendOpts).then((res) => {
        if (res.ok !== true) throw new PullRefusedError('PULLB', res);
        const jobs = res.jobs as Array<Record<string, unknown>> | undefined;
        if (!jobs || jobs.length === 0) return [];
        const tokens = useLocks ? ((res.tokens as string[] | undefined) ?? []) : [];
        const now = Date.now();
        const out: PulledDelivery[] = new Array(jobs.length);
        for (let i = 0; i < jobs.length; i++) {
          out[i] = {
            job: parseJobFromResponse(jobs[i], queue, now),
            token: tokens[i] || null,
          };
        }
        return out;
      });
      return racePullBatchWithAbort(pullPromise, opts?.signal, onLateJob);
    },
  };
}
