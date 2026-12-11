/**
 * TCP Queue Operations for SandboxedWorker
 * Provides durable outcome retries, lock TTL propagation, and abortable pulls over TCP.
 */

import type { Job as DomainJob, JobId } from '../../domain/types/job';
import type { GroupPullOptions } from '../../domain/types/group';
import { hasActiveKeepJobs, normalizeKeepJobs } from '../../domain/types/jobs/retention';
import type { PullFilterOptions } from '../../domain/types/pullFilter';
import type { TcpConnectionPool } from '../tcpPool';
import { parseJobFromResponse } from '../worker/jobParser';
import { assertProgressUpdated, progressUpdate } from '../queue/commandArgs';
import { computeStackLines } from '../worker/processorHandlers';
import { outcomeWasApplied } from '../worker/ackOutcome';
import { isDefinitiveLeaseRejection } from '../worker/heartbeatFence';
import { sendTcpOutcomeWithRetry } from '../worker/outcomeRetry';
import { parseBatchStaleIds } from '../worker/workerHeartbeat';
import { PullRefusedError } from '../worker/workerPull';
import type { QueueOps } from './queueOps';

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

/** Create TCP mode operations using connection pool with durable outcome retries */
export function createTcpOps(
  tcp: TcpConnectionPool,
  pullFilter?: PullFilterOptions,
  workerName?: string,
  group?: GroupPullOptions
): QueueOps {
  const release = async (id: JobId, token?: string) => {
    await tcp.send({ cmd: 'MoveToWait', id: String(id), ...(token ? { token } : {}) });
  };
  return {
    pull(queue, workerId, timeout, opts) {
      const sendOpts = timeout > 0 ? { minTimeout: timeout + 10_000 } : undefined;
      const useLocks = opts?.useLocks !== false;
      const cmd: Record<string, unknown> = { cmd: 'PULL', queue, timeout };
      if (useLocks) cmd.owner = workerId;
      if (useLocks && opts?.lockTtl !== undefined) cmd.lockTtl = opts.lockTtl;
      if (workerName) cmd.workerName = workerName;
      if (group) cmd.group = group;
      if (pullFilter?.minWaitMs) cmd.minWaitMs = pullFilter.minWaitMs;
      if (pullFilter?.minWaiting) cmd.minWaiting = pullFilter.minWaiting;
      if (pullFilter?.tags?.length) cmd.tags = pullFilter.tags;
      const pullPromise = tcp.send(cmd, sendOpts).then((res) => {
        if (res.ok !== true) throw new PullRefusedError('PULL', res);
        if (!res.job) return { job: null, token: null };
        return {
          job: parseJobFromResponse(res.job as Record<string, unknown>, queue),
          token: (res.token as string | null | undefined) ?? null,
        };
      });
      return racePullWithAbort(pullPromise, opts?.signal, (id, token) => {
        void release(id, token ?? undefined).catch(() => undefined);
      });
    },
    async ack(id, result, token, opts) {
      const removeOnComplete =
        opts?.removeOnComplete !== undefined ? normalizeKeepJobs(opts.removeOnComplete) : undefined;
      const outcome = await sendTcpOutcomeWithRetry(
        tcp,
        {
          cmd: 'ACK',
          id: String(id),
          result,
          ...(token !== undefined && { token }),
          ...(hasActiveKeepJobs(removeOnComplete) && { removeOnComplete }),
        },
        'ACK failed',
        {
          shouldAbandonOutcome: opts?.shouldAbandon,
          abortController: opts?.abortController,
        }
      );
      if (outcome.abandoned) return false;
      return outcomeWasApplied(outcome.response.data);
    },
    async fail(id, error, token, opts) {
      const removeOnFail =
        opts?.removeOnFail !== undefined ? normalizeKeepJobs(opts.removeOnFail) : undefined;
      const wireStack = opts?.stack
        ? computeStackLines(Object.assign(new Error(error), { stack: opts.stack })).wireStack
        : undefined;
      const outcome = await sendTcpOutcomeWithRetry(
        tcp,
        {
          cmd: 'FAIL',
          id: String(id),
          error,
          ...(token !== undefined && { token }),
          ...(wireStack !== undefined && { stack: wireStack }),
          ...(opts?.unrecoverable === true && { unrecoverable: true }),
          ...(hasActiveKeepJobs(removeOnFail) && { removeOnFail }),
        },
        'FAIL failed',
        {
          shouldAbandonOutcome: opts?.shouldAbandon,
          abortController: opts?.abortController,
        }
      );
      if (outcome.abandoned) return false;
      return outcomeWasApplied(outcome.response.data);
    },
    async moveToDelayed(id, delay, token, opts) {
      const outcome = await sendTcpOutcomeWithRetry(
        tcp,
        { cmd: 'MoveToDelayed', id: String(id), delay, ...(token !== undefined && { token }) },
        'MoveToDelayed failed',
        {
          shouldAbandonOutcome: opts?.shouldAbandon,
          abortController: opts?.abortController,
        }
      );
      return !outcome.abandoned;
    },
    async moveToWait(id, token, opts) {
      const outcome = await sendTcpOutcomeWithRetry(
        tcp,
        { cmd: 'MoveToWait', id: String(id), ...(token !== undefined && { token }) },
        'MoveToWait failed',
        {
          shouldAbandonOutcome: opts?.shouldAbandon,
          abortController: opts?.abortController,
        }
      );
      return !outcome.abandoned;
    },
    async moveToWaitingChildren(id, token, opts) {
      const outcome = await sendTcpOutcomeWithRetry(
        tcp,
        { cmd: 'MoveToWaitingChildren', id: String(id), ...(token !== undefined && { token }) },
        'MoveToWaitingChildren failed',
        {
          shouldAbandonOutcome: opts?.shouldAbandon,
          abortController: opts?.abortController,
        }
      );
      if (outcome.abandoned) return false;
      const data = outcome.response.data as { moved?: boolean } | undefined;
      return data?.moved !== false;
    },
    async discard(id, token) {
      const res = await tcp.send({
        cmd: 'Discard',
        id: String(id),
        ...(token !== undefined && { token }),
      });
      if (res.ok === true) return true;
      const msg = typeof res.error === 'string' ? res.error : 'Discard failed';
      if (/not found|not active|not in processing/i.test(msg)) return false;
      throw new Error(msg);
    },
    release,
    async updateProgress(id, progress) {
      const res = await tcp.send({ cmd: 'Progress', id: String(id), ...progressUpdate(progress) });
      assertProgressUpdated(res);
    },
    async addLog(id, message) {
      try {
        await tcp.send({ cmd: 'AddLog', id: String(id), message });
      } catch {
        // Logging is intentionally best-effort and must not fail job processing.
      }
    },
    async streamChunk(id, data, event, token) {
      const res = await tcp.send({
        cmd: 'StreamChunk',
        id: String(id),
        data,
        ...(event !== undefined && { event }),
        ...(token !== undefined && { token }),
      });
      if (res.ok !== true) {
        throw new Error(typeof res.error === 'string' ? res.error : 'StreamChunk failed');
      }
      const dataObj = (res.data as Record<string, unknown> | undefined) ?? res;
      return {
        seq: Number(dataObj.seq ?? 0),
        event: typeof dataObj.event === 'string' ? dataObj.event : (event ?? 'chunk'),
        timestamp: Number(dataObj.timestamp ?? Date.now()),
      };
    },
    async sendHeartbeat(ids, tokens) {
      if (ids.length === 0) return [];
      if (ids.length === 1) {
        const token = tokens?.[0] || undefined;
        const res = await tcp.send({
          cmd: 'JobHeartbeat',
          id: ids[0],
          ...(token !== undefined && { token }),
        });
        if (res?.ok === false) {
          if (isDefinitiveLeaseRejection(res.error)) return [ids[0]];
          throw new Error(typeof res.error === 'string' ? res.error : 'JobHeartbeat failed');
        }
        return [];
      }
      const res = await tcp.send({
        cmd: 'JobHeartbeatB',
        ids,
        ...(tokens !== undefined && { tokens }),
      });
      if (res?.ok === false) {
        throw new Error(typeof res.error === 'string' ? res.error : 'JobHeartbeatB failed');
      }
      const parsed = parseBatchStaleIds(res ?? {}, ids);
      if (parsed !== null) return Array.from(parsed);
      const stale: string[] = [];
      for (let i = 0; i < ids.length; i++) {
        const token = tokens?.[i] || undefined;
        const probe = await tcp.send({
          cmd: 'JobHeartbeat',
          id: ids[i],
          ...(token !== undefined && { token }),
        });
        if (probe?.ok === false) {
          if (isDefinitiveLeaseRejection(probe.error)) stale.push(ids[i]);
          else
            throw new Error(typeof probe.error === 'string' ? probe.error : 'JobHeartbeat failed');
        }
      }
      return stale;
    },
    async countWaiting(queue) {
      const res = await tcp.send({ cmd: 'GetJobCounts', queue });
      if (!res.ok) return 0;
      const counts = res.counts as Record<string, number> | undefined;
      return (counts?.waiting ?? 0) + (counts?.delayed ?? 0);
    },
  };
}
