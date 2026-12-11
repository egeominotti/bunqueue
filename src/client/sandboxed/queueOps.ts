/**
 * Queue Operations for SandboxedWorker
 * Provides a unified interface for embedded and TCP mode queue operations
 */

import type { Job as DomainJob, JobId } from '../../domain/types/job';
import { jobId } from '../../domain/types/job';
import type { PullFilterOptions } from '../../domain/types/pullFilter';
import type { SharedManager } from '../manager';
import type { TcpConnectionPool } from '../tcpPool';
import { parseJobFromResponse } from '../worker/jobParser';
import { progressUpdate } from '../queue/commandArgs';
import { outcomeWasApplied } from '../worker/ackOutcome';
import { isDefinitiveLeaseRejection } from '../worker/heartbeatFence';
import { parseBatchStaleIds } from '../worker/workerHeartbeat';
import { PullRefusedError } from '../worker/workerPull';

/** Unified queue operations interface */
export interface QueueOps {
  pull(
    queue: string,
    workerId: string,
    timeout: number
  ): Promise<{ job: DomainJob | null; token: string | null }>;
  ack(id: JobId, result: unknown, token?: string): Promise<boolean>;
  fail(id: JobId, error: string, token?: string): Promise<boolean>;
  /** Release an undispatched active job back to waiting (best-effort during stop). */
  release?(id: JobId, token?: string): Promise<void>;
  /**
   * Store the progress a processor reported from its thread, mapped as every job object
   * maps it (`progressUpdate`): an object is progress 0 with its JSON as the message, a
   * number is stored as-is, anything else rejects with `progress must be a number`.
   */
  updateProgress(id: JobId, progress: unknown): Promise<void>;
  addLog(id: JobId, message: string): void;
  streamChunk(id: JobId, data: unknown, event?: string, token?: string): Promise<void>;
  sendHeartbeat(ids: string[], tokens: string[]): Promise<string[]>;
  countWaiting(queue: string): Promise<number>;
}

/** Create embedded mode operations using shared QueueManager */
export function createEmbeddedOps(
  manager: SharedManager,
  pullFilter?: PullFilterOptions,
  workerName?: string
): QueueOps {
  return {
    pull: (queue, workerId, timeout) =>
      manager.pullWithLock(
        queue,
        workerId,
        timeout,
        undefined,
        undefined,
        undefined,
        pullFilter,
        workerName
      ),
    ack: async (id, result, token) => {
      const outcome = await manager.ack(id, result, token);
      return outcome?.applied !== false;
    },
    fail: async (id, error, token) => {
      const outcome = await manager.fail(id, error, token);
      return outcome?.applied !== false;
    },
    release: async (id, token) => {
      await manager.moveActiveToWait(id, token);
    },
    updateProgress: async (id, progress) => {
      const update = progressUpdate(progress);
      await manager.updateProgress(id, update.progress, update.message);
    },
    addLog: (id, message) => {
      manager.addLog(id, message);
    },
    streamChunk: async (id, data, event, token) => {
      await manager.streamJobChunkAsync(id, data, event, token);
    },
    sendHeartbeat: (ids, tokens) => {
      const stale: string[] = [];
      for (let i = 0; i < ids.length; i++) {
        if (!manager.jobHeartbeat(jobId(ids[i]), tokens[i])) stale.push(ids[i]);
      }
      return Promise.resolve(stale);
    },
    countWaiting: (queue) => {
      const counts = manager.getQueueJobCounts(queue);
      return Promise.resolve(counts.waiting + counts.delayed);
    },
  };
}

/** Create TCP mode operations using connection pool */
export function createTcpOps(
  tcp: TcpConnectionPool,
  pullFilter?: PullFilterOptions,
  workerName?: string
): QueueOps {
  return {
    async pull(queue, workerId, timeout) {
      const sendOpts = timeout > 0 ? { minTimeout: timeout + 10_000 } : undefined;
      const cmd: Record<string, unknown> = { cmd: 'PULL', queue, owner: workerId, timeout };
      if (workerName) cmd.workerName = workerName;
      if (pullFilter?.minWaitMs) cmd.minWaitMs = pullFilter.minWaitMs;
      if (pullFilter?.minWaiting) cmd.minWaiting = pullFilter.minWaiting;
      if (pullFilter?.tags?.length) cmd.tags = pullFilter.tags;
      const res = await tcp.send(cmd, sendOpts);
      // A refusal (`ok: false`) is a pull error, as for Worker, never an empty queue:
      // reading it as one hid a misconfigured worker behind silent idle polling.
      if (res.ok !== true) throw new PullRefusedError('PULL', res);
      if (!res.job) return { job: null, token: null };
      return {
        job: parseJobFromResponse(res.job as Record<string, unknown>, queue),
        token: (res.token as string | null | undefined) ?? null,
      };
    },
    async ack(id, result, token) {
      const response = await tcp.send({
        cmd: 'ACK',
        id: String(id),
        result,
        token: token ?? undefined,
      });
      if (response.ok !== true) {
        throw new Error(typeof response.error === 'string' ? response.error : 'ACK failed');
      }
      return outcomeWasApplied(response.data);
    },
    async fail(id, error, token) {
      const response = await tcp.send({
        cmd: 'FAIL',
        id: String(id),
        error,
        token: token ?? undefined,
      });
      if (response.ok !== true) {
        throw new Error(typeof response.error === 'string' ? response.error : 'FAIL failed');
      }
      return outcomeWasApplied(response.data);
    },
    async release(id, token) {
      await tcp.send({
        cmd: 'MoveToWait',
        id: String(id),
        ...(token ? { token } : {}),
      });
    },
    async updateProgress(id, progress) {
      // Checked before sending, as Worker's job handler does: the reply is not read.
      await tcp.send({ cmd: 'Progress', id: String(id), ...progressUpdate(progress) });
    },
    addLog(id, message) {
      tcp.send({ cmd: 'AddLog', id: String(id), message }).catch(() => {
        // Logging is intentionally best-effort and must not fail job processing.
      });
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
    },
    async sendHeartbeat(ids, tokens) {
      if (ids.length === 0) return [];
      if (ids.length === 1) {
        const res = await tcp.send({
          cmd: 'JobHeartbeat',
          id: ids[0],
          token: tokens[0] || undefined,
        });
        if (res?.ok === false) {
          if (isDefinitiveLeaseRejection(res.error)) return [ids[0]];
          throw new Error(typeof res.error === 'string' ? res.error : 'JobHeartbeat failed');
        }
        return [];
      }
      const res = await tcp.send({ cmd: 'JobHeartbeatB', ids, tokens });
      if (res?.ok === false) {
        throw new Error(typeof res.error === 'string' ? res.error : 'JobHeartbeatB failed');
      }
      const parsed = parseBatchStaleIds(res ?? {}, ids);
      if (parsed !== null) return Array.from(parsed);
      const stale: string[] = [];
      for (let i = 0; i < ids.length; i++) {
        const probe = await tcp.send({
          cmd: 'JobHeartbeat',
          id: ids[i],
          token: tokens[i] || undefined,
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

/** Return an undispatched pulled job to waiting (best-effort; errors are ignored). */
export async function releasePulledJob(
  ops: QueueOps,
  id: JobId,
  token: string | null
): Promise<void> {
  if (!ops.release) return;
  try {
    await ops.release(id, token ?? undefined);
  } catch {
    // Lock expiration recovers anything that could not be released.
  }
}
