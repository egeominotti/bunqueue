/**
 * TCP Queue Operations for SandboxedWorker
 * Provides durable outcome retries, lock TTL propagation, and abortable pulls over TCP.
 */

import type { JobId } from '../../domain/types/job';
import { hasActiveKeepJobs, normalizeKeepJobs } from '../../domain/types/jobs/retention';
import type { PullFilterOptions } from '../../domain/types/pullFilter';
import type { TcpConnectionPool } from '../tcpPool';
import { assertProgressUpdated, progressUpdate } from '../queue/commandArgs';
import { AckBatcher } from '../worker/ackBatcher';
import { computeStackLines } from '../worker/processorHandlers';
import { outcomeWasApplied } from '../worker/ackOutcome';
import { isDefinitiveLeaseRejection } from '../worker/heartbeatFence';
import { sendTcpOutcomeWithRetry } from '../worker/outcomeRetry';
import { parseBatchStaleIds } from '../worker/workerHeartbeat';
import type { QueueOps } from './queueOps';
import { createTcpPullOps, type GroupPullOptionsSource } from './tcpPullOps';

export {
  racePullBatchWithAbort,
  racePullWithAbort,
  resolveGroupPullOptions,
  type GroupPullOptionsSource,
} from './tcpPullOps';

export interface TcpAckBatchingOptions {
  readonly getMaxBatchSize: () => number;
  readonly onThresholdError?: (error: Error) => void;
}

/** Create TCP mode operations using connection pool with durable outcome retries and ACKB batching. */
export function createTcpOps(
  tcp: TcpConnectionPool,
  pullFilter?: PullFilterOptions,
  workerName?: string,
  group?: GroupPullOptionsSource,
  ackBatching?: TcpAckBatchingOptions
): QueueOps {
  const release = async (id: JobId, token?: string) => {
    await tcp.send({ cmd: 'MoveToWait', id: String(id), ...(token ? { token } : {}) });
  };
  const makeAckBatcher = (): AckBatcher | null => {
    if (!ackBatching) return null;
    const batcher = new AckBatcher({
      batchSize: 10,
      interval: 10,
      embedded: false,
      maxBatchSize: ackBatching.getMaxBatchSize,
      onThresholdError: ackBatching.onThresholdError,
    });
    batcher.setTcp(tcp);
    return batcher;
  };
  let ackBatcher = makeAckBatcher();
  const pullOps = createTcpPullOps(tcp, release, pullFilter, workerName, group);

  return {
    pull: pullOps.pull,
    pullBatch: pullOps.pullBatch,
    async ack(id, result, token, opts) {
      if (opts?.shouldAbandon?.()) return false;
      const removeOnComplete =
        opts?.removeOnComplete !== undefined ? normalizeKeepJobs(opts.removeOnComplete) : undefined;
      const activeKeep = hasActiveKeepJobs(removeOnComplete) ? removeOnComplete : undefined;
      if (ackBatcher && ackBatching && ackBatching.getMaxBatchSize() > 1) {
        return await ackBatcher.queue(
          String(id),
          result,
          token,
          activeKeep,
          undefined,
          opts?.shouldAbandon
        );
      }
      const outcome = await sendTcpOutcomeWithRetry(
        tcp,
        {
          cmd: 'ACK',
          id: String(id),
          result,
          ...(token !== undefined && { token }),
          ...(activeKeep && { removeOnComplete: activeKeep }),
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
    async flushAcks() {
      if (ackBatcher) await ackBatcher.flush();
    },
    stopAcks() {
      ackBatcher?.stop();
    },
    resetAcks() {
      ackBatcher?.stop();
      ackBatcher = makeAckBatcher();
    },
    notifyAckCapacity() {
      ackBatcher?.notifyCapacityChanged();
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
    async checkpointResult(id, result, token) {
      const res = await tcp.send({
        cmd: 'UpdateResult',
        id: String(id),
        result,
        ...(token !== undefined && { token }),
      });
      return res.ok === true && res.applied === true;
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
