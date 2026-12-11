import type { JobId } from '../../domain/types/job';
import { addLogKeepLogsArgument, keepLogsArgument } from '../../domain/job/mutations';
import type { JobLogEntry } from '../../domain/types/worker';
import type {
  JobStreamReceipt,
  JobStreamResult,
  JobStreamSubscriber,
} from '../../domain/types/jobStream';
import { shardIndex } from '../../shared/hash';
import * as logsOps from '../jobLogsManager';
import * as streamOps from '../jobStreamManager';
import { generatePrometheusMetrics, type OperationalMetrics } from '../metricsExporter';
import { selectPrometheusQueues } from '../prometheusOperationalMetrics';
import * as statsMgr from '../statsManager';
import type { QueueMetricType } from '../../domain/types/metrics';
import { isStorageDegraded } from '../../shared/storageHealth';
import { QueueManagerStats } from './stats';

export class QueueManagerObservability extends QueueManagerStats {
  getQueueMetrics(queue: string, type: QueueMetricType, start = 0, end = -1) {
    return this.telemetryJournal.getMetrics(queue, type, start, end);
  }

  trimQueueEvents(queue: string, maxLength: number): number {
    return this.telemetryJournal.trimEvents(queue, maxLength);
  }

  publishCustomEvent(queue: string, payload: { eventName: string; [key: string]: unknown }): void {
    const jid = (typeof payload.jobId === 'string' ? payload.jobId : '') as JobId;
    this.eventsManager.broadcast({
      eventType: 'custom' as import('../../domain/types/queue').EventType,
      queue,
      jobId: jid,
      timestamp: Date.now(),
      customEventName: payload.eventName,
      data: payload,
    });
  }

  addLog(
    jobId: JobId,
    message: string,
    level: 'info' | 'warn' | 'error' = 'info',
    keepLogs?: number
  ): boolean {
    const keep = addLogKeepLogsArgument(keepLogs);
    return logsOps.addJobLog(jobId, message, this.contextFactory.getLogsContext(), level, keep);
  }

  getLogs(jobId: JobId): JobLogEntry[] {
    return logsOps.getJobLogs(jobId, this.contextFactory.getLogsContext());
  }

  clearLogs(jobId: JobId, keepLogs?: number): void {
    // 2.9.10's result on every path: <= 0 clears all, a fraction keeps its whole part,
    // a numeric string is its number; NaN is refused (it used to keep every entry).
    logsOps.clearJobLogs(jobId, this.contextFactory.getLogsContext(), keepLogsArgument(keepLogs));
  }

  private getJobStreamContext(): streamOps.JobStreamManagerContext {
    return {
      jobIndex: this.jobIndex,
      jobLocks: this.jobLocks,
      jobStreamStore: this.jobStreamStore,
      completedJobs: this.completedJobs,
      verifyLock: (id, token) => this.verifyLock(id, token),
      getResult: (id) => this.jobResults.get(id),
      getRemovedResult: (id) => {
        const record = this.removedResults.lookup(id);
        return record
          ? { found: true, result: record.result }
          : { found: false, result: undefined };
      },
      getDlqError: (id, queueName) => {
        const entry = this.shards[shardIndex(queueName)]
          ?.getDlqEntries(queueName)
          .find((item) => item.job.id === id);
        return entry?.error ?? undefined;
      },
    };
  }

  streamJobChunk(id: JobId, data: unknown, event?: string, token?: string): JobStreamReceipt {
    return streamOps.appendJobStreamChunk(id, data, this.getJobStreamContext(), event, token);
  }

  async streamJobChunkAsync(
    id: JobId,
    data: unknown,
    event?: string,
    token?: string
  ): Promise<JobStreamReceipt> {
    return this.streamJobChunk(id, data, event, token);
  }

  getJobStream(id: JobId, afterSeq?: number, limit?: number): JobStreamResult {
    return streamOps.resolveJobStreamSnapshot(id, this.getJobStreamContext(), afterSeq, limit);
  }

  async getJobStreamAsync(id: JobId, afterSeq?: number, limit?: number): Promise<JobStreamResult> {
    return this.getJobStream(id, afterSeq, limit);
  }

  subscribeJobStream(
    id: JobId,
    afterSeq: number | undefined,
    subscriber: JobStreamSubscriber
  ): { readonly snapshot: JobStreamResult; readonly unsubscribe: () => void } {
    return streamOps.subscribeJobStreamSync(id, afterSeq, subscriber, this.getJobStreamContext());
  }

  async subscribeJobStreamAsync(
    id: JobId,
    afterSeq: number | undefined,
    subscriber: JobStreamSubscriber
  ): Promise<{ readonly snapshot: JobStreamResult; readonly unsubscribe: () => void }> {
    return this.subscribeJobStream(id, afterSeq, subscriber);
  }

  getPerQueueStats() {
    return statsMgr.getPerQueueStats(this.contextFactory.getStatsContext(), this.queueNamesCache);
  }

  getPrometheusMetrics(): string {
    const storageStatus = this.getStorageStatus();
    const memory = process.memoryUsage();
    const queueSelection = selectPrometheusQueues(
      this.listQueues(),
      this.config.maxPrometheusQueues
    );
    const countsByQueue = this.getQueueJobCountsBatch(queueSelection.selected);
    const perQueueStats = new Map(
      [...countsByQueue].map(([queue, counts]) => [
        queue,
        {
          waiting: counts.waiting,
          prioritized: counts.prioritized,
          delayed: counts.delayed,
          active: counts.active,
          dlq: counts.failed,
        },
      ])
    );
    return generatePrometheusMetrics(
      this.getStats(),
      this.workerManager,
      this.webhookManager,
      perQueueStats,
      {
        storageDegraded: isStorageDegraded(storageStatus),
        storageDiskFull: storageStatus.diskFull,
        ...(this.storage && { sqliteDatabaseSizeBytes: this.storage.getSize() }),
        processHeapUsedBytes: memory.heapUsed,
        processHeapTotalBytes: memory.heapTotal,
        processResidentMemoryBytes: memory.rss,
        perQueueMetricsExported: queueSelection.selected.size,
        perQueueMetricsOmitted: queueSelection.omitted,
        operational: this.operationalMetricsProvider?.(),
      }
    );
  }

  setOperationalMetricsProvider(provider: () => OperationalMetrics): void {
    this.operationalMetricsProvider = provider;
  }
}
