import { QueueEvents } from '../../events';
import type { Span, SpanKind } from '../../telemetry';
import { safeRecordQueueJobCounts } from '../../telemetryCore';
import { trace as traceWithTelemetry } from '../../telemetryTrace';
import type { Job } from '../../types';
import * as bullmqCompatOps from '../bullmqCompat';
import { exportQueuePrometheusMetrics } from '../prometheus';
import * as workersOps from '../workers';
import { QueueScheduling } from './scheduling';

/** BullMQ compatibility helpers plus worker and metrics inspection. */
export class QueueCompatibility<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends QueueScheduling<T, R, N> {
  getPrioritized(start?: number, end?: number): Promise<Job<T, R, N>[]> {
    return bullmqCompatOps.getPrioritized<T>(
      {
        ...this.addCtx,
        getWaitingAsync: (from?: number, to?: number) => this.getWaitingAsync(from, to),
        getPrioritizedAsync: (from?: number, to?: number) =>
          this.getJobsAsync({ state: 'prioritized', start: from, end: to }),
      } as never,
      start,
      end
    ) as Promise<Job<T, R, N>[]>;
  }

  getPrioritizedCount() {
    return bullmqCompatOps.getPrioritizedCount<T>({
      ...this.addCtx,
      getWaitingAsync: (from?: number, to?: number) => this.getWaitingAsync(from, to),
      getPrioritizedAsync: (from?: number, to?: number) =>
        this.getJobsAsync({ state: 'prioritized', start: from, end: to }),
    } as never);
  }

  getWaitingChildren(start?: number, end?: number): Promise<Job<T, R, N>[]> {
    return bullmqCompatOps.getWaitingChildren<T>(this.addCtx as never, start, end) as Promise<
      Job<T, R, N>[]
    >;
  }

  getWaitingChildrenCount() {
    return bullmqCompatOps.getWaitingChildrenCount<T>(this.addCtx as never);
  }

  trimEvents(maxLength: number) {
    return workersOps.trimEvents(this.ctx, maxLength);
  }

  getWorkers() {
    return workersOps.getWorkers(this.ctx);
  }

  getWorkersCount() {
    return workersOps.getWorkersCount(this.ctx);
  }

  getMetrics(type: 'completed' | 'failed', start?: number, end?: number) {
    return workersOps.getMetrics(this.ctx, type, start, end);
  }

  exportPrometheusMetrics(globalVariables?: Record<string, string>): Promise<string> {
    return exportQueuePrometheusMetrics(this, globalVariables);
  }

  /** Record current per-state queue job counts on the configured telemetry gauge (BullMQ v6). */
  async recordJobCountsMetric(): Promise<void> {
    const counts = await this.getJobCountsAsync();
    safeRecordQueueJobCounts(
      this.opts.telemetry,
      this.name,
      counts as unknown as Record<string, number>
    );
  }

  /** Wrap `callback` in a fault-isolated telemetry span scoped to this queue (BullMQ v6). */
  trace<U>(
    spanKind: SpanKind,
    operation: string,
    destination: string,
    callback: (span?: Span, dstPropagationMetadata?: string) => U | Promise<U>,
    srcPropagationMetadata?: string
  ): Promise<U> {
    return traceWithTelemetry(
      this.opts.telemetry,
      spanKind,
      this.name,
      operation,
      destination,
      callback,
      srcPropagationMetadata
    );
  }

  /** Lazily create and return a `QueueEvents` instance bound to this queue's transport (BullMQ v6). */
  getQueueEvents(): QueueEvents {
    if (this.queueClosed || this._closing !== undefined) {
      throw new Error('Queue is closed');
    }
    if (!this.queueEventsInstance || this.queueEventsInstance.isClosed) {
      this.queueEventsInstance = new QueueEvents(this.name, {
        embedded: this.embedded,
        dataPath: this.opts.dataPath,
        connection: this.opts.connection,
        ...(this.prefixKey ? { prefixKey: this.prefixKey } : {}),
      });
    }
    return this.queueEventsInstance;
  }
}
