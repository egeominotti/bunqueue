import type { Database } from 'bun:sqlite';
import type { QueueMetricType } from '../../../domain/types/metrics';
import type { JobEvent } from '../../../domain/types/queue';
import { LRUMap } from '../../../shared/lru';
import {
  applyQueueEvents,
  countEventsByQueue,
  groupMetricEvents,
  metricHeadKey,
  prepareQueueEvents,
  type ApplyQueueEventsResult,
  type MetricGroup,
  type MetricHeadState,
  type TelemetryWriteStatements,
} from './telemetryWrites';

export interface MetricBucketRow {
  minute: number;
  count: number;
}

export interface MetricMetaRow {
  total_count: number;
  prev_ts: number;
  prev_count: number;
}

const DEFAULT_MAX_TRACKED_QUEUES = 50_000;

export function normalizeNonNegativeLimit(value: number): number {
  if (!Number.isFinite(value)) return value === Infinity ? Number.MAX_SAFE_INTEGER : 0;
  return Math.max(0, Math.floor(value));
}

function prepareTelemetryStatements(db: Database) {
  return {
    readEventCount: db.prepare('SELECT count FROM queue_event_counts WHERE queue = ?'),
    upsertEventCount: db.prepare(
      `INSERT INTO queue_event_counts (queue, count)
       VALUES (?, ?)
       ON CONFLICT(queue) DO UPDATE SET count = excluded.count`
    ),
    deleteEventCount: db.prepare('DELETE FROM queue_event_counts WHERE queue = ?'),
    incrementBucket: db.prepare(
      `INSERT INTO queue_metric_buckets (queue, type, minute, count)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(queue, type, minute) DO UPDATE SET count = count + excluded.count`
    ),
    readBucket: db.prepare(
      'SELECT count FROM queue_metric_buckets WHERE queue = ? AND type = ? AND minute = ?'
    ),
    updateMeta: db.prepare(
      `INSERT INTO queue_metrics_meta (queue, type, total_count, prev_ts, prev_count)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(queue, type) DO UPDATE SET
         total_count = total_count + excluded.total_count,
         prev_ts = excluded.prev_ts,
         prev_count = excluded.prev_count`
    ),
    clearBuckets: db.prepare('DELETE FROM queue_metric_buckets WHERE queue = ? AND type = ?'),
    readNewest: db.prepare(
      'SELECT MAX(minute) AS minute FROM queue_metric_buckets WHERE queue = ? AND type = ?'
    ),
    trimBuckets: db.prepare(
      'DELETE FROM queue_metric_buckets WHERE queue = ? AND type = ? AND minute < ?'
    ),
    readMetricMeta: db.prepare(
      'SELECT total_count, prev_ts, prev_count FROM queue_metrics_meta WHERE queue = ? AND type = ?'
    ),
    readMetricBuckets: db.prepare(
      'SELECT minute, count FROM queue_metric_buckets WHERE queue = ? AND type = ? ORDER BY minute DESC LIMIT ?'
    ),
    clearQueueMetricMeta: db.prepare('DELETE FROM queue_metrics_meta WHERE queue = ?'),
    clearQueueMetricBuckets: db.prepare('DELETE FROM queue_metric_buckets WHERE queue = ?'),
  };
}

type TelemetryStatements = ReturnType<typeof prepareTelemetryStatements>;

/** Owns SQLite telemetry statements, transactions, and exact event retention counts. */
export class SqliteTelemetryStore {
  private readonly statements: TelemetryStatements;
  private readonly maxTrackedQueues: number;
  private readonly eventCounts: LRUMap<string, number>;
  private readonly metricHeads: LRUMap<string, MetricHeadState>;
  private readonly writeTransaction: (
    countsByQueue: ReadonlyMap<string, number>,
    metricGroups: readonly MetricGroup[],
    eventLimit: number,
    metricLimit: number
  ) => ApplyQueueEventsResult;
  private readonly trimTransaction: (
    queue: string,
    maxLength: number
  ) => { removed: number; retained: number };
  private readonly clearTransaction: (queue: string) => boolean;

  constructor(db: Database, maxTrackedQueues = DEFAULT_MAX_TRACKED_QUEUES) {
    if (!Number.isInteger(maxTrackedQueues) || maxTrackedQueues < 0) {
      throw new RangeError('maxTrackedQueues must be a non-negative integer');
    }
    this.maxTrackedQueues = maxTrackedQueues;
    this.eventCounts = new LRUMap<string, number>(maxTrackedQueues);
    this.metricHeads = new LRUMap<string, MetricHeadState>(maxTrackedQueues * 2);
    this.statements = prepareTelemetryStatements(db);

    this.writeTransaction = db.transaction((countsByQueue, metricGroups, eventLimit, metricLimit) =>
      applyQueueEvents({
        statements: this.statements as TelemetryWriteStatements,
        countsByQueue,
        metricGroups,
        eventLimit,
        metricLimit,
        eventCounts: this.eventCounts,
        metricHeads: this.metricHeads,
      })
    );
    this.trimTransaction = db.transaction((queue, maxLength) => {
      const row = this.statements.readEventCount.get(queue) as { count: number } | null;
      const current = row?.count ?? 0;
      if (current <= maxLength) return { removed: 0, retained: current };
      const removed = current - maxLength;
      if (maxLength === 0) this.statements.deleteEventCount.run(queue);
      else this.statements.upsertEventCount.run(queue, maxLength);
      return { removed, retained: maxLength };
    });
    this.clearTransaction = db.transaction((queue) => this.deleteQueueTelemetryRows(queue));
  }

  writeQueueEvents(
    events: readonly JobEvent[],
    maxEvents: number,
    maxMetricDataPoints: number
  ): boolean {
    if (events.length === 0) return false;
    const eventLimit = normalizeNonNegativeLimit(maxEvents);
    const metricLimit = normalizeNonNegativeLimit(maxMetricDataPoints);
    const preparedEvents = prepareQueueEvents(events);
    const countsByQueue = countEventsByQueue(preparedEvents);
    const metricGroups = groupMetricEvents(preparedEvents);
    if (
      metricGroups.length === 0 &&
      eventLimit > 0 &&
      this.allQueuesAtCap(countsByQueue, eventLimit)
    ) {
      return false;
    }
    const { eventCountUpdates, metricHeadUpdates, wrote } = this.writeTransaction(
      countsByQueue,
      metricGroups,
      eventLimit,
      metricLimit
    );
    for (const update of eventCountUpdates) {
      this.setEventCount(update.queue, update.count);
    }
    if (this.maxTrackedQueues > 0) {
      for (const update of metricHeadUpdates) {
        this.metricHeads.set(update.key, update.state);
      }
    }
    return wrote;
  }

  getMetricMeta(queue: string, type: QueueMetricType): MetricMetaRow | null {
    return this.statements.readMetricMeta.get(queue, type) as MetricMetaRow | null;
  }

  getMetricBuckets(queue: string, type: QueueMetricType, limit: number): MetricBucketRow[] {
    return this.statements.readMetricBuckets.all(queue, type, limit) as MetricBucketRow[];
  }

  trimQueueEvents(queue: string, maxLength: number): number {
    const { removed, retained } = this.trimTransaction(queue, normalizeNonNegativeLimit(maxLength));
    this.setEventCount(queue, retained);
    return removed;
  }

  countQueueEvents(queue: string): number {
    return this.refreshEventCount(queue);
  }

  clearQueueTelemetry(queue: string): boolean {
    const wrote = this.clearTransaction(queue);
    this.markQueueTelemetryCleared(queue);
    return wrote;
  }

  /** Run cached queue deletes inside the caller's transaction. */
  deleteQueueTelemetryRows(queue: string): boolean {
    const c1 = this.statements.deleteEventCount.run(queue).changes;
    const c2 = this.statements.clearQueueMetricMeta.run(queue).changes;
    const c3 = this.statements.clearQueueMetricBuckets.run(queue).changes;
    return c1 + c2 + c3 > 0;
  }

  markQueueTelemetryCleared(queue: string): void {
    this.eventCounts.delete(queue);
    this.metricHeads.delete(metricHeadKey(queue, 'completed'));
    this.metricHeads.delete(metricHeadKey(queue, 'failed'));
  }

  private allQueuesAtCap(countsByQueue: ReadonlyMap<string, number>, eventLimit: number): boolean {
    if (this.maxTrackedQueues === 0) return false;
    for (const queue of countsByQueue.keys()) {
      if (this.eventCounts.get(queue) !== eventLimit) return false;
    }
    return true;
  }

  private setEventCount(queue: string, count: number): void {
    if (count === 0 || this.maxTrackedQueues === 0) this.eventCounts.delete(queue);
    else this.eventCounts.set(queue, count);
  }

  private refreshEventCount(queue: string): number {
    const row = this.statements.readEventCount.get(queue) as { count: number } | null;
    const count = row?.count ?? 0;
    this.setEventCount(queue, count);
    return count;
  }
}
