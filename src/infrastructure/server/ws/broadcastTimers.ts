/**
 * Shared lazy periodic broadcast timer controller for SSE and WebSocket handlers.
 * Arms intervals and QueueCountsScheduler only while enabled and at least one client is active.
 */

import type { QueueManager } from '../../../application/queueManager';
import { QueueCountsScheduler } from '../queueCountsScheduler';
import { buildHealthSnapshot, buildStatsSnapshot, buildStorageSnapshot } from './snapshots';

export interface LazyBroadcastCallbacks {
  hasClients: () => boolean;
  clientCount: () => number;
  emit: (event: string, data: Record<string, unknown>) => void;
  healthChannel?: 'sse';
  heartbeat?: { intervalMs: number; onTick: () => void };
}

export class LazyBroadcastTimers {
  private queueManager: QueueManager | null = null;
  private queueCountsScheduler: QueueCountsScheduler | null = null;
  private intervals: ReturnType<typeof setInterval>[] = [];
  private statsInFlight = false;

  constructor(private readonly callbacks: LazyBroadcastCallbacks) {}

  enable(qm: QueueManager): void {
    if (this.queueManager !== qm && this.intervals.length > 0) {
      this.disarm();
    }
    this.queueManager = qm;
    this.ensureArmed();
  }

  disable(): void {
    this.queueManager = null;
    this.disarm();
  }

  ensureArmed(): void {
    const qm = this.queueManager;
    if (!qm || !this.callbacks.hasClients() || this.intervals.length > 0) return;

    this.queueCountsScheduler ??= new QueueCountsScheduler(qm, (queue, counts) => {
      this.callbacks.emit('queue:counts', {
        queue,
        waiting: counts.waiting,
        prioritized: counts.prioritized,
        active: counts.active,
        completed: counts.completed,
        failed: counts.failed,
        delayed: counts.delayed,
      });
    });

    if (this.callbacks.heartbeat) {
      const { intervalMs, onTick } = this.callbacks.heartbeat;
      this.intervals.push(
        setInterval(() => {
          try {
            onTick();
          } catch {
            // Heartbeat errors must not crash the periodic timer.
          }
        }, intervalMs)
      );
    }
    this.intervals.push(
      setInterval(() => {
        if (!this.callbacks.hasClients()) return;
        void this.emitStats(qm);
      }, 5000),
      setInterval(() => {
        if (!this.callbacks.hasClients()) return;
        try {
          const snapshot = buildHealthSnapshot(
            qm,
            this.callbacks.clientCount(),
            this.callbacks.healthChannel
          );
          this.callbacks.emit('health:status', snapshot);
        } catch {
          // Transient health snapshot errors must not crash the periodic timer.
        }
      }, 10000),
      setInterval(() => {
        if (!this.callbacks.hasClients()) return;
        try {
          this.callbacks.emit('storage:status', buildStorageSnapshot(qm));
        } catch {
          // Transient storage snapshot errors must not crash the periodic timer.
        }
      }, 30000)
    );
  }

  disarm(): void {
    this.queueCountsScheduler?.stop();
    this.queueCountsScheduler = null;
    for (const timer of this.intervals) clearInterval(timer);
    this.intervals = [];
  }

  scheduleQueueCounts(queue: string): void {
    this.queueCountsScheduler?.schedule(queue);
  }

  private async emitStats(qm: QueueManager): Promise<void> {
    if (this.statsInFlight) return;
    this.statsInFlight = true;
    try {
      const snapshot = await buildStatsSnapshot(qm);
      if (this.queueManager !== qm || !this.callbacks.hasClients()) return;
      this.callbacks.emit('stats:snapshot', snapshot);
    } catch {
      // A failed durable read must not be replaced by a stale local snapshot.
    } finally {
      this.statsInFlight = false;
    }
  }
}
