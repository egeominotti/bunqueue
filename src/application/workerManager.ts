/**
 * Worker Manager
 * Tracks connected workers and their status
 */

import {
  type Worker,
  type WorkerId,
  type CreateWorkerOptions,
  createWorker,
} from '../domain/types/worker';
import { safeInterval, type SafeTimer } from '../shared/timers';
import { workerCleanupIntervalMs, workerTimeoutMs } from '../shared/workerTimeouts';

/**
 * Worker Manager. Liveness uses WORKER_TIMEOUT_MS and the stale sweep runs every
 * WORKER_CLEANUP_INTERVAL_MS (`shared/workerTimeouts.ts`); the constructor reads both,
 * so a malformed value fails QueueManager construction instead of spinning the sweep.
 */
export class WorkerManager {
  private readonly workers = new Map<WorkerId, Worker>();
  private readonly removeListeners = new Set<(workerId: WorkerId) => void>();
  private cleanupInterval: SafeTimer | null = null;
  private dashboardEmit: ((event: string, data: Record<string, unknown>) => void) | null = null;

  /** Running counters for O(1) stats - avoids O(n) reduce operations */
  private totalProcessedCounter = 0;
  private totalFailedCounter = 0;
  private totalActiveJobsCounter = 0;

  constructor() {
    workerTimeoutMs();
    this.startCleanup();
  }

  /** Set the dashboard event emitter callback */
  setDashboardEmit(callback: (event: string, data: Record<string, unknown>) => void): void {
    this.dashboardEmit = callback;
  }

  /** Subscribe to worker removals (explicit unregister, client disconnect, or stale sweep) */
  onRemove(listener: (workerId: WorkerId) => void): () => void {
    this.removeListeners.add(listener);
    return () => {
      this.removeListeners.delete(listener);
    };
  }

  private notifyRemoved(id: WorkerId): void {
    for (const listener of this.removeListeners) {
      try {
        listener(id);
      } catch {
        // Listener isolation: do not interrupt worker cleanup loops.
      }
    }
  }

  /** Register a new worker */
  register(
    name: string,
    queues: string[],
    concurrency: number = 1,
    opts?: CreateWorkerOptions
  ): Worker {
    // If client provides a workerId and it's already registered, update it
    if (opts?.workerId) {
      const existing = this.workers.get(opts.workerId);
      if (existing) {
        existing.name = name;
        existing.queues = queues;
        existing.concurrency = concurrency;
        existing.lastSeen = Date.now();
        if (opts.hostname) existing.hostname = opts.hostname;
        if (opts.pid) existing.pid = opts.pid;
        if (opts.clientId !== undefined) existing.clientId = opts.clientId;
        return existing;
      }
    }
    const worker = createWorker(name, queues, concurrency, opts);
    this.workers.set(worker.id, worker);
    return worker;
  }

  /** Unregister a worker */
  unregister(id: WorkerId): boolean {
    const worker = this.workers.get(id);
    if (worker) {
      // Adjust running counters before removal
      this.totalActiveJobsCounter -= worker.activeJobs;
    }
    const deleted = this.workers.delete(id);
    if (deleted) this.notifyRemoved(id);
    return deleted;
  }

  /** Unregister all workers associated with a TCP client ID */
  unregisterByClientId(clientId: string): number {
    let removed = 0;
    for (const [id, worker] of this.workers) {
      if (worker.clientId === clientId) {
        this.totalActiveJobsCounter -= worker.activeJobs;
        this.workers.delete(id);
        this.notifyRemoved(id);
        this.dashboardEmit?.('worker:disconnected', { workerId: id, name: worker.name, clientId });
        removed++;
      }
    }
    return removed;
  }

  /** Get worker by ID */
  get(id: WorkerId): Worker | undefined {
    return this.workers.get(id);
  }

  /** Update worker last seen time and optionally client-reported stats */
  heartbeat(
    id: WorkerId,
    stats?: { activeJobs?: number; processed?: number; failed?: number }
  ): boolean {
    const worker = this.workers.get(id);
    if (!worker) return false;
    worker.lastSeen = Date.now();
    if (stats) {
      if (
        typeof stats.activeJobs === 'number' &&
        Number.isFinite(stats.activeJobs) &&
        stats.activeJobs >= 0
      ) {
        this.totalActiveJobsCounter -= worker.activeJobs;
        worker.activeJobs = stats.activeJobs;
        this.totalActiveJobsCounter += stats.activeJobs;
      }
      if (
        typeof stats.processed === 'number' &&
        Number.isFinite(stats.processed) &&
        stats.processed >= 0
      ) {
        this.totalProcessedCounter -= worker.processedJobs;
        worker.processedJobs = stats.processed;
        this.totalProcessedCounter += stats.processed;
      }
      if (typeof stats.failed === 'number' && Number.isFinite(stats.failed) && stats.failed >= 0) {
        this.totalFailedCounter -= worker.failedJobs;
        worker.failedJobs = stats.failed;
        this.totalFailedCounter += stats.failed;
      }
    }
    return true;
  }

  /** Increment active jobs count */
  incrementActive(id: WorkerId, jobId?: string): void {
    const worker = this.workers.get(id);
    if (worker) {
      worker.activeJobs++;
      this.totalActiveJobsCounter++;
      worker.lastSeen = Date.now();
      if (jobId) {
        worker.currentJob = jobId;
      }
    }
  }

  /** Decrement active jobs and increment processed */
  jobCompleted(id: WorkerId): void {
    const worker = this.workers.get(id);
    if (worker) {
      if (worker.activeJobs > 0) {
        worker.activeJobs--;
        this.totalActiveJobsCounter--;
      }
      worker.processedJobs++;
      this.totalProcessedCounter++;
      worker.lastSeen = Date.now();
      if (worker.activeJobs === 0) {
        worker.currentJob = null;
        this.dashboardEmit?.('worker:idle', { workerId: id, processedJobs: worker.processedJobs });
      }
    }
  }

  /** Decrement active jobs and increment failed */
  jobFailed(id: WorkerId): void {
    const worker = this.workers.get(id);
    if (worker) {
      if (worker.activeJobs > 0) {
        worker.activeJobs--;
        this.totalActiveJobsCounter--;
      }
      worker.failedJobs++;
      this.totalFailedCounter++;
      worker.lastSeen = Date.now();
      if (worker.activeJobs === 0) {
        worker.currentJob = null;
        this.dashboardEmit?.('worker:idle', { workerId: id, processedJobs: worker.processedJobs });
      }
      // Emit worker:error at failure thresholds (5, 10, 25, 50, 100)
      const total = worker.processedJobs + worker.failedJobs;
      if (
        total >= 5 &&
        (worker.failedJobs === 5 ||
          worker.failedJobs === 10 ||
          worker.failedJobs === 25 ||
          worker.failedJobs === 50 ||
          worker.failedJobs === 100)
      ) {
        this.dashboardEmit?.('worker:error', {
          workerId: id,
          name: worker.name,
          failedJobs: worker.failedJobs,
          processedJobs: worker.processedJobs,
          failureRate: +(worker.failedJobs / total).toFixed(3),
        });
      }
    }
  }

  /** List all workers */
  list(): Worker[] {
    return Array.from(this.workers.values());
  }

  /** List active workers (seen recently) */
  listActive(): Worker[] {
    const now = Date.now();
    const timeoutMs = workerTimeoutMs();
    return Array.from(this.workers.values()).filter((w) => now - w.lastSeen < timeoutMs);
  }

  /** Get workers for a specific queue (only active workers with recent heartbeat) */
  getForQueue(queue: string): Worker[] {
    const now = Date.now();
    const timeoutMs = workerTimeoutMs();
    return Array.from(this.workers.values()).filter(
      (w) => w.queues?.includes(queue) && now - w.lastSeen < timeoutMs
    );
  }

  /** Start cleanup interval */
  private startCleanup(): void {
    this.cleanupInterval = safeInterval(() => {
      this.cleanupStale();
    }, workerCleanupIntervalMs());
  }

  /** Remove stale workers */
  private cleanupStale(): void {
    const now = Date.now();
    const staleTimeout = workerTimeoutMs() * 3; // Give extra time before removal

    for (const [id, worker] of this.workers) {
      if (now - worker.lastSeen > staleTimeout) {
        // Adjust running counters before removal
        this.totalActiveJobsCounter -= worker.activeJobs;
        this.workers.delete(id);
        this.notifyRemoved(id);
        this.dashboardEmit?.('worker:removed-stale', { workerId: id, name: worker.name });
      }
    }
  }

  /** Stop cleanup */
  stop(): void {
    if (this.cleanupInterval) {
      this.cleanupInterval.clear();
      this.cleanupInterval = null;
    }
  }

  /** Get stats - O(n) only for active count, O(1) for other metrics */
  getStats() {
    const now = Date.now();
    const timeoutMs = workerTimeoutMs();
    let activeWorkers = 0;
    let concurrencySlots = 0;

    // Only iterate once for time-based active count and configured capacity.
    for (const worker of this.workers.values()) {
      if (now - worker.lastSeen < timeoutMs) {
        activeWorkers++;
        concurrencySlots += worker.concurrency;
      }
    }

    return {
      total: this.workers.size,
      active: activeWorkers,
      totalProcessed: this.totalProcessedCounter,
      totalFailed: this.totalFailedCounter,
      activeJobs: this.totalActiveJobsCounter,
      concurrencySlots,
    };
  }
}
