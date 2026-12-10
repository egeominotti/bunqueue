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

const ERROR_THRESHOLDS = new Set([5, 10, 25, 50, 100]);

function isNonNegativeStat(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0;
}

/**
 * Worker Manager. Liveness uses WORKER_TIMEOUT_MS and the stale sweep runs every
 * WORKER_CLEANUP_INTERVAL_MS (`shared/workerTimeouts.ts`); the constructor reads both,
 * so a malformed value fails QueueManager construction instead of spinning the sweep.
 */
export class WorkerManager {
  private readonly workers = new Map<WorkerId, Worker>();
  private readonly byClientId = new Map<string, Set<WorkerId>>();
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

  private indexClient(id: WorkerId, clientId?: string | null): void {
    if (!clientId) return;
    let ids = this.byClientId.get(clientId);
    if (!ids) {
      ids = new Set<WorkerId>();
      this.byClientId.set(clientId, ids);
    }
    ids.add(id);
  }

  private unindexClient(id: WorkerId, clientId?: string | null): void {
    if (!clientId) return;
    const ids = this.byClientId.get(clientId);
    if (ids && ids.delete(id) && ids.size === 0) this.byClientId.delete(clientId);
  }

  /** Register a new worker */
  register(
    name: string,
    queues: string[],
    concurrency: number = 1,
    opts?: CreateWorkerOptions
  ): Worker {
    if (opts?.workerId) {
      const existing = this.workers.get(opts.workerId);
      if (existing) {
        existing.name = name;
        existing.queues = queues;
        existing.concurrency = concurrency;
        existing.lastSeen = Date.now();
        if (opts.hostname) existing.hostname = opts.hostname;
        if (opts.pid) existing.pid = opts.pid;
        if (opts.clientId !== undefined && opts.clientId !== existing.clientId) {
          this.unindexClient(existing.id, existing.clientId);
          existing.clientId = opts.clientId;
          this.indexClient(existing.id, existing.clientId);
        }
        return existing;
      }
    }
    const worker = createWorker(name, queues, concurrency, opts);
    this.workers.set(worker.id, worker);
    this.indexClient(worker.id, worker.clientId);
    return worker;
  }

  /** Unregister a worker */
  unregister(id: WorkerId): boolean {
    const worker = this.workers.get(id);
    if (worker) {
      this.totalActiveJobsCounter -= worker.activeJobs;
      this.unindexClient(id, worker.clientId);
    }
    const deleted = this.workers.delete(id);
    if (deleted) this.notifyRemoved(id);
    return deleted;
  }

  /** Unregister all workers associated with a TCP client ID */
  unregisterByClientId(clientId: string): number {
    const ids = this.byClientId.get(clientId);
    if (!ids) return 0;
    let removed = 0;
    for (const id of [...ids]) {
      const worker = this.workers.get(id);
      this.unindexClient(id, clientId);
      if (!worker || worker.clientId !== clientId) continue;
      this.totalActiveJobsCounter -= worker.activeJobs;
      this.workers.delete(id);
      this.notifyRemoved(id);
      this.dashboardEmit?.('worker:disconnected', { workerId: id, name: worker.name, clientId });
      removed++;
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
      if (isNonNegativeStat(stats.activeJobs)) {
        this.totalActiveJobsCounter += stats.activeJobs - worker.activeJobs;
        worker.activeJobs = stats.activeJobs;
      }
      if (isNonNegativeStat(stats.processed)) {
        this.totalProcessedCounter += stats.processed - worker.processedJobs;
        worker.processedJobs = stats.processed;
      }
      if (isNonNegativeStat(stats.failed)) {
        this.totalFailedCounter += stats.failed - worker.failedJobs;
        worker.failedJobs = stats.failed;
      }
    }
    return true;
  }

  /** Increment active jobs count */
  incrementActive(id: WorkerId, jobId?: string): void {
    const worker = this.workers.get(id);
    if (!worker) return;
    worker.activeJobs++;
    this.totalActiveJobsCounter++;
    worker.lastSeen = Date.now();
    if (jobId) worker.currentJob = jobId;
  }

  /** Decrement active jobs and increment processed */
  jobCompleted(id: WorkerId): void {
    const worker = this.workers.get(id);
    if (!worker) return;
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

  /** Decrement active jobs and increment failed */
  jobFailed(id: WorkerId): void {
    const worker = this.workers.get(id);
    if (!worker) return;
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
    const total = worker.processedJobs + worker.failedJobs;
    if (total >= 5 && ERROR_THRESHOLDS.has(worker.failedJobs)) {
      this.dashboardEmit?.('worker:error', {
        workerId: id,
        name: worker.name,
        failedJobs: worker.failedJobs,
        processedJobs: worker.processedJobs,
        failureRate: +(worker.failedJobs / total).toFixed(3),
      });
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
    const staleTimeout = workerTimeoutMs() * 3;
    for (const [id, worker] of this.workers) {
      if (now - worker.lastSeen > staleTimeout) {
        this.totalActiveJobsCounter -= worker.activeJobs;
        this.unindexClient(id, worker.clientId);
        this.workers.delete(id);
        this.notifyRemoved(id);
        this.dashboardEmit?.('worker:removed-stale', { workerId: id, name: worker.name });
      }
    }
  }

  /** Stop cleanup */
  stop(): void {
    this.cleanupInterval?.clear();
    this.cleanupInterval = null;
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
