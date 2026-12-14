import { assertDuration } from '../../../shared/durations';
import { getSharedManager } from '../../manager';
import { coerceNumericString } from '../../tcp/numeric';
import type { PoolHealth } from '../../tcpPool';
import type { Job } from '../../types';
import { updateGroupConcurrency } from '../../worker/runtime/options';
import { safeEmitWorkerEvent } from '../../worker/safeEmit';
import { resolveConcurrency } from './options';
import { isSlotIdle } from './poolHelpers';
import { SandboxedLifecycle } from './lifecycle';

/**
 * Runtime controls for SandboxedWorker: pause/resume, dynamic concurrency scaling,
 * cooperative job cancellation, rate limiting, group rate limiting, and health.
 */
export abstract class SandboxedControl<T = unknown> extends SandboxedLifecycle<T> {
  pause(): void {
    if (!this.running || this.paused) return;
    this.paused = true;
    this.poolLease?.abortWait();
    this.wakePullLoop();
    safeEmitWorkerEvent(this, 'paused', 'paused-listener', '');
  }

  resume(): void {
    if (!this.running || !this.paused) return;
    this.paused = false;
    this.wakePullLoop();
    safeEmitWorkerEvent(this, 'resumed', 'resumed-listener', '');
  }

  isPaused(): boolean {
    return this.paused && this.running;
  }

  isClosed(): boolean {
    return this.closed;
  }

  get closing(): Promise<void> | null {
    return this.getStoppingPromise();
  }

  get concurrency(): number {
    return this.options.concurrency;
  }

  set concurrency(value: number) {
    const next = resolveConcurrency(value);
    const prev = this.options.concurrency;
    this.options.concurrency = next;
    // If startPool() is still initializing slots, let it spawn up to the updated target.
    if (!this.running || this.isStarting() || next === prev) return;
    if (next > prev) {
      // First reclaim any live busy slots previously marked `excess` on scale-down.
      let liveCount = 0;
      for (const w of this.workers) {
        if (w.terminated && w.retired) continue;
        if (liveCount < next) {
          w.excess = false;
          liveCount++;
        }
      }
      for (let i = liveCount; i < next; i++) {
        void this.spawnWorker(this.workers.length).catch(() => undefined);
      }
      this.wakePullLoop();
      return;
    }
    // Scale down: terminate excess idle slots immediately; mark excess busy slots to retire on finish.
    let kept = 0;
    for (let i = 0; i < this.workers.length; i++) {
      const w = this.workers[i];
      if (w.terminated && w.retired) continue;
      if (kept < next) {
        kept++;
        w.excess = false;
        continue;
      }
      if (!w.busy) {
        if (!w.terminated) {
          w.terminated = true;
          w.worker.terminate();
        }
        w.retired = true;
        w.excess = true;
      } else {
        w.excess = true;
      }
    }
    this.compactExcessWorkers();
    if (!this.workers.some((w) => isSlotIdle(w))) this.poolLease?.abortWait();
  }

  get groupConcurrency(): number | undefined {
    return this.group?.concurrency;
  }

  set groupConcurrency(value: number) {
    const { next, previous } = updateGroupConcurrency(this.group, value);
    this.group = next;
    if (value !== previous && this.running && !this.getStoppingPromise()) {
      this.wakePullLoop(true, true);
    }
  }

  /** Return aggregated TCP connection pool health, or null in embedded mode / after stop. */
  getHealth(): PoolHealth | null {
    return this.holdsPool && this.tcp ? this.tcp.getHealth() : null;
  }

  /** Signal cooperative cancellation to an active job's AbortSignal inside its worker thread. */
  cancelJob(jobId: string, reason?: string): boolean {
    const worker = this.workers.find(
      (w) =>
        w.busy && w.currentJob && String(w.currentJob.id) === jobId && !w.terminated && !w.settling
    );
    if (!worker) return false;
    const message = reason ?? 'Job cancelled by worker';
    this.cancelledJobs.add(jobId);
    this.cancelReasons.set(jobId, message);
    if (worker.dispatched) {
      try {
        worker.worker.postMessage({
          type: 'abort',
          jobId,
          deliveryId: worker.deliveryId,
          reason: message,
        });
      } catch {
        // Thread exited before receiving abort message.
      }
    }
    safeEmitWorkerEvent(this, 'cancelled', 'cancelled-listener', jobId, {
      jobId,
      reason: message,
    });
    return true;
  }

  /** Signal cooperative cancellation to every active job currently running in the pool. */
  cancelAllJobs(reason?: string): void {
    const message = reason ?? 'All jobs cancelled';
    for (const worker of this.workers) {
      if (!worker.busy || !worker.currentJob || worker.terminated || worker.settling) continue;
      const id = String(worker.currentJob.id);
      this.cancelledJobs.add(id);
      this.cancelReasons.set(id, message);
      if (worker.dispatched) {
        try {
          worker.worker.postMessage({
            type: 'abort',
            jobId: id,
            deliveryId: worker.deliveryId,
            reason: message,
          });
        } catch {
          // Thread exited before receiving abort message.
        }
      }
      safeEmitWorkerEvent(this, 'cancelled', 'cancelled-listener', id, {
        jobId: id,
        reason: message,
      });
    }
  }

  isJobCancelled(jobId: string): boolean {
    return this.cancelledJobs.has(jobId);
  }

  getRateLimiterInfo(): { current: number; max: number; duration: number } | null {
    return this.rateLimiter.getRateLimiterInfo();
  }

  rateLimit(expireTimeMs: number): void {
    const ms = coerceNumericString(expireTimeMs ?? 0);
    if (typeof ms !== 'number') assertDuration(ms, 'SandboxedWorker.rateLimit: expireTimeMs');
    this.rateLimiter.rateLimit(ms as number);
    this.wakePullLoop();
  }

  isRateLimited(): boolean {
    return this.rateLimiter.isRateLimited();
  }

  async rateLimitGroup(job: Job<T>, duration: number): Promise<void> {
    const groupId = job.opts.group?.id;
    if (groupId === undefined) throw new Error('Cannot rate limit a job without a group');
    if (!Number.isSafeInteger(duration) || duration <= 0) {
      throw new Error('duration must be a positive safe integer');
    }
    const activeWorker = this.workers.find(
      (w) => w.currentJob && String(w.currentJob.id) === job.id
    );
    const activeToken = job.token ?? activeWorker?.currentToken ?? undefined;
    if (!this.tcp) {
      const manager = this.customManager ?? getSharedManager();
      await manager.rateLimitGroup(this.queueKey, String(groupId), duration);
    } else {
      const response = await this.tcp.send({
        cmd: 'RateLimitGroup',
        queue: this.queueKey,
        groupId: String(groupId),
        duration,
      });
      if (!response.ok) throw new Error(String(response.error ?? 'Group rate limiting failed'));
    }
    const trackedJob = activeWorker?.currentJob ?? null;
    if (activeWorker && trackedJob && String(trackedJob.id) === job.id) {
      activeWorker.manualTransitionInFlight = (activeWorker.manualTransitionInFlight ?? 0) + 1;
    }
    try {
      const moved = await job.moveToWait(activeToken);
      if (
        moved &&
        activeWorker &&
        activeWorker.currentJob === trackedJob &&
        trackedJob !== null &&
        (activeToken === undefined || activeWorker.currentToken === activeToken)
      ) {
        activeWorker.manualOutcome = { kind: 'transitioned' };
      }
    } finally {
      if (activeWorker && trackedJob && activeWorker.currentJob === trackedJob) {
        activeWorker.manualTransitionInFlight = Math.max(
          0,
          (activeWorker.manualTransitionInFlight ?? 1) - 1
        );
      }
    }
  }

  protected compactExcessWorkers(): void {
    for (let i = this.workers.length - 1; i >= 0; i--) {
      const w = this.workers[i];
      if (w.excess && !w.busy && w.terminated) {
        this.workers.splice(i, 1);
      }
    }
  }
}
