import { jobId } from '../../../domain/types/job';
import { JobScheduler } from '../../jobScheduler';
import { getSharedManager } from '../../manager';
import { sendOnPrimaryConnection } from '../../tcp/poolControl';
import { releaseHeldPoolLease } from '../poolLease';
import { safeEmitWorkerEvent } from '../safeEmit';
import type { ManualJob } from '../types';
import { WorkerManual } from './manual';
import type { WorkerDelivery } from './state';

const MINIMUM_BLOCK_TIMEOUT_SECONDS = 0.001;
const MAXIMUM_BLOCK_TIMEOUT_SECONDS = 10;

export abstract class WorkerLifecycle<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends WorkerManual<T, R, N> {
  private returningBatches = 0;
  private jobSchedulerInstance: JobScheduler | null = null;

  /** Fully qualified queue name (`<prefix>:<name>`). */
  get qualifiedName(): string {
    const prefix = (this.opts.prefix ?? '').replace(/:+$/, '');
    return `${prefix || 'bull'}:${this.name}`;
  }

  /** Minimum blocking poll timeout granularity in seconds (BullMQ v6 compatible). */
  get minimumBlockTimeout(): number {
    return MINIMUM_BLOCK_TIMEOUT_SECONDS;
  }

  /** Maximum blocking poll timeout in seconds (BullMQ v6 compatible). */
  get maximumBlockTimeout(): number {
    return MAXIMUM_BLOCK_TIMEOUT_SECONDS;
  }

  /**
   * Process a manually fetched job (BullMQ v6 compatible).
   * Supports both BullMQ's `() => boolean` callback (pulling the next job when true)
   * and an async callback returning the next `ManualJob`.
   */
  processJob(
    job: ManualJob<T, N>,
    token?: string,
    fetchNextCallback?: () => boolean | Promise<boolean | ManualJob<T, N> | undefined>
  ): Promise<ManualJob<T, N> | undefined> {
    if (!fetchNextCallback) {
      return this.processJobManually(job, token);
    }
    return this.processJobManually(job, token, async () => {
      const next = await fetchNextCallback();
      if (typeof next === 'boolean') {
        if (!next || this._closing || this.closed || this.paused) return undefined;
        return this.getNextJob(token);
      }
      return next;
    });
  }

  /** Lazily create and return a `JobScheduler` bound to this worker's queue and transport. */
  get jobScheduler(): Promise<JobScheduler> {
    if (this.closed || this._closing) {
      return Promise.reject(new Error('Worker is closed'));
    }
    if (!this.jobSchedulerInstance || this.jobSchedulerInstance.closing !== undefined) {
      const scheduler = new JobScheduler(this.name, {
        embedded: this.embedded,
        dataPath: this.opts.dataPath,
        connection: this.opts.connection,
        telemetry: this.opts.telemetry,
        ...(this.opts.prefix ? { prefixKey: this.opts.prefix } : {}),
      });
      scheduler.on('error', (err) => {
        if (this.listenerCount('error') > 0) this.emit('error', err);
      });
      this.jobSchedulerInstance = scheduler;
    }
    return Promise.resolve(this.jobSchedulerInstance);
  }

  async close(force = false): Promise<void> {
    if (this.closed) return;
    if (force) {
      this._forceClose = true;
      this.stopHeartbeats();
    }
    this._closingPromise ??= this._doClose();
    return this._closingPromise;
  }

  disconnect(): Promise<void> {
    return this.close();
  }

  private stopHeartbeats(): void {
    this.stopJobHeartbeat();
    this.workerHeartbeatTimer?.clear();
    this.workerHeartbeatTimer = null;
  }

  protected async _doClose(): Promise<void> {
    this._closing = true;
    this.running = false;
    this.paused = false;
    this.abortManualPulls();
    safeEmitWorkerEvent(this, 'closing', 'closing-listener', '', 'closing queue');
    this.clearPollTimer();
    this.poolLease?.cancelAndReleaseHeld();
    this.batchAffinity = undefined;
    this.batchWaitDeadline = null;
    this.ackBatcher.notifyCapacityChanged();
    const buffered = this.pendingJobs.slice(this.pendingJobsHead);
    this.pendingJobs = [];
    this.pendingJobsHead = 0;
    for (const delivery of buffered) releaseHeldPoolLease(delivery);

    await this.releaseUnstartedJobs([...this.currentDeliveries.values()]);
    while (this.activeJobs > 0 && !this._forceClose) await Bun.sleep(50);

    await this.ackBatcher.flush();
    await this.ackBatcher.waitForInFlight();
    this.ackBatcher.stop();
    this.stopHeartbeats();

    if (this.registered) {
      if (this.embedded) {
        getSharedManager().unregisterWorker(this.workerId);
      } else if (this.tcp) {
        try {
          await sendOnPrimaryConnection(this.tcp, {
            cmd: 'UnregisterWorker',
            workerId: this.workerId,
          });
        } catch {
          // Best-effort unregister — server will cleanup via stale timeout.
        }
      }
      this.registered = false;
    }
    this.onPrimaryConnectionState(false);

    if (!this.embedded) await Bun.sleep(100);
    // An unanswered TCP long poll is cancelled by closing its connection. Finish
    // returning any deliveries we already received before closing that connection.
    // Embedded pulls have no disconnect recovery and must finish handing back jobs.
    while (this.returningBatches > 0 || (this.embedded && this.pendingPull > 0)) {
      await Bun.sleep(10);
    }
    if (this.stalledUnsubscribe) {
      this.stalledUnsubscribe();
      this.stalledUnsubscribe = null;
    }
    if (this.primaryLifecycleUnsubscribe) {
      this.primaryLifecycleUnsubscribe();
      this.primaryLifecycleUnsubscribe = null;
    }

    this.clearDeliveries();
    this.pulledJobIds.clear();
    this.jobTokens.clear();
    this.cancelledJobs.clear();
    if (this.groupLimiter) this.groupLimiter.clear();

    if (this.sandboxCleanup) await this.sandboxCleanup();
    if (this.jobSchedulerInstance) {
      const scheduler = this.jobSchedulerInstance;
      this.jobSchedulerInstance = null;
      await scheduler.close();
    }
    if (this.tcpPool) this.tcpPool.close();
    this.poolLease?.releaseAllLive();
    this.closed = true;
    this._closing = false;
    safeEmitWorkerEvent(this, 'closed', 'closed-listener', '');
  }

  protected async releaseUnstartedJobs(deliveries: WorkerDelivery[]): Promise<void> {
    this.returningBatches++;
    try {
      for (const delivery of deliveries) {
        if (this.isCurrentDelivery(delivery) && !this.isActiveDelivery(delivery)) {
          await this.releasePulledJob(delivery);
        } else if (!this.isActiveDelivery(delivery)) {
          releaseHeldPoolLease(delivery);
        }
      }
    } finally {
      this.returningBatches--;
    }
  }

  protected override onPausePoolCleanup(): void {
    if (!this.poolLease) return;
    this.poolLease.cancelAndReleaseHeld();
    this.batchAffinity = undefined;
    this.batchWaitDeadline = null;
    if (this.pendingJobsHead < this.pendingJobs.length) {
      const buffered = this.pendingJobs.slice(this.pendingJobsHead);
      this.pendingJobs = [];
      this.pendingJobsHead = 0;
      for (const delivery of buffered) releaseHeldPoolLease(delivery);
      void this.releaseUnstartedJobs(buffered);
    }
  }

  private async releasePulledJob(delivery: WorkerDelivery): Promise<void> {
    const id = String(delivery.job.id);
    const { token } = delivery;
    try {
      if (this.embedded) {
        const manager = getSharedManager();
        await manager.moveActiveToWait(jobId(id), token ?? undefined);
      } else if (this.tcp) {
        await this.tcp.send({
          cmd: 'MoveToWait',
          id,
          ...(token ? { token } : {}),
        });
      }
    } catch {
      // Lock expiration recovers anything that could not be released.
    } finally {
      this.forgetDelivery(delivery);
    }
  }
}
