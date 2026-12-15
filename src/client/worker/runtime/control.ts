import { safeHostname } from '../../../shared/hostname';
import { jobId } from '../../../domain/types/job';
import { assertDuration } from '../../../shared/durations';
import { safeInterval } from '../../../shared/timers';
import { getSharedManager } from '../../manager';
import { assertTcpOk } from '../../flowJobTypes';
import { coerceNumericString } from '../../tcp/numeric';
import type { PoolHealth } from '../../tcpPool';
import type { Job } from '../../types';
import { settleHeartbeatOutcome, snapshotRenewableDeliveries } from '../heartbeatFence';
import { safeEmitWorkerEvent } from '../safeEmit';
import { runEmbeddedHeartbeatTick, startHeartbeat } from '../workerHeartbeat';
import type { Span, SpanKind } from '../../telemetry';
import { trace as telemetryTrace } from '../../telemetryTrace';
import { resolveWorkerConcurrency, updateGroupConcurrency } from './options';
import { WorkerState } from './state';
import { executeWorkerRateLimitGroup, subscribeWorkerStalledEvents } from './v6Options';
import { workerDelay } from './workerDelay';

export abstract class WorkerControl<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends WorkerState<T, R, N> {
  run(): void {
    if (!this.processor) throw new Error('No process function is defined.');
    if (this.running || this.closed || this._closing || this._closingPromise !== null) return;
    this.running = true;
    this.paused = false;
    queueMicrotask(() => {
      if (!this.closed) this.emit('ready');
    });

    if (!this.stalledUnsubscribe && !this.opts.skipStalledCheck) {
      this.subscribeToStalledEvents();
    }

    if (this.embedded && !this.registered) {
      getSharedManager().registerWorker(this.workerName, [this.queueKey], this.opts.concurrency, {
        workerId: this.workerId,
        hostname: safeHostname(),
        pid: process.pid,
        startedAt: this.startedAt,
      });
      this.registered = true;
    } else if (this.tcp && !this.registered) {
      this.wantsRegistration = true;
      this.registerWithServer();
    }

    this.startJobHeartbeat();
    if (this.opts.heartbeatInterval > 0) this.startWorkerHeartbeat();
    if (this.stalledSubscription) {
      void this.stalledSubscription.waitUntilReady().then(
        () => this.poll(),
        () => this.poll()
      );
    } else {
      this.poll();
    }
  }

  protected startJobHeartbeat(): void {
    if (this.heartbeatTimer || this.opts.skipLockRenewal || this.opts.heartbeatInterval === 0)
      return;
    const jobIds = () =>
      this.running || this.paused || this._closing ? this.pulledJobIds : this.manualProcessorIds();
    if (this.embedded) {
      this.heartbeatTimer = safeInterval(() => {
        const manager = getSharedManager();
        runEmbeddedHeartbeatTick(
          snapshotRenewableDeliveries(this.currentDeliveries, jobIds(), this.opts.useLocks),
          this.opts.useLocks,
          (id, token) => manager.jobHeartbeat(jobId(id), token),
          (entries, staleIds) => settleHeartbeatOutcome(this.currentDeliveries, entries, staleIds),
          this
        );
      }, this.opts.heartbeatInterval);
    } else {
      this.heartbeatTimer = startHeartbeat(
        this.getHeartbeatDeps(),
        this.opts.heartbeatInterval,
        jobIds
      );
    }
  }

  // A manually pulled job may be held for explicit lease management. Only
  // manual deliveries actually in a processor get automatic renewal.
  private *manualProcessorIds(): Iterable<string> {
    for (const [id, delivery] of this.currentDeliveries) {
      if (this.isActiveDelivery(delivery)) yield id;
    }
  }

  protected stopJobHeartbeat(): void {
    this.heartbeatTimer?.clear();
    this.heartbeatTimer = null;
  }

  protected subscribeToStalledEvents(): void {
    const { subscription, unsubscribe } = subscribeWorkerStalledEvents({
      embedded: this.embedded,
      queueKey: this.queueKey,
      connection: this.opts.connection,
      onStalled: (id) => this.emit('stalled', id, 'active'),
      onError: (error) => {
        if (this.listenerCount('error') > 0) this.emit('error', error);
      },
      clearSubscription: (sub) => {
        if (this.stalledSubscription === sub) this.stalledSubscription = null;
      },
    });
    this.stalledSubscription = subscription;
    this.stalledUnsubscribe = unsubscribe;
  }

  pause(): void {
    if (!this.running) return;
    this.running = false;
    this.paused = true;
    this.clearPollTimer();
    this.onPausePoolCleanup();
    this.ackBatcher.notifyCapacityChanged();
    safeEmitWorkerEvent(this, 'paused', 'paused-listener', '');
  }

  resume(): void {
    if (this.closed) return;
    const wasPaused = this.paused;
    this.paused = false;
    if (this.processor) this.run();
    if (wasPaused) safeEmitWorkerEvent(this, 'resumed', 'resumed-listener', '');
  }

  isRunning(): boolean {
    return this.running;
  }

  isPaused(): boolean {
    return this.paused && !this.closed;
  }

  isClosed(): boolean {
    return this.closed;
  }

  get concurrency(): number {
    return this.opts.concurrency;
  }

  /**
   * As on 2.9.10 (`Math.max(1, value)`): values below 1 and `null` are clamped to 1
   * (documented), a fraction rounds up (the gate is `active >= concurrency`), Infinity
   * removes the limit and a numeric string is that number. NaN (the gate would never
   * close) or another non-number throws.
   */
  set concurrency(value: number) {
    const coerced = coerceNumericString(value);
    const clamped =
      coerced === null || (typeof coerced === 'number' && coerced < 1)
        ? 1
        : resolveWorkerConcurrency(coerced, 'Worker.concurrency');
    const previous = this.opts.concurrency;
    (this.opts as { concurrency: number }).concurrency = clamped;
    this.ackBatcher.notifyCapacityChanged();
    this.poolLease?.setWorkerCap(clamped);
    if (clamped <= this.activeJobs) this.poolLease?.cancelWaitAndReleaseReserved();
    if (clamped > previous && this.running && !this._closing) this.poll();
  }

  get groupConcurrency(): number | undefined {
    return this.opts.group?.concurrency;
  }

  set groupConcurrency(value: number) {
    const { next, previous } = updateGroupConcurrency(this.opts.group, value);
    this.opts.group = next;
    if (value > previous && this.running && !this._closing) {
      this.groupConcurrencyVersion++;
      if (this.pendingPull === 0) this.poll();
    }
  }

  get closing(): Promise<void> | null {
    return this._closingPromise;
  }

  async waitUntilReady(): Promise<void> {
    if (this.embedded) return;
    if (this.tcpPool) assertTcpOk(await this.tcpPool.send({ cmd: 'Ping' }), 'Ping');
    if (this.stalledSubscription) await this.stalledSubscription.waitUntilReady();
  }

  /** Return aggregated TCP connection pool health, or null in embedded mode. */
  getHealth(): PoolHealth | null {
    return this.tcpPool ? this.tcpPool.getHealth() : null;
  }

  cancelJob(jobId: string, reason?: string): boolean {
    if (this.hasActiveDelivery(jobId)) {
      this.cancelledJobs.add(jobId);
      const message = reason ?? 'Job cancelled by worker';
      this.abortJob(jobId, message);
      this.emit('cancelled', { jobId, reason: message });
      return true;
    }
    return false;
  }

  cancelAllJobs(reason?: string): void {
    for (const jobId of this.activeDeliveryIds()) {
      this.cancelledJobs.add(jobId);
      const message = reason ?? 'All jobs cancelled';
      this.abortJob(jobId, message);
      this.emit('cancelled', { jobId, reason: message });
    }
  }

  isJobCancelled(jobId: string): boolean {
    return this.cancelledJobs.has(jobId);
  }

  getRateLimiterInfo() {
    return this.rateLimiter.getRateLimiterInfo();
  }

  /**
   * Block new starts for `expireTimeMs`. As on 2.9.10 (BullMQ v5), a value that is not
   * a positive finite number (0, negative, NaN, Infinity, `null`) does nothing, and a
   * numeric string is that number; any other non-number throws a TypeError. A wait
   * above the native timer limit parks the pull loop on a `safeTimeout` instead of
   * spinning.
   */
  rateLimit(expireTimeMs: number): void {
    const ms = coerceNumericString(expireTimeMs ?? 0);
    if (typeof ms !== 'number') assertDuration(ms, 'Worker.rateLimit: expireTimeMs');
    this.rateLimiter.rateLimit(ms as number);
    if (this.rateLimiter.isRateLimited()) {
      const wasWaiting = this.poolLease?.isWaiting() ?? false;
      this.poolLease?.cancelWaitAndReleaseReserved();
      if (wasWaiting && this.running && !this._closing) this.poll();
    }
    this.ackBatcher.notifyCapacityChanged();
  }

  isRateLimited(): boolean {
    return this.rateLimiter.isRateLimited();
  }

  rateLimitGroup(job: Job<T, unknown, N>, duration: number): Promise<void> {
    return executeWorkerRateLimitGroup({
      embedded: this.embedded,
      tcp: this.tcp,
      queueKey: this.queueKey,
      job,
      duration,
    });
  }

  trace<TReturn>(
    spanKind: SpanKind,
    operation: string,
    destination: string,
    callback: (span?: Span, dstPropagationMetadata?: string) => TReturn | Promise<TReturn>,
    srcPropagationMetadata?: string
  ): Promise<TReturn> {
    return telemetryTrace(
      this.opts.telemetry,
      spanKind,
      this.name,
      operation,
      destination,
      callback,
      srcPropagationMetadata
    );
  }

  async startStalledCheckTimer(): Promise<void> {
    // No-op for API compatibility; stall detection is automatic.
  }

  /**
   * BullMQ-compatible `delay(milliseconds?, abortController?)`. Omitted, `null`, 0 or a
   * negative value resolves at once (as on 2.9.10 and in BullMQ), and a numeric string
   * is that number; NaN, Infinity and another non-number reject. Any longer delay is honoured exactly. Aborting, or passing a
   * controller that is already aborted, rejects with `Delay aborted`.
   */
  async delay(milliseconds?: number, abortController?: AbortController): Promise<void> {
    return workerDelay(milliseconds, abortController);
  }

  protected onPausePoolCleanup(): void {
    this.poolLease?.cancelAndReleaseHeld();
  }
}
