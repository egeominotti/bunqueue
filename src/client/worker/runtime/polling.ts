import { safeTimeout } from '../../../shared/timers';
import { WORKER_CONSTANTS } from '../constants';
import { isQuietPullFailure } from '../pullFailureLog';
import { acquirePullLeasePlan, bindScalarPoolLeases, releasePoolLeases } from '../poolLease';
import { pullEmbedded, pullTcp, type PullConfig } from '../workerPull';
import { resolvePullBatchBudget } from './batchAssembly';
import { WorkerBuffer } from './buffer';
import type { WorkerDelivery } from './state';
import { computeRateLimitPollDelay } from './v6Options';

/**
 * Transient pull refusal (`isQuietPullFailure`: rate limit, lock timeout, redacted internal error)
 * retries on empty-pull cadence without failure backoff and skips emitting `drained`.
 */
type PullResult =
  'pulled' | 'empty' | 'refused' | 'refresh' | 'pool-wait' | 'rate-limited' | 'deferred';

export abstract class WorkerPolling<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends WorkerBuffer<T, R, N> {
  protected rateLimitWaitSlots = 1;

  protected poll(): void {
    this.clearPollTimer();
    if (!this.running || this._closing) return;

    if (this.activeJobs >= this.opts.concurrency) {
      this.schedulePoll(10);
      return;
    }

    if (!this.rateLimiter.canProcessWithinLimit()) {
      this.scheduleRateLimitPoll();
      return;
    }

    void this.tryProcess();
  }

  protected scheduleProcessing(): void {
    if (!this.running || this._closing || this.processingScheduled) return;
    this.processingScheduled = true;
    setImmediate(() => {
      this.processingScheduled = false;
      void this.tryProcess();
    });
  }

  protected async tryProcess(): Promise<void> {
    if (!this.running || this._closing) {
      this.poolLease?.releaseReserved();
      return;
    }

    let refused = false;
    try {
      let item = this.getNextEligibleJob();
      if (item && !this.opts.batch) this.poolLease?.releaseReserved();
      if (!item) {
        if (!this.rateLimiter.canProcessWithinLimit()) {
          this.poolLease?.releaseReserved();
          this.scheduleRateLimitPoll();
          return;
        }
        const result = await this.doPullBatch();
        if (!this.running || this._closing || result === 'pool-wait') return;
        if (result === 'rate-limited') return this.scheduleRateLimitPoll();
        if (result === 'deferred') return this.schedulePoll(10);
        if (result === 'refresh') return this.scheduleProcessing();
        refused = result === 'refused';
        // A pull the broker answered, even with no job, ends a failure streak; otherwise
        // occasional refusals between empty polls would escalate the backoff to 30 s.
        this.consecutiveErrors = 0;
        if (result === 'pulled') item = this.getNextEligibleJob();
      }

      if (item) {
        if (this.activeJobs >= this.opts.concurrency) {
          this.poolLease?.releaseReserved();
          this.requeueItem(item);
          this.schedulePoll(10);
          return;
        }
        // Drain ready buffered jobs up to concurrency in one tick instead of
        // paying one setImmediate event-loop turn per buffered job.
        while (this.running && !this._closing && this.activeJobs < this.opts.concurrency) {
          if (!item) {
            item = this.getNextEligibleJob();
            if (!item) break;
          }
          this.rateLimitWaitSlots = 1;
          const beforeActive = this.activeJobs;
          if (!this.startJob(item)) {
            this.poolLease?.releaseReserved();
            this.requeueItem(item);
            this.scheduleRateLimitPoll();
            return;
          }
          this.poolLease?.releaseReserved();
          item = null;
          // Native batch mode may hold items while refilling to minSize.
          if (this.activeJobs === beforeActive) {
            if (this.opts.batch) return;
            continue;
          }
        }
        if (this.activeJobs >= this.opts.concurrency) {
          this.schedulePoll(10);
        } else if (this.running && !this._closing) {
          this.scheduleProcessing();
        }
      } else {
        const hasBuffered = this.pendingJobsHead < this.pendingJobs.length;
        if (hasBuffered && this.groupLimiter) {
          this.schedulePoll(10);
          return;
        }
        const now = performance.now();
        if (!refused && this.pendingPull === 0 && now - this.lastDrainedEmit > 1000) {
          this.lastDrainedEmit = now;
          this.emit('drained');
        }
        const waitTime = !this.poolLease && this.opts.pollTimeout > 0 ? 10 : this.opts.drainDelay;
        this.schedulePoll(waitTime);
      }
    } catch (error) {
      if (!this.running) return;
      this.handlePullError(error);
    }
  }

  protected async doPullBatch(): Promise<PullResult> {
    if (!this.running || this._closing) {
      this.poolLease?.releaseReserved();
      return 'empty';
    }
    const budget = resolvePullBatchBudget({
      batch: this.opts.batch,
      concurrency: this.opts.concurrency,
      batchSize: this.opts.batchSize,
      batchAffinity: this.batchAffinity,
      groupLimiter: this.groupLimiter,
      hasBuffered: this.pendingJobsHead < this.pendingJobs.length,
      activeJobs: this.activeJobs,
      pulledCount: this.pulledJobIds.size,
      rateMax: this.rateLimiter.getMaxLimit(),
      availableRateSlots: this.rateLimiter.getAvailableSlots(),
      pendingPull: this.pendingPull,
    });
    if (budget.kind !== 'proceed') {
      this.poolLease?.releaseReserved();
      if (budget.kind === 'rate-limited') this.rateLimitWaitSlots = budget.waitSlots;
      return budget.kind;
    }
    const { batchSize } = budget;

    const leasePlan = acquirePullLeasePlan(
      this.poolLease,
      this.opts.batch !== undefined,
      batchSize,
      this.opts.concurrency
    );
    if (leasePlan === 'deferred') return 'deferred';
    if (!leasePlan) {
      this.registerPoolWaiter();
      return 'pool-wait';
    }
    const { pullCount, scalarLeases } = leasePlan;

    const groupVersion = this.groupConcurrencyVersion;
    const config = this.getPullConfig();
    this.pendingPull += pullCount;
    let idleAfterPull = false;
    try {
      const items = this.embedded
        ? await pullEmbedded(config, pullCount)
        : await pullTcp(config, this.tcp as NonNullable<typeof this.tcp>, pullCount, this._closing);
      if (items.length === 0) {
        idleAfterPull = true;
        return this.groupConcurrencyVersion !== groupVersion ? 'refresh' : 'empty';
      }
      // Record broker ownership before releasing the pull reservation.
      const markBroker =
        config.group?.batch !== undefined && pullCount >= config.group.batch.minSize;
      const tracked = items.map((item) => {
        const delivery = this.trackDelivery(item);
        if (markBroker && delivery.job.groupId !== null) delivery.brokerBatch = true;
        return delivery;
      });
      const { bound: deliveries, excess } = scalarLeases
        ? bindScalarPoolLeases(tracked, scalarLeases)
        : { bound: tracked, excess: [] };
      if (excess.length > 0) await this.releaseUnstartedJobs(excess);
      if (this._closing || this.closed || (this.poolLease !== null && !this.running)) {
        idleAfterPull = true;
        await this.releaseUnstartedJobs(deliveries);
        return 'empty';
      }
      if (leasePlan.freshBatchLease) {
        this.poolLease!.holdBatchLease(leasePlan.freshBatchLease);
        leasePlan.freshBatchLease = null;
      }
      this.bufferPulledJobs(deliveries);
      return 'pulled';
    } catch (error) {
      idleAfterPull = true;
      if (isQuietPullFailure(error)) return 'refused';
      throw error;
    } finally {
      if (scalarLeases) releasePoolLeases(scalarLeases);
      if (leasePlan.freshBatchLease) leasePlan.freshBatchLease();
      this.pendingPull -= pullCount;
      if (idleAfterPull) this.poolLease?.markIdle();
    }
  }

  protected override onPoolPeerIdle(): void {
    if (!this.running || this._closing || this.closed || this.activeJobs >= this.opts.concurrency) {
      return;
    }
    this.clearPollTimer();
    this.scheduleProcessing();
  }

  protected registerPoolWaiter(): void {
    this.poolLease?.ensureWaiter(
      () =>
        this.running &&
        !this._closing &&
        !this.closed &&
        this.activeJobs < this.opts.concurrency &&
        this.rateLimiter.canProcessWithinLimit(),
      () => {
        this.clearPollTimer();
        void this.tryProcess();
      },
      () => {
        if (!this.running || this._closing || this.closed) return;
        if (this.activeJobs >= this.opts.concurrency) this.schedulePoll(10);
        else if (!this.rateLimiter.canProcessWithinLimit()) this.scheduleRateLimitPoll();
      }
    );
  }

  private scheduleRateLimitPoll(): void {
    this.poolLease?.markIdle();
    const waitTime = this.rateLimiter.getTimeUntilNextSlot(this.rateLimitWaitSlots);
    this.rateLimitWaitSlots = 1;
    this.schedulePoll(computeRateLimitPollDelay(waitTime, this.opts.maximumRateLimitDelay));
  }

  private schedulePoll(delay: number): void {
    if (!this.running || this._closing || this.closed) return;
    const deadline = performance.now() + delay;
    if (this.pollTimer !== null && this.pollDeadline !== null && this.pollDeadline <= deadline) {
      return;
    }
    this.clearPollTimer();

    const timer = safeTimeout(() => {
      if (this.pollTimer !== timer) return;
      this.pollTimer = null;
      this.pollDeadline = null;
      this.poll();
    }, delay);
    this.pollTimer = timer;
    this.pollDeadline = deadline;
  }

  /**
   * A failed pull: a thrown transport error or a permanent broker refusal (a transient
   * one never gets here: `doPullBatch` returns 'refused' without a job). Retry after
   * 100 ms doubling to 30 s, then report it with `context: 'pull'` (`reportPullFailure`,
   * `PullFailureLog`): as `error` to an attached listener (one that throws is logged);
   * without one, a permanent failure is logged at most once a minute and a transient
   * thrown error (a timeout, a lost connection) stays quiet. No unheard `error` is
   * emitted, so a refusal never crashes the process, and the retry is armed first.
   */
  protected handlePullError(errorValue: unknown): void {
    this.consecutiveErrors++;
    const error = errorValue instanceof Error ? errorValue : new Error(String(errorValue));
    const backoffMs = Math.min(
      WORKER_CONSTANTS.BASE_BACKOFF_MS * Math.pow(2, this.consecutiveErrors - 1),
      WORKER_CONSTANTS.MAX_BACKOFF_MS
    );
    this.schedulePoll(backoffMs);
    this.reportPullFailure(
      Object.assign(error, {
        queue: this.name,
        consecutiveErrors: this.consecutiveErrors,
        context: 'pull',
      })
    );
  }

  protected abstract startJob(delivery: WorkerDelivery): boolean;
  protected abstract getPullConfig(): PullConfig;
}
