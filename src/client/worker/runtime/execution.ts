import { hostname } from 'node:os';
import { processingTimeoutDelay } from '../../../domain/job/timeoutRule';
import { safeInterval, safeTimeout, type SafeTimer } from '../../../shared/timers';
import { isClientClosedError } from '../../tcp/errors';
import { getSharedManager } from '../../manager';
import { BatchExecution } from '../batchExecution';
import { processJob } from '../processor';
import { safeEmitWorkerError } from '../safeEmit';
import type { Processor } from '../../types';
import type { HeartbeatDeps } from '../workerHeartbeat';
import type { PullConfig } from '../workerPull';
import { WorkerPolling } from './polling';
import type { WorkerDelivery } from './state';

export class WorkerExecution<T = unknown, R = unknown> extends WorkerPolling<T, R> {
  private batchWaitDeadline: number | null = null;
  private batchFillPending = false;
  private registering = false;
  private workerHeartbeatInFlight = false;

  protected startJob(delivery: WorkerDelivery): boolean {
    const { job } = delivery;
    if (this.isActiveDelivery(delivery)) return true;
    if (this.groupLimiter && !this.groupLimiter.canProcess(job)) return false;

    if (this.opts.batch) return this.startBatch(delivery);
    if (!this.rateLimiter.tryAcquire()) return false;
    this.startDeliveries([delivery], this.processor);
    return true;
  }

  private startBatch(first: WorkerDelivery): boolean {
    const options = this.opts.batch;
    if (!options) return false;
    const maxBatchSize = Math.min(options.size, this.rateLimiter.getMaxLimit());
    const effectiveMinSize = Math.min(options.minSize, maxBatchSize);
    const deliveries = [first];
    const deferred: WorkerDelivery[] = [];
    const groupId = first.job.groupId;
    const batchGroupCounts = this.groupLimiter ? new Map<string, number>() : null;
    if (this.groupLimiter && batchGroupCounts) {
      const firstGroup = this.groupLimiter.getGroupValue(first.job);
      if (firstGroup !== null) batchGroupCounts.set(firstGroup, 1);
    }
    if (options.groupAffinity && this.batchAffinity === undefined) this.batchAffinity = groupId;
    while (deliveries.length < maxBatchSize) {
      const candidate = this.getBufferedJob();
      if (!candidate) break;
      if (options.groupAffinity && candidate.job.groupId !== groupId) {
        deferred.push(candidate);
        continue;
      }
      if (this.groupLimiter && batchGroupCounts) {
        const candidateGroup = this.groupLimiter.getGroupValue(candidate.job);
        if (candidateGroup !== null) {
          const used =
            this.groupLimiter.getGroupCount(candidateGroup) +
            (batchGroupCounts.get(candidateGroup) ?? 0);
          if (used >= this.groupLimiter.getMax()) {
            deferred.push(candidate);
            continue;
          }
          batchGroupCounts.set(candidateGroup, (batchGroupCounts.get(candidateGroup) ?? 0) + 1);
        }
      }
      deliveries.push(candidate);
    }
    for (let index = deferred.length - 1; index >= 0; index--) this.requeueItem(deferred[index]);

    const now = Date.now();
    const ignoresMinimum = !options.groupAffinity && deliveries.some(({ job }) => job.groupId);
    if (deliveries.length < effectiveMinSize && !ignoresMinimum) {
      if (options.timeout > 0) this.batchWaitDeadline ??= now + options.timeout;
      if (this.batchWaitDeadline === null || now < this.batchWaitDeadline) {
        for (let index = deliveries.length - 1; index >= 0; index--) {
          this.requeueItem(deliveries[index]);
        }
        const retryDelay =
          this.batchWaitDeadline === null ? 10 : Math.min(10, this.batchWaitDeadline - now);
        this.fillPendingBatch(retryDelay);
        return true;
      }
    }
    if (!this.rateLimiter.tryAcquire(deliveries.length)) {
      this.rateLimitWaitSlots = deliveries.length;
      for (let index = deliveries.length - 1; index >= 1; index--) {
        this.requeueItem(deliveries[index]);
      }
      return false;
    }
    this.batchWaitDeadline = null;
    this.batchAffinity = undefined;
    const batch = new BatchExecution(this.processor, deliveries.length);
    this.startDeliveries(deliveries, batch);
    return true;
  }

  private fillPendingBatch(retryDelay: number): void {
    if (this.batchFillPending) return;
    this.batchFillPending = true;
    let failed = false;
    void this.doPullBatch()
      .then(() => {
        this.consecutiveErrors = 0;
      })
      .catch((error) => {
        failed = true;
        if (!this._closing && !this.closed) this.handlePullError(error);
      })
      .finally(() => {
        this.batchFillPending = false;
        // After a failed refill the pull-error backoff poll retries; re-running on the
        // short refill timer would bypass it and retry every 10 ms.
        if (!failed) safeTimeout(() => this.scheduleProcessing(), retryDelay);
      });
  }

  private runDelivery(
    delivery: WorkerDelivery,
    processor: Processor<T, R>
  ): { jobId: string; controller: AbortController; timer: SafeTimer | null; done: Promise<void> } {
    const jobId = String(delivery.job.id);
    const controller = this.createAbortController(jobId);
    let timedOut = false;
    // Abort (and abandon the outcome) only on a deadline the broker enforces too.
    const timeoutMs = processingTimeoutDelay(delivery.job);
    const timer =
      timeoutMs !== null
        ? safeTimeout(() => {
            timedOut = true;
            controller.abort(new Error(`Job ${jobId} timed out after ${delivery.job.timeout}ms`));
          }, timeoutMs)
        : null;
    const done = processJob(delivery.job, {
      name: this.queueKey,
      processor,
      embedded: this.embedded,
      tcp: this.tcp,
      ackBatcher: this.ackBatcher,
      emitter: this,
      token: this.opts.useLocks ? delivery.token : undefined,
      removeOnComplete: this.opts.removeOnComplete === true ? true : undefined,
      removeOnFail: this.opts.removeOnFail === true ? true : undefined,
      onAckQueued: () => this.queueAckCandidate(delivery),
      onAckUnavailable: () => this.retireAckCandidate(delivery),
      shouldAbandonOutcome: () => timedOut || this._forceClose || !this.isCurrentDelivery(delivery),
      abortController: controller,
      onOutcome: (ok) => {
        if (ok) this.processedCount++;
        else this.failedCount++;
      },
    }).finally(() => this.retireAckCandidate(delivery));
    return { jobId, controller, timer, done };
  }

  private startDeliveries(
    deliveries: WorkerDelivery[],
    processor: Processor<T, R> | BatchExecution<T, R>
  ): void {
    this.activeJobs++;
    if (deliveries.length === 1 && !(processor instanceof BatchExecution)) {
      const delivery = deliveries[0];
      this.beginDelivery(delivery);
      const run = this.runDelivery(delivery, processor);
      const onSettled = () => {
        run.timer?.clear();
        this.releaseAbortController(run.jobId, run.controller);
        this.activeJobs--;
        this.finishDelivery(delivery);
        if (this.running && !this._closing) this.scheduleProcessing();
      };
      void run.done.then(onSettled, onSettled);
      return;
    }

    for (const delivery of deliveries) this.beginDelivery(delivery);
    const runs = deliveries.map((delivery, index) =>
      this.runDelivery(
        delivery,
        processor instanceof BatchExecution ? processor.handler(index) : processor
      )
    );
    void Promise.allSettled(runs.map((r) => r.done)).then(() => {
      for (const r of runs) {
        r.timer?.clear();
        this.releaseAbortController(r.jobId, r.controller);
      }
      this.activeJobs--;
      for (const delivery of deliveries) this.finishDelivery(delivery);
      if (this.running && !this._closing) this.scheduleProcessing();
    });
  }

  protected registerWithServer(): void {
    if (!this.tcp || this.registered || this.registering) return;
    this.registering = true;
    void this.tcp
      .send({
        cmd: 'RegisterWorker',
        name: this.queueKey,
        queues: [this.queueKey],
        concurrency: this.opts.concurrency,
        workerId: this.workerId,
        hostname: hostname(),
        pid: process.pid,
        startedAt: this.startedAt,
      })
      .then((response) => {
        if (response.ok !== true) {
          throw new Error(
            typeof response.error === 'string' ? response.error : 'RegisterWorker failed'
          );
        }
        if (!this.closed && !this._closing) this.registered = true;
      })
      .catch((errorValue: unknown) => {
        if (this.isOwnCloseRejection(errorValue)) return;
        const error = errorValue instanceof Error ? errorValue : new Error(String(errorValue));
        safeEmitWorkerError(this, Object.assign(error, { context: 'worker-register' }));
      })
      .finally(() => {
        this.registering = false;
      });
  }

  protected startWorkerHeartbeat(): void {
    if (this.workerHeartbeatTimer) return;
    this.workerHeartbeatTimer = safeInterval(() => {
      if (!this.registered) return;
      if (this.embedded) {
        getSharedManager().workerManager.heartbeat(this.workerId, {
          activeJobs: this.activeJobs,
          processed: this.processedCount,
          failed: this.failedCount,
        });
        return;
      }
      if (!this.tcp || this.workerHeartbeatInFlight) return;
      this.workerHeartbeatInFlight = true;
      void this.tcp
        .send({
          cmd: 'Heartbeat',
          id: this.workerId,
          activeJobs: this.activeJobs,
          processed: this.processedCount,
          failed: this.failedCount,
        })
        .catch((errorValue: unknown) => {
          if (this.isOwnCloseRejection(errorValue)) return;
          const error = errorValue instanceof Error ? errorValue : new Error(String(errorValue));
          safeEmitWorkerError(this, Object.assign(error, { context: 'worker-heartbeat' }));
        })
        .finally(() => {
          this.workerHeartbeatInFlight = false;
        });
    }, this.opts.heartbeatInterval);
  }

  /**
   * A heartbeat or RegisterWorker still in flight when close() ends the Worker's own
   * pool rejects with ClientClosedError. Once close() has started, such a rejection is
   * not an `error`:
   * the caller asked for that shutdown (without a listener it was an unhandled
   * error). Any other failure, or a ClientClosedError while running, still is.
   */
  protected isOwnCloseRejection(error: unknown): boolean {
    return (this._closing || this.closed) && isClientClosedError(error);
  }

  protected getHeartbeatDeps(): HeartbeatDeps {
    return {
      pulledJobIds: this.pulledJobIds,
      jobTokens: this.jobTokens,
      tcp: this.tcp,
      useLocks: this.opts.useLocks,
      emitter: this,
      isExpectedFailure: (error) => this.isOwnCloseRejection(error),
    };
  }

  protected getPullConfig(): PullConfig {
    const group =
      this.opts.batch?.groupAffinity && this.batchAffinity !== undefined
        ? { ...this.opts.group, affinity: this.batchAffinity }
        : this.opts.group;
    return {
      name: this.queueKey,
      workerId: this.workerId,
      useLocks: this.opts.useLocks,
      pollTimeout: this.opts.pollTimeout,
      lockDuration: this.opts.lockDuration,
      group,
      pullFilter: this.opts.pullFilter,
    };
  }
}
