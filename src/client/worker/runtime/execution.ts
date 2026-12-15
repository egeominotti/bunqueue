import { safeHostname } from '../../../shared/hostname';
import { processingTimeoutDelay } from '../../../domain/job/timeoutRule';
import { hasActiveKeepJobs } from '../../../domain/types/jobs/retention';
import { resolveJobWeight } from '../../../domain/types/jobWeight';
import { safeInterval, safeTimeout } from '../../../shared/timers';
import { isClientClosedError } from '../../tcp/errors';
import { assertTcpOk } from '../../flowJobTypes';
import { getSharedManager } from '../../manager';
import { BatchExecution } from '../batchExecution';
import type { AbortHandleLike } from '../lazyAbort';
import { processJob } from '../processor';
import { safeEmitWorkerError } from '../safeEmit';
import type { Processor } from '../../types';
import { settleHeartbeatOutcome, snapshotRenewableDeliveries } from '../heartbeatFence';
import type { HeartbeatDeps } from '../workerHeartbeat';
import type { PullConfig } from '../workerPull';
import { armDeliveryTimers } from '../workerTtl';
import { WorkerPolling } from './polling';
import { planBatchStart, resolvePullGroupOptions, resolvePullPollTimeout } from './batchAssembly';
import type { WorkerDelivery } from './state';

export class WorkerExecution<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends WorkerPolling<T, R, N> {
  private batchFillPending = false;
  private registering = false;
  private workerHeartbeatInFlight = false;

  protected startJob(delivery: WorkerDelivery): boolean {
    if (!this.processor) return false;
    const { job } = delivery;
    if (this.isActiveDelivery(delivery)) return true;
    if (this.groupLimiter && !this.groupLimiter.canProcess(job)) return false;

    if (this.opts.batch) return this.startBatch(delivery);
    const weight = resolveJobWeight(job);
    if (!this.rateLimiter.tryAcquire(weight)) {
      this.rateLimitWaitSlots = weight;
      return false;
    }
    this.startDeliveries([delivery], this.processor);
    return true;
  }

  private startBatch(first: WorkerDelivery): boolean {
    const options = this.opts.batch;
    if (!options || !this.processor) return false;
    const plan = planBatchStart({
      first,
      options,
      rateLimiter: this.rateLimiter,
      groupLimiter: this.groupLimiter,
      poolLease: this.poolLease,
      batchWaitDeadline: this.batchWaitDeadline,
      getBufferedJob: () => this.getBufferedJob(),
      requeueItem: (item) => this.requeueItem(item),
    });
    if (plan.kind === 'refill') {
      if (options.groupAffinity && this.batchAffinity === undefined) {
        this.batchAffinity = first.job.groupId;
      }
      this.batchWaitDeadline = plan.nextDeadline;
      this.fillPendingBatch(plan.retryDelay);
      return true;
    }
    if (plan.kind === 'pool-wait') {
      this.registerPoolWaiter();
      return true;
    }
    if (plan.kind === 'rate-limited') {
      this.rateLimitWaitSlots = plan.waitSlots;
      return false;
    }
    if (plan.batchRelease) plan.deliveries[0].poolRelease = plan.batchRelease;
    this.batchWaitDeadline = null;
    this.batchAffinity = undefined;
    const batch = new BatchExecution(
      this.processor,
      plan.deliveries.length,
      this.queueKey,
      this.opts.telemetry
    );
    this.startDeliveries(plan.deliveries, batch);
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
    processor: Processor<T, R, N>,
    isBatch = false
  ): { jobId: string; controller: AbortHandleLike; done: Promise<void> } {
    const jobId = String(delivery.job.id);
    const controller = this.createAbortController(jobId);
    const timers = armDeliveryTimers({
      job: delivery.job,
      timeoutMs: processingTimeoutDelay(delivery.job),
      workerTtl: this.opts.ttl,
      controller,
    });
    const done = processJob(delivery.job, {
      name: this.queueKey,
      processor,
      embedded: this.embedded,
      tcp: this.tcp,
      ackBatcher: this.ackBatcher,
      emitter: this,
      token: this.opts.useLocks ? delivery.token : undefined,
      removeOnComplete: hasActiveKeepJobs(this.opts.removeOnComplete)
        ? this.opts.removeOnComplete
        : undefined,
      removeOnFail: hasActiveKeepJobs(this.opts.removeOnFail) ? this.opts.removeOnFail : undefined,
      backoffStrategy: this.opts.settings?.backoffStrategy,
      onAckQueued: () => this.queueAckCandidate(delivery),
      onAckUnavailable: () => this.retireAckCandidate(delivery),
      shouldAbandonOutcome: () =>
        timers.isTimedOut() || this._forceClose || !this.isCurrentDelivery(delivery),
      getTtlError: timers.getTtlError,
      onProcessorSettled: timers.clearTtl,
      abortController: controller,
      telemetry: isBatch ? undefined : this.opts.telemetry,
      onOutcome: (ok) => {
        if (ok) this.processedCount++;
        else this.failedCount++;
      },
    }).finally(() => {
      timers.clear();
      this.retireAckCandidate(delivery);
    });
    return { jobId, controller, done };
  }

  private startDeliveries(
    deliveries: WorkerDelivery[],
    processor: Processor<T, R, N> | BatchExecution<T, R, N>
  ): void {
    this.activeJobs++;
    if (deliveries.length === 1 && !(processor instanceof BatchExecution)) {
      const delivery = deliveries[0];
      this.beginDelivery(delivery);
      const run = this.runDelivery(delivery, processor);
      const onSettled = () => {
        this.releaseAbortController(run.jobId, run.controller);
        this.activeJobs--;
        this.finishDelivery(delivery);
        if (this.running && !this._closing) this.scheduleProcessing();
      };
      void run.done.then(onSettled, onSettled);
      return;
    }

    for (const delivery of deliveries) this.beginDelivery(delivery);
    const isBatch = processor instanceof BatchExecution;
    const runs = deliveries.map((delivery, index) =>
      this.runDelivery(delivery, isBatch ? processor.handler(index) : processor, isBatch)
    );
    void Promise.allSettled(runs.map((r) => r.done)).then(() => {
      for (const r of runs) {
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
        name: this.workerName,
        queues: [this.queueKey],
        concurrency: this.opts.concurrency,
        workerId: this.workerId,
        hostname: safeHostname(),
        pid: process.pid,
        startedAt: this.startedAt,
      })
      .then((response) => {
        assertTcpOk(response, 'RegisterWorker');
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
        .then((response) => assertTcpOk(response, 'Heartbeat'))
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
      snapshotDeliveries: (ids) =>
        snapshotRenewableDeliveries(this.currentDeliveries, ids, this.opts.useLocks),
      settleOutcome: (entries, staleIds) =>
        settleHeartbeatOutcome(this.currentDeliveries, entries, staleIds),
    };
  }

  protected getPullConfig(): PullConfig {
    const group = resolvePullGroupOptions(
      this.opts.group,
      this.opts.batch,
      this.batchAffinity,
      this.groupLimiter,
      this.rateLimiter.getMaxLimit()
    );
    return {
      name: this.queueKey,
      workerId: this.workerId,
      workerName: this.workerName,
      useLocks: this.opts.useLocks,
      pollTimeout: resolvePullPollTimeout(
        this.poolLease,
        this.opts.pollTimeout,
        this.batchWaitDeadline
      ),
      lockDuration: this.opts.lockDuration,
      group,
      pullFilter: this.opts.pullFilter,
    };
  }
}
