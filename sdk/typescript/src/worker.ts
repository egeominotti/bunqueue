/**
 * Worker: pulls jobs over TCP and runs a processor with bounded concurrency.
 *
 * All queue semantics (retry, backoff, DLQ, stall detection, priorities)
 * live in the bunqueue server — the worker pulls, heartbeats and acks/fails.
 * Lifecycle state and cooperative cancel live in WorkerBase.
 */

import { AckBatcher } from './ack-batcher.js';
import { Job } from './job.js';
import type { PulledJobsResponse } from './responses.js';
import { terminalOutcomeWasApplied } from './terminal-outcome.js';
import { WorkerBase } from './worker-base.js';
import {
  buildAckCommand,
  enqueueBatchedAck,
  invokeProcessor,
  needsWorkerRegistration,
  nextPollErrorBackoff,
  registerDeliveries,
  releasePulledJobs,
  startWorkerHeartbeat,
} from './worker-heartbeat.js';
import { SlotSignal } from './worker-slot-signal.js';
import {
  type ActiveDelivery,
  buildFailCommand,
  buildPullCommand,
  buildRegisterCommand,
  EMPTY_PULL_DELAY_MS,
  LONG_POLL_REPOLL_MS,
  type Processor,
  RECONNECT_BACKOFF_MS,
  type WorkerOptions,
} from './worker-types.js';

export class Worker<T = unknown, R = unknown> extends WorkerBase<T, R> {
  private readonly processor: Processor<T, R>;
  private readonly ackBatcher: AckBatcher | null;
  private readonly slotSignal = new SlotSignal();

  constructor(queue: string, processor: Processor<T, R>, opts: WorkerOptions = {}) {
    super(queue, opts);
    this.processor = processor;
    const ab = this.ackBatchOptions;
    this.ackBatcher = ab ? new AckBatcher(this.connection, ab.maxSize, ab.maxDelayMs) : null;
    if (opts.autorun !== false) this.run();
  }

  protected override onStopRequested(): void {
    if (this.forceCloseRequested) this.ackBatcher?.stop();
    this.slotSignal.notify();
  }

  protected override async flushAckBatcher(waitAll: boolean): Promise<void> {
    if (!this.ackBatcher) return;
    await (waitAll ? this.ackBatcher.flushAll() : this.ackBatcher.flush());
  }

  /** Start the pull loop (no-op if already running). */
  run(): void {
    if (this.running || this.closedFlag) return;
    this.running = true;
    this.loopPromise = this.loop().catch((err: unknown) => {
      if (!this.stopped) this.emitError(err);
    });
  }

  private async loop(): Promise<void> {
    let backoffIdx = 0;
    while (!this.stopped && this.registeredGeneration < 0) {
      if (await this.register()) {
        backoffIdx = 0;
        break;
      }
      if (this.stopped) return;
      await this.sleepOrStop(
        RECONNECT_BACKOFF_MS[Math.min(backoffIdx++, RECONNECT_BACKOFF_MS.length - 1)]
      );
    }
    if (this.stopped) return;
    this.startHeartbeat();

    while (!this.stopped) {
      if (this.paused) {
        await this.sleepOrStop(50);
        continue;
      }
      try {
        const idleMs = await this.pollOnce();
        backoffIdx = 0;
        if (idleMs > 0 && !this.stopped) await this.sleepOrStop(idleMs);
      } catch (err) {
        if (this.stopped) break;
        this.emitError(err);
        const backoff = nextPollErrorBackoff(err, backoffIdx);
        backoffIdx = backoff.nextIdx;
        if (backoff.needsReregister) this.needsReregister = true;
        await this.sleepOrStop(backoff.delayMs);
      }
    }
  }

  private async pollOnce(): Promise<number> {
    const free = this.concurrency - this.activeDeliveries.size;
    if (free <= 0) {
      await this.slotSignal.wait(20);
      return 0;
    }

    const mustRegister = needsWorkerRegistration({
      registeredGeneration: this.registeredGeneration,
      needsReregister: this.needsReregister,
      registeredOnConnected: this.registeredOnConnected,
      isConnected: this.connection.isConnected,
      generation: this.connection.generation,
    });
    if (mustRegister && !(await this.register())) return EMPTY_PULL_DELAY_MS;

    const response = await this.connection.call<PulledJobsResponse>(
      buildPullCommand(this, Math.min(free, this.batchSize)),
      this.pollTimeoutMs + 10_000
    );

    const jobs = response.jobs ?? [];
    const tokens = response.tokens ?? [];
    if (jobs.length === 0) {
      if (this.wasBusy && this.activeDeliveries.size === 0) {
        this.wasBusy = false;
        this.safeEmit('drained');
      }
      return this.pollTimeoutMs > 0 ? LONG_POLL_REPOLL_MS : EMPTY_PULL_DELAY_MS;
    }
    if (this.paused || this.stopped) {
      await releasePulledJobs(jobs, tokens, (cmd) => this.safeCall(cmd));
      return 0;
    }
    this.wasBusy = true;
    const deliveries = registerDeliveries(jobs, tokens, this.activeDeliveries);
    for (let i = 0; i < jobs.length; i++) void this.runJob(jobs[i], deliveries[i]);
    return 0;
  }

  private async runJob(raw: Record<string, unknown>, delivery: ActiveDelivery): Promise<void> {
    const job = new Job<T>(
      raw,
      this.connection,
      delivery.token,
      (j, p) => this.safeEmit('progress', j, p),
      () => {
        delivery.handledExternally = true;
      }
    );
    this.safeEmit('active', job);

    const outcome = await invokeProcessor(this.processor, job);
    if (delivery.handledExternally) {
      this.finishJob(delivery);
      return;
    }
    if (outcome.failed) {
      await this.settleFailure(job, delivery, outcome.error);
      return;
    }
    await this.settleSuccess(job, delivery, outcome.result);
  }

  private async settleSuccess(job: Job<T>, delivery: ActiveDelivery, result: R): Promise<void> {
    let handedToBatcher = false;
    try {
      if (this.ackBatcher) {
        handedToBatcher = true;
        enqueueBatchedAck(this.ackBatcher, job.id, delivery.token, result, this.stopped, (e, ok) =>
          this.onAckSettled(delivery, job, result, e, ok)
        );
        return;
      }
      const acked = await this.safeCall(buildAckCommand(job.id, delivery.token, result), (r) =>
        terminalOutcomeWasApplied(r.data)
      );
      this.onAckSettled(delivery, job, result, null, acked);
    } finally {
      if (!handedToBatcher && this.activeDeliveries.has(delivery)) this.finishJob(delivery);
    }
  }

  private onAckSettled(
    delivery: ActiveDelivery,
    job: Job<T>,
    result: R,
    err: unknown,
    applied = false
  ): void {
    this.finishJob(delivery);
    if (err) this.emitError(err);
    else if (applied) {
      this.processed += 1;
      this.safeEmit('completed', job, result);
    }
  }

  private async settleFailure(
    job: Job<T>,
    delivery: ActiveDelivery,
    processorError: unknown
  ): Promise<void> {
    try {
      const { error, command } = buildFailCommand(job.id, delivery.token, processorError);
      const failed = await this.safeCall(command, (r) => terminalOutcomeWasApplied(r.data));
      this.finishJob(delivery);
      if (failed) {
        this.failedCount += 1;
        this.safeEmit('failed', job, error);
      }
    } finally {
      if (this.activeDeliveries.has(delivery)) this.finishJob(delivery);
    }
  }

  private finishJob(delivery: ActiveDelivery): void {
    this.activeDeliveries.delete(delivery);
    this.slotSignal.notify();
  }

  private startHeartbeat(): void {
    this.heartbeatTimer = startWorkerHeartbeat(this.heartbeatIntervalS, {
      workerId: this.workerId,
      activeDeliveries: this.activeDeliveries,
      isStopped: () => this.stopped,
      getProcessed: () => this.processed,
      getFailed: () => this.failedCount,
      safeCall: (cmd) => this.safeCall(cmd),
    });
  }

  private async register(): Promise<boolean> {
    const ok = await this.safeCall(buildRegisterCommand(this));
    if (!ok) return false;
    this.registeredGeneration = this.connection.generation;
    this.registeredOnConnected = this.connection.isConnected;
    this.needsReregister = false;
    if (this.readyGate.markReady()) {
      this.safeEmit('ready');
      this.removeAllListeners('ready');
    }
    return true;
  }
}
