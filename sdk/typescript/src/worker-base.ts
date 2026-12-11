/** WorkerBase: lifecycle state, cancellation and command dispatch for Worker. */

import { AsyncLocalStorage } from 'node:async_hooks';
import { EventEmitter } from 'node:events';
import type { Connection } from './connection.js';
import type { Command, Response } from './connection-types.js';
import { ConnectionClosedError } from './errors.js';
import type { KeepJobsPolicy } from './keep-jobs.js';
import type { SafeTimer } from './timing.js';
import { type ResolvedWorkerOptions, resolveWorkerOptions } from './validation.js';
import { emitWorkerError, emitWorkerEvent, waitOrStop } from './worker-heartbeat.js';
import {
  createWorkerConnection,
  createWorkerId,
  dispatchWorkerCall,
  terminalOutcomeWasApplied,
} from './worker-retry.js';
import {
  drainWorkerShutdown,
  hasCancelledDelivery,
  markAllCancelled,
  markJobCancelled,
  ReadyGate,
  waitForPeerDeliveries,
} from './worker-slot-signal.js';
import type {
  ActiveDelivery,
  BackoffStrategy,
  WorkerEventMap,
  WorkerGroupOptions,
  WorkerOptions,
} from './worker-types.js';

export class WorkerBase<T = unknown, R = unknown> extends EventEmitter {
  readonly queue: string;
  readonly concurrency: number;
  readonly batchSize: number;
  readonly pollTimeoutMs: number;
  readonly lockTtlMs: number;
  readonly heartbeatIntervalS: number;
  readonly group: WorkerGroupOptions | undefined;
  readonly minWaitMs: number;
  readonly minWaiting: number;
  readonly tags: readonly string[] | undefined;
  readonly removeOnComplete: KeepJobsPolicy | undefined;
  readonly removeOnFail: KeepJobsPolicy | undefined;
  readonly backoffStrategy: BackoffStrategy | undefined;
  readonly workerId: string;
  readonly name: string;
  readonly customName: string | undefined;
  readonly connection: Connection;

  /** Unique per-delivery records (NOT keyed by jobId, so redeliveries never collide). */
  protected readonly activeDeliveries = new Set<ActiveDelivery>();
  protected readonly deliveryScope = new AsyncLocalStorage<ActiveDelivery>();
  protected releasingPulls = 0;
  protected stopped = false;
  protected paused = false;
  protected closedFlag = false;
  protected heartbeatsStopped = false;
  protected running = false;
  protected wasBusy = false;
  protected processed = 0;
  protected failedCount = 0;
  protected readonly readyGate = new ReadyGate();
  protected loopPromise: Promise<void> | null = null;
  protected heartbeatTimer: SafeTimer | null = null;
  protected readonly ackBatchOptions: ResolvedWorkerOptions['ackBatch'];
  protected registeredGeneration = -1;
  protected registeredOnConnected = false;
  protected needsReregister = false;
  protected closingPromise: Promise<void> | null = null;
  protected forceCloseRequested = false;
  protected stopController = new AbortController();
  protected forceCloseController = new AbortController();

  constructor(queue: string, opts: WorkerOptions = {}) {
    super();
    const resolved = resolveWorkerOptions(opts);
    this.queue = queue;
    this.concurrency = resolved.concurrency;
    this.batchSize = resolved.batchSize;
    this.pollTimeoutMs = resolved.pollTimeoutMs;
    this.lockTtlMs = resolved.lockTtlMs;
    this.heartbeatIntervalS = resolved.heartbeatIntervalS;
    this.group = resolved.group;
    this.minWaitMs = resolved.minWaitMs;
    this.minWaiting = resolved.minWaiting;
    this.tags = resolved.tags;
    this.removeOnComplete = resolved.removeOnComplete;
    this.removeOnFail = resolved.removeOnFail;
    this.backoffStrategy = resolved.backoffStrategy;
    this.ackBatchOptions = resolved.ackBatch;
    this.workerId = createWorkerId();
    this.customName = resolved.name;
    this.name = resolved.name ?? this.workerId;
    this.connection = createWorkerConnection(opts);
  }

  get id(): string {
    return this.workerId;
  }
  pause(): void {
    if (this.closedFlag || this.paused) return;
    this.paused = true;
    this.safeEmit('paused');
  }
  resume(): void {
    if (this.closedFlag || !this.paused) return;
    this.paused = false;
    this.safeEmit('resumed');
  }
  isRunning(): boolean {
    return this.running && !this.closedFlag;
  }
  isPaused(): boolean {
    return this.paused;
  }
  isClosed(): boolean {
    return this.closedFlag;
  }
  async waitUntilReady(): Promise<void> {
    await this.readyGate.promise;
  }

  override on<E extends keyof WorkerEventMap<T, R>>(e: E, l: WorkerEventMap<T, R>[E]): this;
  override on(event: string | symbol, listener: (...args: unknown[]) => void): this;
  override on(event: string | symbol, listener: (...args: never[]) => void): this {
    if (event === 'ready' && this.readyGate.isReady) {
      (listener as () => void)();
      return this;
    }
    return super.on(event, listener as (...args: unknown[]) => void);
  }

  override once<E extends keyof WorkerEventMap<T, R>>(e: E, l: WorkerEventMap<T, R>[E]): this;
  override once(event: string | symbol, listener: (...args: unknown[]) => void): this;
  override once(event: string | symbol, listener: (...args: never[]) => void): this {
    if (event === 'ready' && this.readyGate.isReady) {
      (listener as () => void)();
      return this;
    }
    return super.once(event, listener as (...args: unknown[]) => void);
  }

  override off<E extends keyof WorkerEventMap<T, R>>(e: E, l: WorkerEventMap<T, R>[E]): this;
  override off(event: string | symbol, listener: (...args: unknown[]) => void): this;
  override off(event: string | symbol, listener: (...args: never[]) => void): this {
    return super.off(event, listener as (...args: unknown[]) => void);
  }

  /** Cooperative cancel of locally active deliveries matching `jobId`. */
  cancelJob(jobId: string, reason?: string): boolean {
    const matched = markJobCancelled(this.activeDeliveries, jobId);
    if (matched) this.safeEmit('cancelled', { jobId, reason: reason ?? 'Job cancelled by worker' });
    return matched;
  }

  cancelAllJobs(reason?: string): void {
    for (const jobId of markAllCancelled(this.activeDeliveries)) {
      this.safeEmit('cancelled', { jobId, reason: reason ?? 'All jobs cancelled' });
    }
  }

  isJobCancelled(jobId: string): boolean {
    return hasCancelledDelivery(this.activeDeliveries, jobId);
  }

  /** Idempotent shutdown; escalates on close(true) and avoids self-close deadlocks. */
  close(force = false): Promise<void> {
    if (this.closedFlag) return Promise.resolve();
    if (force && !this.forceCloseRequested) {
      this.forceCloseRequested = true;
      this.stopped = true;
      this.stopController.abort();
      this.forceCloseController.abort();
      this.clearHeartbeat();
      this.onStopRequested();
      this.connection.close();
    }
    this.closingPromise ??= this.performClose();
    const self = !force ? this.deliveryScope.getStore() : undefined;
    if (self && this.activeDeliveries.has(self)) {
      self.selfClosing = true;
      void this.closingPromise.catch(() => {});
      return waitForPeerDeliveries(this.activeDeliveries, () => this.forceCloseRequested);
    }
    return this.closingPromise;
  }

  private async performClose(): Promise<void> {
    this.stopped = true;
    this.safeEmit('closing', 'closing queue');
    this.stopController.abort();
    this.onStopRequested();
    await drainWorkerShutdown({
      deliveries: this.activeDeliveries,
      flushAckBatcher: (waitAll) => this.flushAckBatcher(waitAll),
      clearHeartbeat: () => this.clearHeartbeat(),
      shouldUnregister: () => this.registeredGeneration >= 0 && this.connection.isConnected,
      unregister: () => this.safeCall({ cmd: 'UnregisterWorker', workerId: this.workerId }),
      hasReleasingPulls: () => this.releasingPulls > 0,
      isForceClosed: () => this.forceCloseRequested,
    });
    this.connection.close();
    if (this.loopPromise) await this.loopPromise;
    this.closedFlag = true;
    this.running = false;
    this.readyGate.failIfPending(new ConnectionClosedError('worker closed before ready'));
    this.safeEmit('closed');
  }

  protected clearHeartbeat(): void {
    this.heartbeatsStopped = true;
    this.heartbeatTimer?.clear();
    this.heartbeatTimer = null;
  }
  protected sleepOrStop(ms: number): Promise<void> {
    return waitOrStop(this.stopped, this.stopController.signal, ms);
  }
  protected emitError(err: unknown): void {
    emitWorkerError(this, err);
  }
  protected safeEmit(event: string, ...args: unknown[]): void {
    emitWorkerEvent(this, event, args);
  }
  protected safeCall(
    command: Command,
    outcome: (response: Response) => boolean = () => true,
    retry = false,
    onError?: (err: unknown) => void
  ): Promise<boolean> {
    return dispatchWorkerCall(this.connection, command, outcome, {
      retry,
      isAborted: () => this.forceCloseRequested,
      signal: this.forceCloseController.signal,
      onError: (err) => {
        onError?.(err);
        this.emitError(err);
      },
    });
  }
  protected settleCall(command: Command): Promise<boolean> {
    return this.safeCall(command, (r) => terminalOutcomeWasApplied(r.data), true);
  }
  protected onStopRequested(): void {}
  protected async flushAckBatcher(_waitAll: boolean): Promise<void> {}
}
