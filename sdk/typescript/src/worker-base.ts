/**
 * WorkerBase: lifecycle state, cooperative cancellation and safe command
 * dispatch shared by the Worker pull loop (worker.ts).
 */

import { randomBytes } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { hostname } from 'node:os';
import { Connection } from './connection.js';
import type { Response } from './connection-types.js';
import { ConnectionClosedError } from './errors.js';
import type { SafeTimer } from './timing.js';
import { type ResolvedWorkerOptions, resolveWorkerOptions } from './validation.js';
import {
  emitWorkerError,
  emitWorkerEvent,
  hasCancelledDelivery,
  markAllCancelled,
  markJobCancelled,
  waitOrStop,
} from './worker-heartbeat.js';
import { ReadyGate } from './worker-slot-signal.js';
import {
  type ActiveDelivery,
  sleep,
  type WorkerEventMap,
  type WorkerOptions,
} from './worker-types.js';

export class WorkerBase<T = unknown, R = unknown> extends EventEmitter {
  readonly queue: string;
  readonly concurrency: number;
  readonly batchSize: number;
  readonly pollTimeoutMs: number;
  readonly lockTtlMs: number;
  readonly heartbeatIntervalS: number;
  readonly workerId: string;
  readonly name: string;
  readonly connection: Connection;

  /** Unique per-delivery records (NOT keyed by jobId, so redeliveries never collide). */
  protected readonly activeDeliveries = new Set<ActiveDelivery>();
  protected stopped = false;
  protected paused = false;
  protected closedFlag = false;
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

  constructor(queue: string, opts: WorkerOptions = {}) {
    super();
    const resolved = resolveWorkerOptions(opts);
    this.queue = queue;
    this.concurrency = resolved.concurrency;
    this.batchSize = resolved.batchSize;
    this.pollTimeoutMs = resolved.pollTimeoutMs;
    this.lockTtlMs = resolved.lockTtlMs;
    this.heartbeatIntervalS = resolved.heartbeatIntervalS;
    this.ackBatchOptions = resolved.ackBatch;
    this.workerId = `ts-${hostname()}-${process.pid}-${randomBytes(4).toString('hex')}`;
    this.name = opts.name ?? this.workerId;
    this.connection = new Connection({
      host: opts.host,
      port: opts.port,
      socketPath: opts.socketPath,
      token: opts.token,
      tls: opts.tls,
      logger: opts.logger,
      onTelemetry: opts.onTelemetry,
    });
  }

  pause(): void {
    this.paused = true;
  }

  resume(): void {
    this.paused = false;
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

  override on<E extends keyof WorkerEventMap<T, R>>(
    event: E,
    listener: WorkerEventMap<T, R>[E]
  ): this;
  override on(event: string | symbol, listener: (...args: unknown[]) => void): this;
  override on(event: string | symbol, listener: (...args: never[]) => void): this {
    if (event === 'ready' && this.readyGate.isReady) {
      // 'ready' fires once per worker lifecycle: replay immediately without
      // attaching a dead listener to the emitter.
      (listener as () => void)();
      return this;
    }
    return super.on(event, listener as (...args: unknown[]) => void);
  }

  override once<E extends keyof WorkerEventMap<T, R>>(
    event: E,
    listener: WorkerEventMap<T, R>[E]
  ): this;
  override once(event: string | symbol, listener: (...args: unknown[]) => void): this;
  override once(event: string | symbol, listener: (...args: never[]) => void): this {
    if (event === 'ready' && this.readyGate.isReady) {
      (listener as () => void)();
      return this;
    }
    return super.once(event, listener as (...args: unknown[]) => void);
  }

  override off<E extends keyof WorkerEventMap<T, R>>(
    event: E,
    listener: WorkerEventMap<T, R>[E]
  ): this;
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

  /**
   * Idempotent shutdown. Concurrent callers share one promise; calling
   * `close(true)` while a graceful close is draining escalates immediately.
   */
  close(force = false): Promise<void> {
    if (this.closedFlag) return Promise.resolve();
    if (force && !this.forceCloseRequested) {
      this.forceCloseRequested = true;
      this.stopped = true;
      this.stopController.abort();
      this.clearHeartbeat();
      this.onStopRequested();
      this.connection.close();
    }
    if (this.closingPromise) return this.closingPromise;
    this.closingPromise = this.performClose();
    return this.closingPromise;
  }

  private async performClose(): Promise<void> {
    this.stopped = true;
    this.stopController.abort();
    this.onStopRequested();
    if (this.loopPromise) await this.loopPromise;
    while (!this.forceCloseRequested && this.activeDeliveries.size > 0) {
      await this.flushAckBatcher(false);
      if (!this.forceCloseRequested && this.activeDeliveries.size > 0) await sleep(10);
    }
    if (!this.forceCloseRequested) {
      await this.flushAckBatcher(true);
    }
    this.clearHeartbeat();
    if (!this.forceCloseRequested && this.registeredGeneration >= 0) {
      await this.safeCall({ cmd: 'UnregisterWorker', workerId: this.workerId });
    }
    this.connection.close();
    this.closedFlag = true;
    this.running = false;
    this.readyGate.failIfPending(new ConnectionClosedError('worker closed before ready'));
    this.safeEmit('closed');
  }

  protected clearHeartbeat(): void {
    if (this.heartbeatTimer) {
      this.heartbeatTimer.clear();
      this.heartbeatTimer = null;
    }
  }

  /** Sleep that resolves early when stop/close is requested. */
  protected sleepOrStop(ms: number): Promise<void> {
    return waitOrStop(this.stopped, this.stopController.signal, ms);
  }

  /** Safely emit an error only when listened, preventing uncaught EventEmitter throws. */
  protected emitError(err: unknown): void {
    emitWorkerError(this, err);
  }

  /** Emit a non-error event while isolating throwing user listeners. */
  protected safeEmit(event: string, ...args: unknown[]): void {
    emitWorkerEvent(this, event, args);
  }

  /** Dispatch a command and route failures to 'error'. */
  protected async safeCall(
    command: Record<string, unknown> & { cmd: string },
    outcome: (response: Response) => boolean = () => true
  ): Promise<boolean> {
    try {
      const response = await this.connection.call(command);
      return outcome(response);
    } catch (err) {
      this.emitError(err);
      return false;
    }
  }

  /** Hook called when shutdown starts to wake slot waits. */
  protected onStopRequested(): void {}

  /** Hook called during graceful close() to flush buffered/in-flight ACKs. */
  protected async flushAckBatcher(_waitAll: boolean): Promise<void> {}
}
