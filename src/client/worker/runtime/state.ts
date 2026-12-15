import { EventEmitter } from 'node:events';
import type { Job as InternalJob } from '../../../domain/types/job';
import type { SafeTimer } from '../../../shared/timers';
import { resolvePrefixKey } from '../../jobPrefix';
import type { Processor, WorkerOptions } from '../../types';
import { getSharedManager } from '../../manager';
import type { TcpConnectionPool } from '../../tcpPool';
import { subscribePrimaryLifecycle } from '../../tcp/poolControl';
import { AckBatcher } from '../ackBatcher';
import { countImmediatelyStartableAckDeliveries } from '../ackFrontier';
import { FORCE_EMBEDDED, WORKER_CONSTANTS } from '../constants';
import { GroupConcurrencyLimiter } from '../groupConcurrency';
import { DeliveryAbortRegistry, type AbortHandleLike } from '../lazyAbort';
import { releaseHeldPoolLease, WorkerPoolLease, type PoolRelease } from '../poolLease';
import type { HeartbeatDeps } from '../workerHeartbeat';
import { WorkerRateLimiter } from '../workerRateLimiter';
import type { ExtendedWorkerOptions, TcpConnection, WorkerEventMap } from '../types';
import { createTcpPool, resolveWorkerOptions } from './options';
import { resolveWorkerProcessor } from '../sandboxProcessor';
import type { TcpEventSubscription } from '../../queue-events/tcpSubscription';

export interface PulledJob {
  job: InternalJob;
  token: string | null;
}

export interface WorkerDelivery extends PulledJob {
  generation: number;
  reservedGroup?: string | null;
  lockLost?: boolean;
  poolRelease?: PoolRelease | null;
  brokerBatch?: boolean;
}

export abstract class WorkerState<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends EventEmitter {
  readonly name: string;
  readonly workerName: string;
  protected readonly queueKey: string;
  readonly opts: ExtendedWorkerOptions;
  protected readonly processor: Processor<T, R, N> | null;
  protected readonly sandboxCleanup?: () => Promise<void>;
  protected readonly embedded: boolean;
  protected readonly tcp: TcpConnection | null;
  protected readonly tcpPool: TcpConnectionPool | null;
  protected readonly ackBatcher: AckBatcher;
  protected readonly rateLimiter: WorkerRateLimiter;
  protected readonly groupLimiter: GroupConcurrencyLimiter | null;
  protected readonly poolLease: WorkerPoolLease | null;

  protected running = false;
  protected paused = false;
  protected _closing = false;
  protected _forceClose = false;
  protected _closingPromise: Promise<void> | null = null;
  protected closed = false;
  protected activeJobs = 0;
  protected pollTimer: SafeTimer | null = null;
  protected pollDeadline: number | null = null;
  protected consecutiveErrors = 0;
  protected readonly pulledJobIds = new Set<string>();
  protected readonly jobTokens = new Map<string, string>();
  protected readonly cancelledJobs = new Set<string>();
  private readonly abortControllers = new DeliveryAbortRegistry();
  private deliverySequence = 0;
  protected readonly currentDeliveries = new Map<string, WorkerDelivery>();
  private readonly activeDeliveries = new Map<string, Set<number>>();
  private readonly unqueuedAckCandidates = new Set<number>();
  protected heartbeatTimer: SafeTimer | null = null;
  protected workerHeartbeatTimer: SafeTimer | null = null;
  protected processedCount = 0;
  protected failedCount = 0;
  protected readonly startedAt: number;
  protected registered = false;
  protected wantsRegistration = false;
  protected readonly workerId: string;
  protected pendingJobs: WorkerDelivery[] = [];
  protected pendingJobsHead = 0;
  protected processingScheduled = false;
  protected batchAffinity: string | null | undefined;
  protected batchWaitDeadline: number | null = null;
  protected pendingPull = 0;
  protected groupConcurrencyVersion = 0;
  protected lastDrainedEmit = Number.NEGATIVE_INFINITY;
  protected stalledUnsubscribe: (() => void) | null = null;
  protected stalledSubscription: TcpEventSubscription | null = null;
  protected primaryLifecycleUnsubscribe: (() => void) | null = null;
  get id(): string {
    return this.workerId;
  }
  on<K extends keyof WorkerEventMap<T, R, N>>(event: K, listener: WorkerEventMap<T, R, N>[K]): this;
  on(event: string, listener: (...args: any[]) => void): this;
  on(event: string, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }
  once<K extends keyof WorkerEventMap<T, R, N>>(
    event: K,
    listener: WorkerEventMap<T, R, N>[K]
  ): this;
  once(event: string, listener: (...args: any[]) => void): this;
  once(event: string, listener: (...args: any[]) => void): this {
    return super.once(event, listener);
  }
  off<K extends keyof WorkerEventMap<T, R, N>>(
    event: K,
    listener: WorkerEventMap<T, R, N>[K]
  ): this;
  off(event: string, listener: (...args: any[]) => void): this;
  off(event: string, listener: (...args: any[]) => void): this {
    return super.off(event, listener);
  }

  constructor(
    name: string,
    processor?: string | URL | null | Processor<T, R, N>,
    options?: WorkerOptions
  );
  constructor(name: string, processor: Processor<T, R, N>, options?: WorkerOptions);
  constructor(
    name: string,
    processor?: string | URL | null | Processor<T, R, N>,
    options: WorkerOptions = {}
  ) {
    super();
    this.name = name;
    this.queueKey = resolvePrefixKey(options) + name;
    this.embedded = options.embedded ?? FORCE_EMBEDDED;
    this.startedAt = Date.now();
    this.workerId = `worker-${this.queueKey}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
    this.opts = resolveWorkerOptions(options, this.embedded);
    const resolved = resolveWorkerProcessor(this.queueKey, processor, this.opts);
    this.processor = resolved.processor;
    this.sandboxCleanup = resolved.cleanup;
    this.workerName = this.opts.name ?? this.queueKey;
    const limiter = options.limiter?.groupKey ? null : (options.limiter ?? null);
    this.rateLimiter = new WorkerRateLimiter(limiter, this.opts.maximumRateLimitDelay);
    this.groupLimiter = GroupConcurrencyLimiter.fromOptions(options.limiter);
    this.poolLease =
      this.processor && this.opts.concurrencyPool
        ? new WorkerPoolLease(this.opts.concurrencyPool, this.opts.concurrency, () =>
            this.onPoolPeerIdle()
          )
        : null;
    this.ackBatcher = new AckBatcher({
      batchSize: this.opts.batchSize,
      interval: WORKER_CONSTANTS.DEFAULT_ACK_INTERVAL,
      embedded: this.embedded,
      maxBatchSize: this.embedded
        ? undefined
        : (pendingCount) => pendingCount + this.reachableUnqueuedAckCount(),
      onThresholdError: (error) => {
        if (this.listenerCount('error') === 0) return;
        this.emit('error', Object.assign(error, { context: 'ack-threshold' }));
      },
    });

    if (this.embedded) {
      getSharedManager(options.dataPath);
      this.tcp = null;
      this.tcpPool = null;
    } else {
      this.tcpPool = createTcpPool(options, this.opts.concurrency);
      this.tcp = this.tcpPool;
      this.ackBatcher.setTcp(this.tcp);
      this.primaryLifecycleUnsubscribe = subscribePrimaryLifecycle(this.tcpPool, {
        onConnected: () => this.onPrimaryConnectionState(true),
        onDisconnected: () => this.onPrimaryConnectionState(false),
      });
    }

    if (this.processor && this.opts.autorun) this.run();
  }

  protected trackDelivery(item: PulledJob): WorkerDelivery {
    const delivery = { ...item, generation: ++this.deliverySequence };
    const jobId = String(item.job.id);
    this.currentDeliveries.set(jobId, delivery);
    this.pulledJobIds.add(jobId);
    if (this.opts.useLocks && item.token) this.jobTokens.set(jobId, item.token);
    else this.jobTokens.delete(jobId);
    return delivery;
  }

  protected currentDelivery(jobId: string): WorkerDelivery | undefined {
    return this.currentDeliveries.get(jobId);
  }
  protected isCurrentDelivery(delivery: WorkerDelivery): boolean {
    return this.currentDeliveries.get(String(delivery.job.id))?.generation === delivery.generation;
  }
  protected isActiveDelivery(delivery: WorkerDelivery): boolean {
    return this.activeDeliveries.get(String(delivery.job.id))?.has(delivery.generation) ?? false;
  }
  protected beginDelivery(delivery: WorkerDelivery): void {
    const jobId = String(delivery.job.id);
    let generations = this.activeDeliveries.get(jobId);
    if (!generations) {
      generations = new Set();
      this.activeDeliveries.set(jobId, generations);
    }
    generations.add(delivery.generation);
    if (this.groupLimiter) delivery.reservedGroup = this.groupLimiter.reserve(delivery.job);
    if (!this.embedded) this.unqueuedAckCandidates.add(delivery.generation);
  }
  protected queueAckCandidate(delivery: WorkerDelivery): void {
    this.unqueuedAckCandidates.delete(delivery.generation);
  }
  protected retireAckCandidate(delivery: WorkerDelivery): void {
    if (this.unqueuedAckCandidates.delete(delivery.generation)) {
      this.ackBatcher.notifyCapacityChanged();
    }
  }

  protected finishDelivery(delivery: WorkerDelivery): void {
    const jobId = String(delivery.job.id);
    const generations = this.activeDeliveries.get(jobId);
    if (generations?.delete(delivery.generation) && this.groupLimiter) {
      this.groupLimiter.release(delivery.reservedGroup ?? null);
    }
    if (generations?.size === 0) this.activeDeliveries.delete(jobId);
    if (this.isCurrentDelivery(delivery)) {
      this.currentDeliveries.delete(jobId);
      this.pulledJobIds.delete(jobId);
      this.jobTokens.delete(jobId);
    }
    releaseHeldPoolLease(delivery);
    if (!this.activeDeliveries.has(jobId)) this.cancelledJobs.delete(jobId);
  }

  protected forgetDelivery(delivery: WorkerDelivery): void {
    releaseHeldPoolLease(delivery);
    if (!this.isCurrentDelivery(delivery)) return;
    const jobId = String(delivery.job.id);
    this.currentDeliveries.delete(jobId);
    this.pulledJobIds.delete(jobId);
    this.jobTokens.delete(jobId);
  }

  protected hasActiveDelivery(jobId: string): boolean {
    return this.activeDeliveries.has(jobId);
  }

  protected activeDeliveryIds(): IterableIterator<string> {
    return this.activeDeliveries.keys();
  }

  protected clearDeliveries(): void {
    for (const delivery of this.currentDeliveries.values()) releaseHeldPoolLease(delivery);
    this.poolLease?.releaseAllLive();
    this.currentDeliveries.clear();
    this.activeDeliveries.clear();
    this.unqueuedAckCandidates.clear();
    this.abortControllers.abortAll('Worker closed');
  }

  protected createAbortController(jobId: string): AbortHandleLike {
    return this.abortControllers.create(jobId);
  }
  protected releaseAbortController(jobId: string, controller: AbortHandleLike): void {
    this.abortControllers.release(jobId, controller);
  }
  protected abortJob(jobId: string, reason: string): boolean {
    return this.abortControllers.abortJob(jobId, reason);
  }

  protected clearPollTimer(): void {
    const timer = this.pollTimer;
    this.pollTimer = null;
    this.pollDeadline = null;
    timer?.clear();
  }

  private reachableUnqueuedAckCount(): number {
    return (
      this.unqueuedAckCandidates.size +
      countImmediatelyStartableAckDeliveries({
        activeExecutions: this.activeJobs,
        concurrency: this.opts.concurrency,
        running: this.running,
        closing: this._closing,
        nativeBatch: this.opts.batch !== undefined,
        rateSlots: this.rateLimiter.getAvailableSlots(),
        deliveries: this.pendingJobs,
        head: this.pendingJobsHead,
        isCurrent: (delivery) => this.isCurrentDelivery(delivery),
        groupLimiter: this.groupLimiter,
      })
    );
  }

  protected onPoolPeerIdle(): void {}
  abstract run(): void;
  protected abstract registerWithServer(): void;
  protected abstract onPrimaryConnectionState(connected: boolean): void;
  protected abstract getHeartbeatDeps(): HeartbeatDeps;
  protected abstract startWorkerHeartbeat(): void;
  protected abstract poll(): void;
}
