import { EventEmitter } from 'node:events';
import { assertGroupPullOptions, type GroupPullOptions } from '../../../domain/types/group';
import type { SafeTimer } from '../../../shared/timers';
import {
  assertPullFilterField,
  assertPullFilterTags,
  normalizePullFilter,
  type PullFilterOptions,
} from '../../../domain/types/pullFilter';
import type { ConnectionOptions, Job } from '../../types';
import type { Telemetry } from '../../telemetry';
import { assertConcurrencyPool } from '../../concurrencyPool';
import { normalizeJobPrefix, resolvePrefixKey } from '../../jobPrefix';
import { rejectLegacyConnectionOptions } from '../../legacyConnectionOptions';
import { getSharedManager, type SharedManager } from '../../manager';
import { resolveToken } from '../../resolveToken';
import { getSharedPool, type TcpConnectionPool } from '../../tcpPool';
import { cloneGroupOptions, resolveWorkerName } from '../../worker/runtime/options';
import { SandboxedPoolLease } from '../../worker/poolLease';
import { WorkerRateLimiter } from '../../worker/workerRateLimiter';
import { type QueueOps, createEmbeddedOps, createTcpOps } from '../queueOps';
import type {
  RequiredSandboxedWorkerOptions,
  SandboxedWorkerOptions,
  WorkerProcess,
} from '../types';
import {
  resolveConcurrency,
  resolveIsolation,
  resolveKillGraceMs,
  resolveMaxMemory,
  resolveMaxRestarts,
  resolveMemoryCheckInterval,
  resolvePlainRecordOption,
  resolveProcessorPath,
  resolveSandboxedDurations,
  resolveTtl,
  resolveUseWorkerThreads,
} from './options';
import { SandboxedRegistration } from './registration';

export abstract class SandboxedState<T = unknown> extends EventEmitter {
  on(event: 'ready' | 'closed' | 'drained' | 'paused' | 'resumed', listener: () => void): this;
  on(event: 'closing', listener: (msg: string) => void): this;
  on(event: 'active', listener: (job: Job<T>) => void): this;
  on(event: 'completed', listener: (job: Job<T>, result: unknown) => void): this;
  on(event: 'failed', listener: (job: Job<T>, error: Error) => void): this;
  on(event: 'progress', listener: (job: Job<T>, progress: number) => void): this;
  on(event: 'log', listener: (job: Job<T>, message: string) => void): this;
  on(event: 'stalled', listener: (jobId: string, reason: string) => void): this;
  on(event: 'cancelled', listener: (data: { jobId: string; reason: string }) => void): this;
  on(event: 'error', listener: (error: Error) => void): this;
  on(event: 'lockRenewalFailed', listener: (jobIds: string[]) => void): this;
  on(event: 'locksRenewed', listener: (data: { count: number; jobIds: string[] }) => void): this;
  on(event: string, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }

  once(event: 'ready' | 'closed' | 'drained' | 'paused' | 'resumed', listener: () => void): this;
  once(event: 'closing', listener: (msg: string) => void): this;
  once(event: 'active', listener: (job: Job<T>) => void): this;
  once(event: 'completed', listener: (job: Job<T>, result: unknown) => void): this;
  once(event: 'failed', listener: (job: Job<T>, error: Error) => void): this;
  once(event: 'progress', listener: (job: Job<T>, progress: number) => void): this;
  once(event: 'log', listener: (job: Job<T>, message: string) => void): this;
  once(event: 'stalled', listener: (jobId: string, reason: string) => void): this;
  once(event: 'cancelled', listener: (data: { jobId: string; reason: string }) => void): this;
  once(event: 'error', listener: (error: Error) => void): this;
  once(event: 'lockRenewalFailed', listener: (jobIds: string[]) => void): this;
  once(event: 'locksRenewed', listener: (data: { count: number; jobIds: string[] }) => void): this;
  once(event: string, listener: (...args: any[]) => void): this {
    return super.once(event, listener);
  }

  off(event: 'ready' | 'closed' | 'drained' | 'paused' | 'resumed', listener: () => void): this;
  off(event: 'closing', listener: (msg: string) => void): this;
  off(event: 'active', listener: (job: Job<T>) => void): this;
  off(event: 'completed', listener: (job: Job<T>, result: unknown) => void): this;
  off(event: 'failed', listener: (job: Job<T>, error: Error) => void): this;
  off(event: 'progress', listener: (job: Job<T>, progress: number) => void): this;
  off(event: 'log', listener: (job: Job<T>, message: string) => void): this;
  off(event: 'stalled', listener: (jobId: string, reason: string) => void): this;
  off(event: 'cancelled', listener: (data: { jobId: string; reason: string }) => void): this;
  off(event: 'error', listener: (error: Error) => void): this;
  off(event: 'lockRenewalFailed', listener: (jobIds: string[]) => void): this;
  off(event: 'locksRenewed', listener: (data: { count: number; jobIds: string[] }) => void): this;
  off(event: string, listener: (...args: any[]) => void): this {
    return super.off(event, listener);
  }

  get id(): string {
    return this.workerId;
  }

  protected readonly queueName: string;
  protected readonly queueKey: string;
  protected readonly jobPrefix: string;
  protected readonly rawPrefixKey: string | undefined;
  readonly workerName: string | undefined;
  protected readonly options: RequiredSandboxedWorkerOptions;
  protected readonly workers: WorkerProcess[] = [];
  protected running = false;
  protected paused = false;
  protected closed = false;
  protected processedCount = 0;
  protected failedCount = 0;
  protected hasProcessedSinceDrain = false;
  protected readonly cancelledJobs = new Set<string>();
  protected readonly cancelReasons = new Map<string, string>();
  protected nextDeliveryId = 0;
  protected readonly rateLimiter: WorkerRateLimiter;
  protected readonly poolLease: SandboxedPoolLease | null;
  protected group: GroupPullOptions | undefined;
  protected readonly registration: SandboxedRegistration;
  protected pullPromise: Promise<void> | null = null;
  protected wrapperPath: string | null = null;
  protected ops: QueueOps;
  protected tcp: TcpConnectionPool | null = null;
  protected readonly customManager: SharedManager | null = null;
  protected pendingOutcomes = new Set<Promise<void>>();
  protected readonly settlingWorkers = new Set<WorkerProcess>();
  protected pullAbort: AbortController | null = null;
  protected outcomeAbort: AbortController | null = null;
  protected readonly connection: ConnectionOptions | undefined;
  protected holdsPool = false;
  protected readonly workerId: string;
  protected heartbeatTimer: SafeTimer | null = null;
  protected readonly heartbeatInterval: number;
  protected readonly idleTimeout: number;
  protected readonly idleRecycleMs: number;
  protected readonly autoStart: boolean;
  protected readonly autoStartPollMs: number;
  protected readonly pullFilter: PullFilterOptions | undefined;
  protected readonly telemetry: Telemetry | undefined;
  protected lastActivityTime = 0;
  protected autoStartTimer: SafeTimer | null = null;

  constructor(queueName: string, options: SandboxedWorkerOptions) {
    super();
    const useEmbedded =
      options.embedded !== undefined ? options.embedded : options.connection === undefined;
    rejectLegacyConnectionOptions(
      'SandboxedWorker',
      options,
      useEmbedded || options.manager !== undefined
    );
    const processor = resolveProcessorPath(options.processor);
    const useWorkerThreads = resolveUseWorkerThreads(options.useWorkerThreads);
    const isolation = resolveIsolation(
      options.isolation ?? (useWorkerThreads === false ? 'process' : undefined)
    );
    const workerForkOptions = resolvePlainRecordOption(
      options.workerForkOptions,
      'workerForkOptions'
    );
    const workerThreadsOptions = resolvePlainRecordOption(
      options.workerThreadsOptions,
      'workerThreadsOptions'
    );
    const durations = resolveSandboxedDurations(options, !useEmbedded);
    const ttl = resolveTtl(options.ttl);
    const concurrency = resolveConcurrency(options.concurrency);
    const maxMemory = resolveMaxMemory(options.maxMemory);
    const memoryCheckInterval = resolveMemoryCheckInterval(options.memoryCheckInterval);
    const killGraceMs = resolveKillGraceMs(options.killGraceMs);
    const maxRestarts = resolveMaxRestarts(options.maxRestarts);
    this.workerName = resolveWorkerName(options.name, 'SandboxedWorker');
    const minWaitMs = assertPullFilterField(options.minWaitMs, 'minWaitMs', 'SandboxedWorker: ');
    const minWaiting = assertPullFilterField(options.minWaiting, 'minWaiting', 'SandboxedWorker: ');
    const tags = assertPullFilterTags(options.tags, 'SandboxedWorker: ');
    this.pullFilter = normalizePullFilter({ minWaitMs, minWaiting, tags });
    if (options.group) assertGroupPullOptions(options.group);
    const concurrencyPool = assertConcurrencyPool(options.concurrencyPool, 'SandboxedWorker');
    this.group = cloneGroupOptions(options.group);
    this.rateLimiter = new WorkerRateLimiter(options.limiter ?? null);
    this.poolLease = concurrencyPool ? new SandboxedPoolLease(concurrencyPool) : null;
    this.queueName = queueName;
    this.telemetry = options.telemetry;
    const rawPrefix = resolvePrefixKey(options);
    this.jobPrefix = normalizeJobPrefix(rawPrefix);
    this.rawPrefixKey = rawPrefix || undefined;
    this.queueKey = rawPrefix + queueName;
    this.workerId = `sandboxed-worker-${this.queueKey}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
    this.connection = !useEmbedded
      ? {
          ...(options.connection ?? { host: 'localhost', port: 6789 }),
          token: resolveToken(options.connection?.token),
        }
      : undefined;

    if (this.connection) {
      this.tcp = getSharedPool(this.connection);
      this.holdsPool = true;
      this.ops = this.buildTcpOps(this.tcp);
    } else {
      this.customManager =
        options.manager ?? (options.dataPath ? getSharedManager(options.dataPath) : null);
      const manager = this.customManager ?? getSharedManager();
      this.ops = createEmbeddedOps(manager, this.pullFilter, this.workerName, () => this.group);
    }

    this.heartbeatInterval = durations.heartbeatInterval;
    this.idleTimeout = durations.idleTimeout;
    this.idleRecycleMs = durations.idleRecycleMs;
    this.autoStart = options.autoStart ?? false;
    this.autoStartPollMs = durations.autoStartPollMs;
    this.options = {
      processor,
      isolation,
      concurrency,
      maxMemory,
      memoryCheckInterval,
      killGraceMs,
      timeout: durations.timeout,
      ttl,
      autoRestart: options.autoRestart ?? true,
      maxRestarts,
      pollInterval: durations.pollInterval,
      lockDuration: durations.lockDuration,
      useLocks: options.useLocks ?? true,
      skipStalledCheck: options.skipStalledCheck ?? false,
      removeOnComplete: options.removeOnComplete,
      removeOnFail: options.removeOnFail,
      workerForkOptions,
      workerThreadsOptions,
    };

    this.registration = new SandboxedRegistration({
      emitter: this,
      workerId: this.workerId,
      queueKey: this.queueKey,
      getWorkerName: () => this.workerName ?? this.queueKey,
      getConcurrency: () => this.options.concurrency,
      getHeartbeatInterval: () => this.heartbeatInterval,
      getSkipStalledCheck: () => this.options.skipStalledCheck,
      getTcp: () => this.tcp,
      getConnection: () => this.connection,
      getCustomManager: () => this.customManager,
      getCounts: () => ({
        activeJobs: this.workers.filter((w) => w.busy && !w.terminated).length,
        processed: this.processedCount,
        failed: this.failedCount,
      }),
      isStopping: () => !this.running,
      onError: (err) => this.safeEmitError(err),
    });
  }

  protected buildTcpOps(tcp: TcpConnectionPool): QueueOps {
    return createTcpOps(tcp, this.pullFilter, this.workerName, () => this.group, {
      getMaxBatchSize: () => this.activeOrSettlingCount(),
      onThresholdError: (err) => this.safeEmitError(err),
    });
  }

  protected activeOrSettlingCount(): number {
    const seen = new Set<WorkerProcess>();
    for (const w of this.workers) {
      if ((w.busy && !w.terminated) || w.settling) seen.add(w);
    }
    for (const w of this.settlingWorkers) seen.add(w);
    return Math.max(1, seen.size);
  }

  /** Track an in-flight outcome settlement on the current run so graceful stop waits for it. */
  protected trackOutcome(promise: Promise<void>): Promise<void> {
    const outcomes = this.pendingOutcomes;
    const tracked = promise.then(
      () => undefined,
      () => undefined
    );
    outcomes.add(tracked);
    void tracked.then(() => {
      outcomes.delete(tracked);
    });
    return tracked;
  }

  protected abstract safeEmitError(error: Error): void;
}
