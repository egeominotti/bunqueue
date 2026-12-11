import { EventEmitter } from 'node:events';
import type { SafeTimer } from '../../../shared/timers';
import {
  assertPullFilterField,
  assertPullFilterTags,
  normalizePullFilter,
  type PullFilterOptions,
} from '../../../domain/types/pullFilter';
import type { ConnectionOptions, Job } from '../../types';
import { rejectLegacyConnectionOptions } from '../../legacyConnectionOptions';
import { getSharedManager, type SharedManager } from '../../manager';
import { resolveToken } from '../../resolveToken';
import { getSharedPool, type TcpConnectionPool } from '../../tcpPool';
import { resolveWorkerName } from '../../worker/runtime/options';
import { type QueueOps, createEmbeddedOps, createTcpOps } from '../queueOps';
import type {
  RequiredSandboxedWorkerOptions,
  SandboxedWorkerOptions,
  WorkerProcess,
} from '../types';
import {
  resolveConcurrency,
  resolveMaxMemory,
  resolveMaxRestarts,
  resolveProcessorPath,
  resolveSandboxedDurations,
} from './options';

export abstract class SandboxedState<T = unknown> extends EventEmitter {
  on(event: 'ready' | 'closed', listener: () => void): this;
  on(event: 'closing', listener: (msg: string) => void): this;
  on(event: 'active', listener: (job: Job<T>) => void): this;
  on(event: 'completed', listener: (job: Job<T>, result: unknown) => void): this;
  on(event: 'failed', listener: (job: Job<T>, error: Error) => void): this;
  on(event: 'progress', listener: (job: Job<T>, progress: number) => void): this;
  on(event: 'log', listener: (job: Job<T>, message: string) => void): this;
  on(event: 'error', listener: (error: Error) => void): this;
  on(event: 'lockRenewalFailed', listener: (jobIds: string[]) => void): this;
  on(event: 'locksRenewed', listener: (data: { count: number; jobIds: string[] }) => void): this;
  on(event: string, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }

  once(event: 'ready' | 'closed', listener: () => void): this;
  once(event: 'closing', listener: (msg: string) => void): this;
  once(event: 'active', listener: (job: Job<T>) => void): this;
  once(event: 'completed', listener: (job: Job<T>, result: unknown) => void): this;
  once(event: 'failed', listener: (job: Job<T>, error: Error) => void): this;
  once(event: 'progress', listener: (job: Job<T>, progress: number) => void): this;
  once(event: 'log', listener: (job: Job<T>, message: string) => void): this;
  once(event: 'error', listener: (error: Error) => void): this;
  once(event: 'lockRenewalFailed', listener: (jobIds: string[]) => void): this;
  once(event: 'locksRenewed', listener: (data: { count: number; jobIds: string[] }) => void): this;
  once(event: string, listener: (...args: any[]) => void): this {
    return super.once(event, listener);
  }

  get id(): string {
    return this.workerId;
  }

  protected readonly queueName: string;
  readonly workerName: string | undefined;
  protected readonly options: RequiredSandboxedWorkerOptions;
  protected readonly workers: WorkerProcess[] = [];
  protected running = false;
  protected pullPromise: Promise<void> | null = null;
  protected wrapperPath: string | null = null;
  /** Broker operations; rebuilt with `tcp` when start() takes a new pool reference. */
  protected ops: QueueOps;
  /** The shared TCP pool (null embedded). Kept after release, for late event jobs. */
  protected tcp: TcpConnectionPool | null = null;
  /** Custom embedded QueueManager if injected via `options.manager`. */
  protected readonly customManager: SharedManager | null = null;
  /** In-flight settlement promises (ACK/FAIL/timeout/dispatch-fail) scoped per run. */
  protected pendingOutcomes = new Set<Promise<void>>();
  /** Settling workers retained for lease renewal even if their slot was replaced on crash. */
  protected readonly settlingWorkers = new Set<WorkerProcess>();
  /** Aborts blocking PULL long-polls immediately on teardown. */
  protected pullAbort: AbortController | null = null;
  /** Aborts retrying ACK/FAIL backoff loops immediately on forced stop. */
  protected outcomeAbort: AbortController | null = null;
  /** TCP connection options; start() re-acquires the shared pool with them. */
  protected readonly connection: ConnectionOptions | undefined;
  /** Whether this worker holds its one reference on the shared TCP pool. */
  protected holdsPool = false;
  protected readonly workerId: string;
  protected heartbeatTimer: SafeTimer | null = null;
  /** Heartbeat period in ms; 0 = disabled. */
  protected readonly heartbeatInterval: number;
  /** Idle ms before the pool stops; 0 = disabled. */
  protected readonly idleTimeout: number;
  /** Idle ms before a spare thread is recycled; 0 = disabled. */
  protected readonly idleRecycleMs: number;
  protected readonly autoStart: boolean;
  protected readonly autoStartPollMs: number;
  protected readonly pullFilter: PullFilterOptions | undefined;
  protected lastActivityTime = 0;
  protected autoStartTimer: SafeTimer | null = null;

  constructor(queueName: string, options: SandboxedWorkerOptions) {
    super();
    // Without `connection` this class runs embedded, so flat keys are rejected
    // unless an embedded manager was injected explicitly.
    rejectLegacyConnectionOptions('SandboxedWorker', options, options.manager !== undefined);
    // Validate every option before a shared pool or manager is acquired, so
    // an invalid option leaks nothing.
    const processor = resolveProcessorPath(options.processor);
    const durations = resolveSandboxedDurations(options, Boolean(options.connection));
    const concurrency = resolveConcurrency(options.concurrency);
    const maxMemory = resolveMaxMemory(options.maxMemory);
    const maxRestarts = resolveMaxRestarts(options.maxRestarts);
    this.workerName = resolveWorkerName(options.name, 'SandboxedWorker');
    const minWaitMs = assertPullFilterField(options.minWaitMs, 'minWaitMs', 'SandboxedWorker: ');
    const minWaiting = assertPullFilterField(options.minWaiting, 'minWaiting', 'SandboxedWorker: ');
    const tags = assertPullFilterTags(options.tags, 'SandboxedWorker: ');
    this.pullFilter = normalizePullFilter({ minWaitMs, minWaiting, tags });
    this.queueName = queueName;
    this.workerId = `sandboxed-worker-${queueName}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
    this.connection = options.connection
      ? { ...options.connection, token: resolveToken(options.connection.token) }
      : undefined;

    if (this.connection) {
      this.tcp = getSharedPool(this.connection);
      this.holdsPool = true;
      this.ops = createTcpOps(this.tcp, this.pullFilter, this.workerName);
    } else {
      this.customManager = options.manager ?? null;
      this.ops = createEmbeddedOps(
        this.customManager ?? getSharedManager(),
        this.pullFilter,
        this.workerName
      );
    }

    this.heartbeatInterval = durations.heartbeatInterval;
    this.idleTimeout = durations.idleTimeout;
    this.idleRecycleMs = durations.idleRecycleMs;
    this.autoStart = options.autoStart ?? false;
    this.autoStartPollMs = durations.autoStartPollMs;
    this.options = {
      processor,
      concurrency,
      maxMemory,
      timeout: durations.timeout,
      autoRestart: options.autoRestart ?? true,
      maxRestarts,
      pollInterval: durations.pollInterval,
      lockDuration: durations.lockDuration,
      useLocks: options.useLocks ?? true,
      removeOnComplete: options.removeOnComplete,
      removeOnFail: options.removeOnFail,
    };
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
}
