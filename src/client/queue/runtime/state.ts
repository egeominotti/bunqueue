import { EventEmitter } from 'node:events';
import type {
  ChangePriorityOpts,
  ConnectionOptions,
  GetDependenciesOpts,
  JobOptions,
  QueueOptions,
} from '../../types';
import type { QueueEvents } from '../../events';
import type { JobScheduler } from '../../jobScheduler';
import { resolvePrefixKey } from '../../jobPrefix';
import { rejectLegacyConnectionOptions } from '../../legacyConnectionOptions';
import { getSharedManager } from '../../manager';
import { resolveToken } from '../../resolveToken';
import { TcpConnectionPool, getSharedPool, releaseSharedPool } from '../../tcpPool';
import { AddBatcher, resolveAutoBatchConfig } from '../addBatcher';
import {
  type BackgroundCommandError,
  backgroundErrorRouter,
  errorEventListener,
} from '../backgroundCommand';
import { FORCE_EMBEDDED } from '../helpers';
import * as addOps from '../operations/add';
import type { QueueRuntime } from '../types';
import type { QueueEventMap } from '../types/events';

/** Owns Queue connection state and builds the shared operation contexts. */
export class QueueState<T = unknown, R = unknown, N extends string = string> extends EventEmitter {
  readonly name: string;
  readonly token: `${string}-${string}-${string}-${string}-${string}` = crypto.randomUUID();
  readonly jobsOpts: JobOptions;
  protected readonly queueKey: string;
  protected readonly prefixKey: string;
  readonly opts: QueueOptions;
  protected readonly embedded: boolean;
  protected readonly tcpPool: TcpConnectionPool | null;
  protected readonly useSharedPool: boolean;
  protected readonly addBatcher: AddBatcher<unknown> | null;
  protected queueEventsInstance: QueueEvents | null = null;
  protected jobSchedulerInstance: JobScheduler | null = null;
  protected _closing: Promise<void> | undefined;
  protected queueClosed = false;
  private connectionReleased = false;
  /** Hears the failures of the fire-and-forget commands (see backgroundCommand.ts). */
  private readonly onBackgroundError: (error: BackgroundCommandError) => boolean;
  private cachedCtx: ReturnType<QueueState<T, R, N>['buildCtx']> | null = null;
  private cachedAddCtx: ReturnType<QueueState<T, R, N>['buildAddCtx']> | null = null;
  private cachedQueryCtx: ReturnType<QueueState<T, R, N>['buildQueryCtx']> | null = null;
  private cachedMoveCtx: ReturnType<QueueState<T, R, N>['buildMoveCtx']> | null = null;

  override on<K extends keyof QueueEventMap<T, R, N>>(
    event: K,
    listener: QueueEventMap<T, R, N>[K]
  ): this;
  override on(event: string | symbol, listener: (...args: any[]) => void): this;
  override on(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }

  override once<K extends keyof QueueEventMap<T, R, N>>(
    event: K,
    listener: QueueEventMap<T, R, N>[K]
  ): this;
  override once(event: string | symbol, listener: (...args: any[]) => void): this;
  override once(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.once(event, listener);
  }

  override off<K extends keyof QueueEventMap<T, R, N>>(
    event: K,
    listener: QueueEventMap<T, R, N>[K]
  ): this;
  override off(event: string | symbol, listener: (...args: any[]) => void): this;
  override off(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.off(event, listener);
  }

  constructor(name: string, opts: QueueOptions = {}) {
    super();
    const router = backgroundErrorRouter(this);
    const emitter = errorEventListener(this);
    this.onBackgroundError = (error) => router(error) || emitter(error);
    this.name = name;
    this.prefixKey = resolvePrefixKey(opts);
    this.queueKey = this.prefixKey + name;
    this.opts = opts;
    this.jobsOpts = opts.defaultJobOptions ?? {};
    this.embedded = opts.embedded ?? FORCE_EMBEDDED;
    rejectLegacyConnectionOptions('Queue', opts, this.embedded);

    if (this.embedded) {
      getSharedManager(opts.dataPath);
      this.tcpPool = null;
      this.useSharedPool = false;
      this.addBatcher = null;
    } else {
      const connOpts: ConnectionOptions = opts.connection ?? {};
      const poolSize = connOpts.poolSize ?? 4;
      const token = resolveToken(connOpts.token);
      const sharedConfig = {
        host: connOpts.host,
        port: connOpts.port,
        socketPath: connOpts.socketPath,
        tls: connOpts.tls,
        poolSize,
        connectTimeout: connOpts.connectTimeout,
        autoReconnect: connOpts.autoReconnect,
        maxReconnectAttempts: connOpts.maxReconnectAttempts,
        reconnectDelay: connOpts.reconnectDelay,
        maxReconnectDelay: connOpts.maxReconnectDelay,
        pingInterval: connOpts.pingInterval,
        maxPingFailures: connOpts.maxPingFailures,
        commandTimeout: connOpts.commandTimeout,
        maxCommandTimeouts: connOpts.maxCommandTimeouts,
        pipelining: connOpts.pipelining,
        maxInFlight: connOpts.maxInFlight,
      };

      if (poolSize === 4 && !token) {
        this.tcpPool = getSharedPool(sharedConfig);
        this.useSharedPool = true;
      } else {
        this.tcpPool = new TcpConnectionPool({
          ...sharedConfig,
          host: connOpts.host ?? 'localhost',
          port: connOpts.port ?? 6789,
          token,
        });
        this.useSharedPool = false;
      }

      const batcherConfig = resolveAutoBatchConfig(opts.autoBatch);
      this.addBatcher = batcherConfig
        ? new AddBatcher(batcherConfig, (jobs) => addOps.addBulk(this.addCtx, jobs, true))
        : null;
    }
  }

  get defaultJobOptions(): JobOptions {
    return this.opts.defaultJobOptions ?? this.jobsOpts;
  }

  get qualifiedName(): string {
    const prefix = this.prefixKey.replace(/:+$/, '');
    return `${prefix || 'bull'}:${this.name}`;
  }

  private buildCtx() {
    return {
      name: this.queueKey,
      embedded: this.embedded,
      tcp: this.tcpPool,
      prefixKey: this.prefixKey,
      dataPath: this.opts.dataPath,
      onBackgroundError: this.onBackgroundError,
    };
  }

  protected get ctx() {
    return (this.cachedCtx ??= this.buildCtx());
  }

  private buildAddCtx() {
    const queue = this as unknown as QueueRuntime<T, R, N>;
    const getJobState = (id: string) => queue.getJobState(id);
    const removeAsync = (id: string) => queue.removeAsync(id);
    const retryJob = (id: string) => queue.retryJob(id);
    const getChildrenValues = (id: string) => queue.getChildrenValues(id);
    return {
      ...this.ctx,
      opts: this.opts,
      jobProxyCtx: this.tcpPool
        ? {
            queueName: this.queueKey,
            tcp: this.tcpPool,
            getJobState,
            removeAsync,
            retryJob,
            getChildrenValues,
          }
        : undefined,
      getJobState,
      removeAsync,
      retryJob,
      getChildrenValues,
      updateJobData: (id: string, data: unknown) => queue.updateJobData(id, data),
      promoteJob: (id: string) => queue.promoteJob(id),
      changeJobDelay: (id: string, delay: number) => queue.changeJobDelay(id, delay),
      changeJobPriority: (id: string, options: ChangePriorityOpts) =>
        queue.changeJobPriority(id, options),
      extendJobLock: (id: string, token: string, duration: number) =>
        queue.extendJobLock(id, token, duration),
      clearJobLogs: (id: string, keep?: number) => queue.clearJobLogs(id, keep),
      getJobDependencies: (id: string, options?: GetDependenciesOpts) =>
        queue.getJobDependencies(id, options),
      getJobDependenciesCount: (id: string, options?: GetDependenciesOpts) =>
        queue.getJobDependenciesCount(id, options),
      getJobCountsAsync: () => queue.getJobCountsAsync(),
      getJobsAsync: (options: {
        state?: string | string[];
        start?: number;
        end?: number;
        asc?: boolean;
      }) => queue.getJobsAsync(options),
      moveJobToCompleted: (id: string, result: unknown, token?: string) =>
        queue.moveJobToCompleted(id, result, token),
      moveJobToFailed: (id: string, error: Error, token?: string) =>
        queue.moveJobToFailed(id, error, token),
      moveJobToWait: (id: string, token?: string) => queue.moveJobToWait(id, token),
      moveJobToDelayed: (id: string, timestamp: number, token?: string) =>
        queue.moveJobToDelayed(id, timestamp, token),
      moveJobToWaitingChildren: (
        id: string,
        token?: string,
        options?: { child?: { id: string; queue: string } }
      ) => queue.moveJobToWaitingChildren(id, token, options),
      waitJobUntilFinished: (id: string, queueEvents: unknown, ttl?: number) =>
        queue.waitJobUntilFinished(id, queueEvents, ttl),
    };
  }

  protected get addCtx() {
    return (this.cachedAddCtx ??= this.buildAddCtx());
  }

  private buildQueryCtx() {
    const queue = this as unknown as QueueRuntime<T, R, N>;
    return {
      ...this.ctx,
      getJobState: (id: string) => queue.getJobState(id),
      removeAsync: (id: string) => queue.removeAsync(id),
      retryJob: (id: string) => queue.retryJob(id),
      getChildrenValues: (id: string) => queue.getChildrenValues(id),
      updateJobData: (id: string, data: unknown) => queue.updateJobData(id, data),
      promoteJob: (id: string) => queue.promoteJob(id),
      changeJobDelay: (id: string, delay: number) => queue.changeJobDelay(id, delay),
      changeJobPriority: (id: string, options: ChangePriorityOpts) =>
        queue.changeJobPriority(id, options),
      extendJobLock: (id: string, token: string, duration: number) =>
        queue.extendJobLock(id, token, duration),
      clearJobLogs: (id: string, keep?: number) => queue.clearJobLogs(id, keep),
      getJobDependencies: (id: string, options?: GetDependenciesOpts) =>
        queue.getJobDependencies(id, options),
      getJobDependenciesCount: (id: string, options?: GetDependenciesOpts) =>
        queue.getJobDependenciesCount(id, options),
      moveJobToCompleted: (id: string, result: unknown, token?: string) =>
        queue.moveJobToCompleted(id, result, token),
      moveJobToFailed: (id: string, error: Error, token?: string) =>
        queue.moveJobToFailed(id, error, token),
      moveJobToWait: (id: string, token?: string) => queue.moveJobToWait(id, token),
      moveJobToDelayed: (id: string, timestamp: number, token?: string) =>
        queue.moveJobToDelayed(id, timestamp, token),
      moveJobToWaitingChildren: (
        id: string,
        token?: string,
        options?: { child?: { id: string; queue: string } }
      ) => queue.moveJobToWaitingChildren(id, token, options),
      waitJobUntilFinished: (id: string, queueEvents: unknown, ttl?: number) =>
        queue.waitJobUntilFinished(id, queueEvents, ttl),
    };
  }

  protected get queryCtx() {
    return (this.cachedQueryCtx ??= this.buildQueryCtx());
  }

  private buildMoveCtx() {
    const queue = this as unknown as QueueRuntime<T, R, N>;
    return {
      ...this.ctx,
      getJobState: (id: string) => queue.getJobState(id),
      getJobDependencies: (id: string) => queue.getJobDependencies(id),
    };
  }

  protected get moveCtx() {
    return (this.cachedMoveCtx ??= this.buildMoveCtx());
  }

  protected releaseConnection(): void {
    if (this.connectionReleased) return;
    this.connectionReleased = true;
    if (!this.tcpPool) return;
    if (this.useSharedPool) releaseSharedPool(this.tcpPool);
    else this.tcpPool.close();
  }
}
