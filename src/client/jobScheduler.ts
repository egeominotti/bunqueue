/**
 * Standalone BullMQ v6 compatible JobScheduler class.
 */

import { EventEmitter } from 'node:events';
import { resolvePrefixKey } from './jobPrefix';
import { rejectLegacyConnectionOptions } from './legacyConnectionOptions';
import { getSharedManager } from './manager';
import { resolveToken } from './resolveToken';
import { TcpConnectionPool, getSharedPool, releaseSharedPool } from './tcpPool';
import { trace as traceWithTelemetry } from './telemetryTrace';
import type { Span, SpanKind } from './telemetry';
import type { ConnectionOptions, QueueOptions } from './types/connection';
import * as schedulerOps from './queue/scheduler';
import type {
  JobSchedulerJson,
  JobTemplate,
  RepeatOpts,
  SchedulerContext,
} from './queue/scheduler';

export type {
  JobSchedulerJson,
  JobSchedulerTemplateJson,
  JobTemplate,
  RepeatOpts,
  RepeatStrategy,
  SchedulerInfo,
} from './queue/scheduler';

function buildTcpPool(connOpts: ConnectionOptions): {
  tcp: TcpConnectionPool;
  useSharedPool: boolean;
} {
  const poolSize = connOpts.poolSize ?? 4;
  const token = resolveToken(connOpts.token);
  const sharedConfig = {
    host: connOpts.host,
    port: connOpts.port,
    socketPath: connOpts.socketPath,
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
    tls: connOpts.tls,
    pipelining: connOpts.pipelining,
    maxInFlight: connOpts.maxInFlight,
  };
  if (poolSize === 4 && !token) {
    return { tcp: getSharedPool(sharedConfig), useSharedPool: true };
  }
  return {
    tcp: new TcpConnectionPool({
      ...sharedConfig,
      host: connOpts.host ?? 'localhost',
      port: connOpts.port ?? 6789,
      token,
    }),
    useSharedPool: false,
  };
}

/**
 * Standalone JobScheduler for managing recurring job schedules independently of a Queue instance.
 */
export class JobScheduler extends EventEmitter {
  readonly name: string;
  readonly opts: QueueOptions;
  private readonly prefixKey: string;
  private readonly queueKey: string;
  private readonly embedded: boolean;
  private readonly dataPath?: string;
  private readonly tcp: TcpConnectionPool | null;
  private readonly useSharedPool: boolean;
  private closed = false;
  private _closing: Promise<void> | undefined;

  constructor(name: string, opts: QueueOptions = {}) {
    super();
    this.embedded = opts.embedded ?? opts.connection === undefined;
    rejectLegacyConnectionOptions('JobScheduler', opts, opts.embedded === true);
    this.name = name;
    this.opts = opts;
    this.prefixKey = resolvePrefixKey(opts);
    this.queueKey = this.prefixKey + name;
    this.dataPath = opts.dataPath;

    if (this.embedded) {
      this.tcp = null;
      this.useSharedPool = false;
    } else {
      const pool = buildTcpPool(opts.connection ?? {});
      this.tcp = pool.tcp;
      this.useSharedPool = pool.useSharedPool;
    }
  }

  get qualifiedName(): string {
    const prefix = this.prefixKey.replace(/:+$/, '');
    return `${prefix || 'bull'}:${this.name}`;
  }

  get closing(): Promise<void> | undefined {
    return this._closing;
  }

  private assertOpen(): void {
    if (this.closed) throw new Error('JobScheduler is closed');
  }

  private get ctx(): SchedulerContext {
    return {
      name: this.queueKey,
      embedded: this.embedded,
      tcp: this.tcp,
      dataPath: this.dataPath,
      prefixKey: this.prefixKey,
      defaultJobOptions: this.opts.defaultJobOptions,
      repeatStrategy: this.opts.settings?.repeatStrategy,
    };
  }

  /** Create or update a recurring job scheduler. */
  async upsertJobScheduler<T = unknown, N extends string = string>(
    schedulerId: string,
    repeatOpts: RepeatOpts,
    jobTemplate?: JobTemplate<T, N>
  ): Promise<JobSchedulerJson<T> | null> {
    this.assertOpen();
    return await schedulerOps.upsertJobScheduler<T, N>(
      this.ctx,
      schedulerId,
      repeatOpts,
      jobTemplate
    );
  }

  /** Remove a job scheduler by ID. */
  async removeJobScheduler(schedulerId: string): Promise<boolean> {
    this.assertOpen();
    return await schedulerOps.removeJobScheduler(this.ctx, schedulerId);
  }

  /** Get a single job scheduler by ID. */
  async getJobScheduler<D = unknown>(schedulerId: string): Promise<JobSchedulerJson<D> | null> {
    this.assertOpen();
    return await schedulerOps.getJobScheduler<D>(this.ctx, schedulerId);
  }

  /** BullMQ v6 alias for `getJobScheduler`. */
  getScheduler<D = unknown>(schedulerId: string): Promise<JobSchedulerJson<D> | null> {
    return this.getJobScheduler<D>(schedulerId);
  }

  /** List job schedulers for this queue with inclusive `[start, end]` pagination. */
  async getJobSchedulers<D = unknown>(
    start?: number,
    end?: number,
    asc?: boolean
  ): Promise<JobSchedulerJson<D>[]> {
    this.assertOpen();
    return await schedulerOps.getJobSchedulers<D>(this.ctx, start, end, asc);
  }

  /** Count job schedulers registered for this queue. */
  async getJobSchedulersCount(): Promise<number> {
    this.assertOpen();
    return await schedulerOps.getJobSchedulersCount(this.ctx);
  }

  /** BullMQ v6 alias for `getJobSchedulersCount`. */
  getSchedulersCount(): Promise<number> {
    return this.getJobSchedulersCount();
  }

  /** Check whether `id` corresponds to a registered job scheduler on this queue. */
  async isJobScheduler(id: string): Promise<boolean> {
    return (await this.getJobScheduler(id)) !== null;
  }

  /** Wait until the underlying embedded manager or TCP connection is ready. */
  async waitUntilReady(): Promise<void> {
    this.assertOpen();
    if (this.embedded) {
      getSharedManager(this.dataPath);
      return;
    }
    const response = await this.tcp!.send({ cmd: 'Ping' });
    if (response.ok !== true) {
      throw new Error(
        typeof response.error === 'string' ? response.error : 'JobScheduler is not ready'
      );
    }
  }

  /** Wrap `callback` in a fault-isolated telemetry span scoped to this queue. */
  trace<U>(
    spanKind: SpanKind,
    operation: string,
    destination: string,
    callback: (span?: Span, dstPropagationMetadata?: string) => U | Promise<U>,
    srcPropagationMetadata?: string
  ): Promise<U> {
    return traceWithTelemetry(
      this.opts.telemetry,
      spanKind,
      this.name,
      operation,
      destination,
      callback,
      srcPropagationMetadata
    );
  }

  close(): Promise<void> {
    this._closing ??= this.performClose();
    return this._closing;
  }

  disconnect(): Promise<void> {
    return this.close();
  }

  private performClose(): Promise<void> {
    if (!this.closed) {
      this.closed = true;
      if (this.tcp) {
        if (this.useSharedPool) releaseSharedPool(this.tcp);
        else this.tcp.close();
      }
      this.removeAllListeners();
    }
    return Promise.resolve();
  }
}

/** Type guard verifying whether `obj` is a standalone `JobScheduler` instance. */
export function isJobScheduler(obj: unknown): obj is JobScheduler {
  return obj instanceof JobScheduler;
}
