import { EventEmitter } from 'node:events';
import type { ConnectionOptions } from './types/connection';
import type { Span, SpanKind, Telemetry } from './telemetry';
import { trace as traceWithTelemetry } from './telemetryTrace';
import { resolvePrefixKey } from './jobPrefix';
import { rejectLegacyConnectionOptions } from './legacyConnectionOptions';
import { getSharedManager } from './manager';
import { resolveToken } from './resolveToken';
import { TcpConnectionPool, getSharedPool, releaseSharedPool } from './tcpPool';

export interface QueueEventsProducerOptions {
  /** Select the embedded manager instead of the TCP broker. */
  embedded?: boolean;
  /** TCP connection used when embedded is false. */
  connection?: ConnectionOptions;
  /** Embedded SQLite path; must match an already-active shared manager. */
  dataPath?: string;
  /** BullMQ-compatible queue prefix (alias of `prefixKey`). */
  prefix?: string;
  /** Namespace prefix applied to the queue name. */
  prefixKey?: string;
  /** Optional pluggable OpenTelemetry-compatible telemetry adapter. */
  telemetry?: Telemetry;
}

/**
 * BullMQ v5/v6 compatible QueueEventsProducer for publishing custom events onto a queue's event stream.
 */
export class QueueEventsProducer extends EventEmitter {
  readonly name: string;
  readonly opts: QueueEventsProducerOptions;
  private readonly prefixKey: string;
  private readonly queueKey: string;
  private readonly embedded: boolean;
  private readonly dataPath?: string;
  private readonly tcp: TcpConnectionPool | null;
  private readonly useSharedPool: boolean;
  private closed = false;
  private _closing: Promise<void> | undefined;

  constructor(name: string, opts: QueueEventsProducerOptions = {}) {
    super();
    this.embedded = opts.embedded ?? opts.connection === undefined;
    rejectLegacyConnectionOptions('QueueEventsProducer', opts, this.embedded);
    this.name = name;
    this.opts = opts;
    this.prefixKey = resolvePrefixKey(opts);
    this.queueKey = this.prefixKey + name;
    this.dataPath = opts.dataPath;

    if (this.embedded) {
      this.tcp = null;
      this.useSharedPool = false;
    } else {
      const connOpts = opts.connection ?? {};
      const poolSize = connOpts.poolSize ?? 4;
      const token = resolveToken(connOpts.token);
      if (poolSize === 4 && !token) {
        this.tcp = getSharedPool({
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
        });
        this.useSharedPool = true;
      } else {
        this.tcp = new TcpConnectionPool({
          host: connOpts.host ?? 'localhost',
          port: connOpts.port ?? 6789,
          socketPath: connOpts.socketPath,
          token,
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
        });
        this.useSharedPool = false;
      }
    }
  }

  /** Fully qualified queue name (`<prefix>:<name>`). */
  get qualifiedName(): string {
    const prefix = this.prefixKey.replace(/:+$/, '');
    return `${prefix || 'bull'}:${this.name}`;
  }

  /** Memoized close promise once closing has started, or `undefined` while open. */
  get closing(): Promise<void> | undefined {
    return this._closing;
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

  /** Wait until the underlying embedded manager or TCP broker connection is ready. */
  async waitUntilReady(): Promise<void> {
    if (this.closed) throw new Error('QueueEventsProducer is closed');
    if (this.embedded) {
      getSharedManager(this.dataPath);
      return;
    }
    const response = await this.tcp!.send({ cmd: 'Ping' });
    if (response.ok !== true) {
      throw new Error(
        typeof response.error === 'string' ? response.error : 'QueueEventsProducer is not ready'
      );
    }
  }

  /** Publish a custom event payload to QueueEvents listeners subscribed to this queue. */
  async publishEvent<T extends { eventName: string }>(
    argsObj: T,
    maxEvents?: number
  ): Promise<void> {
    if (this.closed) throw new Error('QueueEventsProducer is closed');
    if (!argsObj || typeof argsObj.eventName !== 'string' || argsObj.eventName.length === 0) {
      throw new Error('publishEvent requires an object with a non-empty eventName string');
    }
    if (
      maxEvents !== undefined &&
      (typeof maxEvents !== 'number' || !Number.isFinite(maxEvents) || maxEvents < 0)
    ) {
      throw new Error('maxEvents must be a non-negative finite number');
    }
    if (this.embedded) {
      getSharedManager(this.dataPath).publishCustomEvent(
        this.queueKey,
        argsObj as { eventName: string; [key: string]: unknown }
      );
      return;
    }
    const response = await this.tcp!.send({
      cmd: 'PublishEvent',
      queue: this.queueKey,
      eventName: argsObj.eventName,
      payload: argsObj as Record<string, unknown>,
      ...(maxEvents !== undefined && { maxEvents }),
    });
    if (response.ok !== true) {
      throw new Error(typeof response.error === 'string' ? response.error : 'PublishEvent failed');
    }
  }

  close(): Promise<void> {
    this._closing ??= this.performClose();
    return this._closing;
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

  disconnect(): Promise<void> {
    return this.close();
  }
}
