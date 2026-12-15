/**
 * BullMQ v6.7.14 compatible Relay client (Embedded + TCP + PG HA).
 * Strictly portable: zero bun:* imports or DOM globals.
 */

import { EventEmitter } from 'node:events';
import {
  utf8ByteLength,
  validateInboxMaxLength,
  validatePositiveInt,
  validateRelayId,
  validateRelayPattern,
  validateRelayTopic,
  validateRetainMs,
  validateSafeInt,
} from '../../domain/relay/topicMatcher';
import {
  RelayError,
  RelayErrorCode,
  resolveRelayDefaults,
  type RelayCounts,
  type RelayLagInfo,
  type RelayListener,
  type RelayNodeConnection,
  type RelayNodeInfo,
  type RelayNodeState,
  type RelayOptions,
  type RelayPatternState,
  type RelayPublishOpts,
  type RelayPublishResult,
  type RelayRetainedState,
  type RelaySubscription,
  type RelaySubscriptionFilter,
  type RelaySubscriptionState,
  type ResolvedRelayDefaults,
} from '../../domain/types/relay';
import { rejectLegacyConnectionOptions } from '../legacyConnectionOptions';
import type { ConnectionOptions } from '../types';
import { generateRelayNodeId, RelayEndpointRegistry, serializeRelayData } from './dispatch';
import { EmbeddedRelayTransport } from './embeddedTransport';
import { RelayRuntime } from './runtime';
import { TcpRelayTransport } from './tcpTransport';
import type { RelayTransport } from './transport';

export interface RelayEventMap {
  error: (error: Error) => void;
  recovered: () => void;
  swept: (nodeIds: string[]) => void;
  lag: (info: RelayLagInfo) => void;
}

export class Relay<C = ConnectionOptions> extends EventEmitter {
  readonly namespace: string;
  readonly nodeId: string;
  readonly name: string;

  private readonly defaults: ResolvedRelayDefaults;
  private readonly transport: RelayTransport;
  private readonly endpoints = new RelayEndpointRegistry();
  private readonly runtime: RelayRuntime;
  private readonly readyPromise: Promise<void>;

  constructor(opts?: RelayOptions<C>) {
    super();
    rejectLegacyConnectionOptions('Relay', opts as object | undefined, opts?.embedded === true);
    const embedded = opts?.embedded ?? opts?.connection === undefined;

    this.defaults = resolveRelayDefaults(opts);
    validatePositiveInt(this.defaults.leaseDuration, 'leaseDuration');
    validatePositiveInt(this.defaults.heartbeatInterval, 'heartbeatInterval');
    validatePositiveInt(this.defaults.sweepInterval, 'sweepInterval');
    validatePositiveInt(this.defaults.maxMessageSize, 'maxMessageSize');
    validateInboxMaxLength(this.defaults.inboxMaxLength);
    validatePositiveInt(this.defaults.lagThreshold, 'lagThreshold');
    validatePositiveInt(this.defaults.blockTimeout, 'blockTimeout');
    if (this.defaults.lagThreshold > this.defaults.inboxMaxLength) {
      throw new RangeError('lagThreshold must not exceed inboxMaxLength');
    }
    this.namespace = this.defaults.namespace;
    this.nodeId = opts?.nodeId ?? generateRelayNodeId();
    this.name = opts?.name ?? this.nodeId;
    validateRelayId(this.namespace, 'namespace');
    validateRelayId(this.nodeId, 'nodeId');
    validateRelayId(this.name, 'name');

    const pid =
      typeof process !== 'undefined' && typeof process.pid === 'number' ? process.pid : undefined;
    const nodeInfo: RelayNodeInfo = { name: this.name, ...(pid !== undefined && { pid }) };
    this.transport = embedded
      ? new EmbeddedRelayTransport(opts?.dataPath)
      : new TcpRelayTransport(opts?.connection as ConnectionOptions | undefined);

    this.runtime = new RelayRuntime(
      this.namespace,
      this.nodeId,
      nodeInfo,
      this.defaults,
      this.transport,
      this.endpoints,
      {
        onRecovered: () => {
          if (!this.runtime.closed) this.emit('recovered');
        },
        onSwept: (ids) => {
          if (!this.runtime.closed) this.emit('swept', ids);
        },
        onLag: (info) => {
          if (!this.runtime.closed) this.emit('lag', info);
        },
        onError: (err) => this.emitSafeError(err),
      }
    );

    this.readyPromise = this.runtime.initialize();
    void this.readyPromise.catch(() => undefined);
  }

  override on<K extends keyof RelayEventMap>(event: K, listener: RelayEventMap[K]): this;
  override on(event: string | symbol, listener: (...args: any[]) => void): this;
  override on(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }

  override once<K extends keyof RelayEventMap>(event: K, listener: RelayEventMap[K]): this;
  override once(event: string | symbol, listener: (...args: any[]) => void): this;
  override once(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.once(event, listener);
  }

  override off<K extends keyof RelayEventMap>(event: K, listener: RelayEventMap[K]): this;
  override off(event: string | symbol, listener: (...args: any[]) => void): this;
  override off(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.off(event, listener);
  }

  async waitUntilReady(): Promise<void> {
    if (this.runtime.closed) throw new Error('Relay is closed');
    await this.readyPromise;
    if (this.runtime.closed) throw new Error('Relay is closed');
  }

  async publish<T = unknown>(
    topic: string,
    data: T,
    opts?: RelayPublishOpts
  ): Promise<RelayPublishResult> {
    validateRelayTopic(topic);
    const retainMs = opts?.retain ?? 0;
    validateRetainMs(retainMs);
    const serialized = serializeRelayData(data);
    if (utf8ByteLength(serialized) > this.defaults.maxMessageSize) {
      throw new RelayError(
        RelayErrorCode.DataTooLarge,
        `payload exceeds ${this.defaults.maxMessageSize} bytes`
      );
    }
    await this.waitUntilReady();
    return await this.transport.publish(this.namespace, topic, serialized, {
      ts: Date.now(),
      retainMs,
      maxSize: this.defaults.maxMessageSize,
    });
  }

  async subscribe<T = unknown>(
    pattern: string,
    listener: RelayListener<T>
  ): Promise<RelaySubscription> {
    validateRelayPattern(pattern);
    await this.waitUntilReady();
    const endpoint = this.endpoints.beginSubscribe(pattern, listener);
    let retained;
    try {
      retained = await this.runtime.addSubWithRecovery(endpoint, pattern);
    } catch (err) {
      this.endpoints.abortSubscribe(endpoint);
      throw err;
    }
    if (this.runtime.closed) {
      this.endpoints.abortSubscribe(endpoint);
      throw new Error('Relay is closed');
    }

    await this.endpoints.finishSubscribe(endpoint, retained, (err) => this.emitSafeError(err));
    let unsubscribed = false;
    return {
      pattern,
      unsubscribe: async (): Promise<void> => {
        if (unsubscribed) return;
        unsubscribed = true;
        this.endpoints.unsubscribe(endpoint);
        if (this.runtime.closed) return;
        try {
          await this.transport.removeSubscription(
            this.namespace,
            this.nodeId,
            endpoint.id,
            pattern
          );
        } catch (err) {
          if (err instanceof RelayError && err.code === RelayErrorCode.NodeNotRegistered) return;
          if (!this.runtime.closed) {
            this.emitSafeError(err instanceof Error ? err : new Error(String(err)));
          }
        }
      },
    };
  }

  async deleteRetained(topic: string): Promise<boolean> {
    validateRelayTopic(topic);
    await this.waitUntilReady();
    return await this.transport.deleteRetained(this.namespace, topic);
  }

  async getCounts(): Promise<RelayCounts> {
    await this.waitUntilReady();
    return await this.transport.getCounts(this.namespace);
  }

  async getNodes(start = 0, end = -1): Promise<RelayNodeState[]> {
    validateSafeInt(start, 'start');
    validateSafeInt(end, 'end');
    await this.waitUntilReady();
    return await this.transport.getNodes(this.namespace, start, end);
  }

  async getSubscriptions(
    filter?: RelaySubscriptionFilter,
    start = 0,
    end = -1
  ): Promise<RelaySubscriptionState[]> {
    validateSafeInt(start, 'start');
    validateSafeInt(end, 'end');
    await this.waitUntilReady();
    return await this.transport.getSubscriptions(this.namespace, filter, start, end);
  }

  async getPatterns(start = 0, end = -1): Promise<RelayPatternState[]> {
    validateSafeInt(start, 'start');
    validateSafeInt(end, 'end');
    await this.waitUntilReady();
    return await this.transport.getPatterns(this.namespace, start, end);
  }

  async getRetained(start = 0, end = -1): Promise<RelayRetainedState[]> {
    validateSafeInt(start, 'start');
    validateSafeInt(end, 'end');
    await this.waitUntilReady();
    return await this.transport.getRetained(this.namespace, start, end);
  }

  async getNodeConnections(nodeId = this.nodeId): Promise<RelayNodeConnection[]> {
    validateRelayId(nodeId, 'nodeId');
    await this.waitUntilReady();
    return await this.transport.getNodeConnections(this.namespace, nodeId);
  }

  async getNamespaces(): Promise<string[]> {
    await this.waitUntilReady();
    return await this.transport.getNamespaces();
  }

  disconnect(): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    return this.runtime.close();
  }

  private emitSafeError(error: Error): void {
    if (this.runtime.closed || this.listenerCount('error') === 0) return;
    try {
      this.emit('error', error);
    } catch {
      // Isolate throwing user 'error' listeners.
    }
  }
}
