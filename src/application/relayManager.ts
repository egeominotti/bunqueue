/**
 * RelayManager — coordinates RelayStore, optional SQLite persistence, and live local listeners.
 * Operates independently of queue shard locks.
 */

import { RelayStore, type RelayStoreDelivery } from '../domain/relay/relayStore';
import type * as Relay from '../domain/types/relay';

export interface RelayManagerOptions {
  storage?: Relay.RelayPersistenceAdapter;
  now?: () => number;
}

interface NodeListenerEntry {
  readonly listener: Relay.RelayLocalNodeListener;
  readonly lagThreshold?: number;
  readonly onLag?: (info: Relay.RelayLagInfo) => void;
  readonly onNodeRemoved?: () => void;
}

interface EndpointListenerEntry {
  readonly listener: Relay.RelayListener<unknown>;
  readonly deserialize: (raw: string) => unknown;
  readonly lagThreshold?: number;
  readonly onLag?: (info: Relay.RelayLagInfo) => void;
}

function defaultDeserialize(raw: string): unknown {
  try {
    return JSON.parse(raw);
  } catch {
    return raw;
  }
}

function invokeIsolated(fn: () => void | Promise<void>): void {
  try {
    const res = fn();
    if (res && typeof (res as Promise<unknown>).catch === 'function') {
      (res as Promise<unknown>).catch(() => undefined);
    }
  } catch {
    // Listener isolation.
  }
}

function addToSetMap<V>(map: Map<string, Set<V>>, key: string, value: V): () => void {
  let set = map.get(key);
  if (!set) {
    set = new Set<V>();
    map.set(key, set);
  }
  set.add(value);
  return () => {
    const cur = map.get(key);
    if (!cur) return;
    cur.delete(value);
    if (cur.size === 0) map.delete(key);
  };
}

export class RelayManager {
  private readonly store = new RelayStore();
  private readonly storage?: Relay.RelayPersistenceAdapter;
  private readonly clock: () => number;
  private readonly nodeListeners = new Map<string, Set<NodeListenerEntry>>();
  private readonly endpointListeners = new Map<string, Set<EndpointListenerEntry>>();

  constructor(options?: RelayManagerOptions) {
    this.storage = options?.storage;
    this.clock = options?.now ?? (() => Date.now());
    if (this.storage) this.store.hydrate(this.storage.loadRelaySnapshot());
  }

  registerNode(
    namespace: string,
    nodeId: string,
    info: Relay.RelayNodeInfo,
    leaseDurationMs: number,
    inboxMaxLength: number,
    now = this.clock()
  ): Relay.RelayNodeState {
    const { state, persisted } = this.store.registerNode(
      namespace,
      nodeId,
      info,
      leaseDurationMs,
      inboxMaxLength,
      now
    );
    this.storage?.registerRelayNodeTx(persisted);
    return state;
  }

  heartbeatNode(
    namespace: string,
    nodeId: string,
    leaseDurationMs: number,
    now = this.clock()
  ): Relay.RelayHeartbeatResult {
    const result = this.store.heartbeatNode(namespace, nodeId, leaseDurationMs, now);
    this.storage?.updateRelayNodeHeartbeat(namespace, nodeId, now, result.leaseUntil);
    return result;
  }

  unregisterNode(namespace: string, nodeId: string): boolean {
    const removed = this.store.unregisterNode(namespace, nodeId);
    if (removed) {
      this.storage?.deleteRelayNode(namespace, nodeId);
      this.clearNodeListeners(namespace, nodeId);
    }
    return removed;
  }

  sweepExpiredNodes(namespace: string, now = this.clock()): string[] {
    const expired = this.store.sweepExpiredNodes(namespace, now);
    this.storage?.sweepRelayNamespace(namespace, expired, now);
    for (const nodeId of expired) this.clearNodeListeners(namespace, nodeId);
    return expired;
  }

  subscribe(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern: string,
    now = this.clock()
  ): Relay.RelayRetainedMessage | null {
    const { retained, added } = this.store.subscribe(namespace, nodeId, endpointId, pattern, now);
    if (added) this.storage?.saveRelaySubscription({ namespace, nodeId, endpointId, pattern });
    return retained;
  }

  unsubscribe(namespace: string, nodeId: string, endpointId: string, pattern?: string): number {
    const removed = this.store.unsubscribe(namespace, nodeId, endpointId, pattern);
    if (removed > 0) this.storage?.deleteRelaySubscription(namespace, nodeId, endpointId, pattern);
    return removed;
  }

  publish(
    namespace: string,
    topic: string,
    serializedData: string,
    opts: Relay.RelayPublishOptions
  ): Relay.RelayPublishResult {
    const output = this.store.publish(namespace, topic, serializedData, opts);
    const { retained, inboxEntries } = output.persistenceBatch;
    if (this.storage && (retained || inboxEntries.length > 0)) {
      this.storage.persistRelayPublish(output.persistenceBatch);
    }
    for (const delivery of output.deliveries) this.notifyLocalListeners(namespace, delivery);
    return output.result;
  }

  readInbox(
    namespace: string,
    nodeId: string,
    afterSeq = 0,
    limit?: number
  ): Relay.RelayInboxEntry[] {
    return this.store.readInbox(namespace, nodeId, afterSeq, limit);
  }

  ackInbox(namespace: string, nodeId: string, upToSeq: number): number {
    const acked = this.store.ackInbox(namespace, nodeId, upToSeq);
    if (acked > 0) this.storage?.ackRelayInbox(namespace, nodeId, upToSeq);
    return acked;
  }

  deleteRetained(namespace: string, topic: string, now = this.clock()): boolean {
    const { wasUnexpired, removed } = this.store.deleteRetained(namespace, topic, now);
    if (removed) this.storage?.deleteRelayRetained(namespace, topic);
    return wasUnexpired;
  }

  getCounts(namespace: string, now = this.clock()): Relay.RelayCounts {
    return this.store.getCounts(namespace, now);
  }
  getNodes(namespace: string, start = 0, end = -1, now = this.clock()): Relay.RelayNodeState[] {
    return this.store.getNodes(namespace, start, end, now);
  }
  getSubscriptions(
    namespace: string,
    filter?: Relay.RelaySubscriptionFilter,
    start = 0,
    end = -1
  ): Relay.RelaySubscriptionState[] {
    return this.store.getSubscriptions(namespace, filter, start, end);
  }
  getPatterns(namespace: string, start = 0, end = -1): Relay.RelayPatternState[] {
    return this.store.getPatterns(namespace, start, end);
  }
  getRetained(
    namespace: string,
    start = 0,
    end = -1,
    now = this.clock()
  ): Relay.RelayRetainedState[] {
    return this.store.getRetained(namespace, start, end, now);
  }
  getNamespaces(now = this.clock()): string[] {
    return this.store.getNamespaces(now);
  }

  addNodeListener(
    namespace: string,
    nodeId: string,
    listener: Relay.RelayLocalNodeListener,
    options?: Omit<Relay.RelayLocalListenerOptions<string>, 'deserialize'>
  ): () => void {
    return addToSetMap(this.nodeListeners, `${namespace}\0${nodeId}`, {
      listener,
      lagThreshold: options?.lagThreshold,
      onLag: options?.onLag,
      onNodeRemoved: options?.onNodeRemoved,
    });
  }

  addEndpointListener<T = unknown>(
    namespace: string,
    nodeId: string,
    endpointId: string,
    listener: Relay.RelayListener<T>,
    options?: Relay.RelayLocalListenerOptions<T>
  ): () => void {
    return addToSetMap(this.endpointListeners, `${namespace}\0${nodeId}\0${endpointId}`, {
      listener: listener as Relay.RelayListener<unknown>,
      deserialize: (options?.deserialize ?? defaultDeserialize) as (raw: string) => unknown,
      lagThreshold: options?.lagThreshold,
      onLag: options?.onLag,
    });
  }

  close(): void {
    this.nodeListeners.clear();
    this.endpointListeners.clear();
  }

  private clearNodeListeners(namespace: string, nodeId: string): void {
    const key = `${namespace}\0${nodeId}`;
    const removed = this.nodeListeners.get(key);
    this.nodeListeners.delete(key);
    const prefix = `${key}\0`;
    for (const epKey of this.endpointListeners.keys()) {
      if (epKey.startsWith(prefix)) this.endpointListeners.delete(epKey);
    }
    if (!removed) return;
    for (const sub of [...removed]) {
      if (sub.onNodeRemoved) invokeIsolated(() => sub.onNodeRemoved!());
    }
  }

  private notifyLocalListeners(namespace: string, delivery: RelayStoreDelivery): void {
    const defaultThreshold = Math.max(1, Math.floor(delivery.inboxMaxLength / 2));
    const { entry, backlog, dropped, droppedDelta, nodeId } = delivery;
    const rawMsg: Relay.RelayMessage<string> = {
      topic: entry.topic,
      data: entry.data,
      mid: entry.mid,
      ts: entry.ts,
      retained: false,
    };

    for (const sub of [...(this.nodeListeners.get(`${namespace}\0${nodeId}`) ?? [])]) {
      const threshold = sub.lagThreshold ?? defaultThreshold;
      const lagging = backlog >= threshold || droppedDelta > 0;
      const ev: Relay.RelayLocalMessageEvent = {
        namespace,
        nodeId,
        seq: entry.seq,
        endpointIds: entry.endpointIds,
        message: rawMsg,
        backlog,
        dropped,
        lagging,
      };
      invokeIsolated(() => sub.listener(ev));
      if (lagging && sub.onLag) invokeIsolated(() => sub.onLag!({ backlog, dropped, threshold }));
    }

    for (const epId of entry.endpointIds) {
      for (const sub of [
        ...(this.endpointListeners.get(`${namespace}\0${nodeId}\0${epId}`) ?? []),
      ]) {
        const threshold = sub.lagThreshold ?? defaultThreshold;
        const lagging = backlog >= threshold || droppedDelta > 0;
        const msg: Relay.RelayMessage<unknown> = { ...rawMsg, data: sub.deserialize(entry.data) };
        invokeIsolated(() => sub.listener(msg));
        if (lagging && sub.onLag) invokeIsolated(() => sub.onLag!({ backlog, dropped, threshold }));
      }
    }
  }
}
