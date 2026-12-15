/**
 * In-memory namespace-partitioned Relay engine store.
 * Completely independent of queue shards and shard locks.
 */

import { RelayError, RelayErrorCode } from '../types/relay';
import type * as Relay from '../types/relay';
import * as admin from './relayStoreAdmin';
import * as matcher from './topicMatcher';

export interface RelayStoreDelivery {
  readonly nodeId: string;
  readonly entry: Relay.RelayInboxEntry;
  readonly backlog: number;
  readonly dropped: number;
  readonly droppedDelta: number;
  readonly inboxMaxLength: number;
}

export interface RelayStorePublishOutput {
  readonly result: Relay.RelayPublishResult;
  readonly deliveries: readonly RelayStoreDelivery[];
  readonly persistenceBatch: Relay.RelayPublishPersistenceBatch;
}

function validateIds(namespace: string, nodeId?: string, endpointId?: string): void {
  matcher.validateRelayId(namespace, 'namespace');
  if (nodeId !== undefined) matcher.validateRelayId(nodeId, 'nodeId');
  if (endpointId !== undefined) matcher.validateRelayId(endpointId, 'endpointId');
}

function validateSliceQuery(namespace: string, start: number, end: number): void {
  validateIds(namespace);
  matcher.validateSafeInt(start, 'start');
  matcher.validateSafeInt(end, 'end');
}

export class RelayStore {
  private readonly namespaces = new Map<string, admin.RelayNamespaceBucket>();

  private pruneBucketIfEmpty(namespace: string, bucket: admin.RelayNamespaceBucket): void {
    if (bucket.nodes.size === 0 && bucket.retained.size === 0 && bucket.lastMidTs === 0) {
      this.namespaces.delete(namespace);
    }
  }

  hydrate(snapshot: Relay.RelayPersistenceSnapshot): void {
    admin.hydrateRelayNamespaces(this.namespaces, snapshot);
  }

  registerNode(
    namespace: string,
    nodeId: string,
    info: Relay.RelayNodeInfo,
    leaseDurationMs: number,
    inboxMaxLength: number,
    now = Date.now()
  ): { state: Relay.RelayNodeState; persisted: Relay.PersistedRelayNode } {
    validateIds(namespace, nodeId);
    matcher.validatePositiveInt(leaseDurationMs, 'leaseDurationMs');
    matcher.validateInboxMaxLength(inboxMaxLength);

    const bucket = admin.getOrCreateBucket(this.namespaces, namespace);
    const leaseUntil = now + leaseDurationMs;
    const node: admin.InternalRelayNode = {
      id: nodeId,
      info: { ...info },
      registeredAt: now,
      leaseUntil,
      lastHeartbeat: undefined,
      inboxMaxLength,
      dropped: 0,
      nextSeq: 1,
      inbox: [],
      subscriptions: new Map(),
    };
    bucket.nodes.set(nodeId, node);
    return {
      state: admin.toRelayNodeState(node, now),
      persisted: {
        namespace,
        id: nodeId,
        info: { ...info },
        registeredAt: now,
        leaseUntil,
        lastHeartbeat: null,
        inboxMaxLength,
        dropped: 0,
        nextSeq: 1,
      },
    };
  }

  heartbeatNode(
    namespace: string,
    nodeId: string,
    leaseDurationMs: number,
    now = Date.now()
  ): Relay.RelayHeartbeatResult {
    validateIds(namespace, nodeId);
    matcher.validatePositiveInt(leaseDurationMs, 'leaseDurationMs');
    const node = this.namespaces.get(namespace)?.nodes.get(nodeId);
    if (!node) throw new RelayError(RelayErrorCode.NodeNotRegistered, `node "${nodeId}" missing`);
    node.lastHeartbeat = now;
    node.leaseUntil = now + leaseDurationMs;
    return { backlog: node.inbox.length, dropped: node.dropped, leaseUntil: node.leaseUntil };
  }

  unregisterNode(namespace: string, nodeId: string): boolean {
    validateIds(namespace, nodeId);
    const bucket = this.namespaces.get(namespace);
    if (!bucket || !bucket.nodes.delete(nodeId)) return false;
    this.pruneBucketIfEmpty(namespace, bucket);
    return true;
  }

  sweepExpiredNodes(namespace: string, now = Date.now()): string[] {
    validateIds(namespace);
    const bucket = this.namespaces.get(namespace);
    if (!bucket) return [];
    const expired = [...bucket.nodes.values()]
      .filter((n) => n.leaseUntil <= now)
      .map((n) => n.id)
      .sort(matcher.compareAscii);
    for (const id of expired) bucket.nodes.delete(id);
    for (const [topic, entry] of bucket.retained) {
      if (entry.expiresAt <= now) bucket.retained.delete(topic);
    }
    this.pruneBucketIfEmpty(namespace, bucket);
    return expired;
  }

  subscribe(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern: string,
    now = Date.now()
  ): { retained: Relay.RelayRetainedMessage | null; added: boolean } {
    validateIds(namespace, nodeId, endpointId);
    matcher.validateRelayPattern(pattern);
    const bucket = this.namespaces.get(namespace);
    const node = bucket?.nodes.get(nodeId);
    if (!bucket || !node) {
      throw new RelayError(RelayErrorCode.NodeNotRegistered, `node "${nodeId}" missing`);
    }
    let patterns = node.subscriptions.get(endpointId);
    if (!patterns) {
      patterns = new Set<string>();
      node.subscriptions.set(endpointId, patterns);
    }
    const added = !patterns.has(pattern);
    patterns.add(pattern);
    if (matcher.isWildcardPattern(pattern)) return { retained: null, added };
    const ret = bucket.retained.get(pattern);
    if (!ret || ret.expiresAt <= now) return { retained: null, added };
    return { retained: { mid: ret.mid, ts: ret.ts, data: ret.data }, added };
  }

  unsubscribe(namespace: string, nodeId: string, endpointId: string, pattern?: string): number {
    validateIds(namespace, nodeId, endpointId);
    if (pattern !== undefined) matcher.validateRelayPattern(pattern);
    const node = this.namespaces.get(namespace)?.nodes.get(nodeId);
    const patterns = node?.subscriptions.get(endpointId);
    if (!node || !patterns) return 0;
    if (pattern !== undefined) {
      const removed = patterns.delete(pattern) ? 1 : 0;
      if (patterns.size === 0) node.subscriptions.delete(endpointId);
      return removed;
    }
    const removed = patterns.size;
    node.subscriptions.delete(endpointId);
    return removed;
  }

  publish(
    namespace: string,
    topic: string,
    serializedData: string,
    opts: Relay.RelayPublishOptions
  ): RelayStorePublishOutput {
    validateIds(namespace);
    matcher.validateRelayTopic(topic);
    if (typeof serializedData !== 'string') throw new TypeError('serializedData must be a string');
    matcher.validateNonNegativeInt(opts.ts, 'ts');
    matcher.validatePositiveInt(opts.maxSize, 'maxSize');
    matcher.validateRetainMs(opts.retainMs);
    if (matcher.utf8ByteLength(serializedData) > opts.maxSize) {
      throw new RelayError(RelayErrorCode.DataTooLarge, `payload exceeds ${opts.maxSize} bytes`);
    }

    const bucket = admin.getOrCreateBucket(this.namespaces, namespace);
    const { ts, retainMs } = opts;
    const mid = admin.allocateNamespaceMid(bucket, ts);
    let retained: Relay.PersistedRelayRetained | undefined;
    if (retainMs > 0) {
      const expiresAt = ts + retainMs;
      bucket.retained.set(topic, { topic, mid, ts, expiresAt, data: serializedData });
      retained = { namespace, topic, mid, ts, expiresAt, data: serializedData };
    }

    const deliveries: RelayStoreDelivery[] = [];
    const inboxEntries: Relay.PersistedRelayInboxEntry[] = [];
    const nodeUpdates: Relay.RelayNodeInboxUpdate[] = [];
    let endpoints = 0;

    for (const node of bucket.nodes.values()) {
      if (node.leaseUntil <= ts) continue;
      const endpointIds = admin.matchNodeEndpoints(node, topic);
      if (endpointIds.length === 0) continue;
      endpoints += endpointIds.length;
      const res = admin.appendNodeInboxEntry(node, mid, topic, serializedData, ts, endpointIds);
      const { entry, droppedDelta, trimUpToSeq } = res;
      deliveries.push({
        nodeId: node.id,
        entry,
        backlog: node.inbox.length,
        dropped: node.dropped,
        droppedDelta,
        inboxMaxLength: node.inboxMaxLength,
      });
      inboxEntries.push({ namespace, nodeId: node.id, ...entry });
      nodeUpdates.push({
        namespace,
        nodeId: node.id,
        nextSeq: node.nextSeq,
        dropped: node.dropped,
        ...(trimUpToSeq !== undefined && { trimUpToSeq }),
      });
    }
    return {
      result: { mid, nodes: deliveries.length, endpoints },
      deliveries,
      persistenceBatch: { ...(retained && { retained }), inboxEntries, nodeUpdates },
    };
  }

  readInbox(ns: string, nodeId: string, afterSeq = 0, limit?: number): Relay.RelayInboxEntry[] {
    validateIds(ns, nodeId);
    matcher.validateNonNegativeInt(afterSeq, 'afterSeq');
    if (limit !== undefined) matcher.validatePositiveInt(limit, 'limit');
    const inbox = this.namespaces.get(ns)?.nodes.get(nodeId)?.inbox;
    if (!inbox || inbox.length === 0) return [];
    const out: Relay.RelayInboxEntry[] = [];
    for (const entry of inbox) {
      if (entry.seq <= afterSeq) continue;
      out.push({ ...entry, endpointIds: [...entry.endpointIds] });
      if (limit !== undefined && out.length >= limit) break;
    }
    return out;
  }

  ackInbox(namespace: string, nodeId: string, upToSeq: number): number {
    validateIds(namespace, nodeId);
    matcher.validateNonNegativeInt(upToSeq, 'upToSeq');
    const inbox = this.namespaces.get(namespace)?.nodes.get(nodeId)?.inbox;
    if (!inbox || inbox.length === 0) return 0;
    let count = 0;
    while (count < inbox.length && inbox[count].seq <= upToSeq) count += 1;
    if (count > 0) inbox.splice(0, count);
    return count;
  }

  deleteRetained(namespace: string, topic: string, now = Date.now()) {
    validateIds(namespace);
    matcher.validateRelayTopic(topic);
    const bucket = this.namespaces.get(namespace);
    const existing = bucket?.retained.get(topic);
    if (!bucket || !existing) return { wasUnexpired: false, removed: false };
    const wasUnexpired = existing.expiresAt > now;
    bucket.retained.delete(topic);
    this.pruneBucketIfEmpty(namespace, bucket);
    return { wasUnexpired, removed: true };
  }

  getCounts(ns: string, now = Date.now()): Relay.RelayCounts {
    validateIds(ns);
    return admin.queryRelayCounts(this.namespaces.get(ns), now);
  }
  getNodes(ns: string, start = 0, end = -1, now = Date.now()): Relay.RelayNodeState[] {
    validateSliceQuery(ns, start, end);
    return admin.queryRelayNodes(this.namespaces.get(ns), start, end, now);
  }
  getSubscriptions(ns: string, filter?: Relay.RelaySubscriptionFilter, start = 0, end = -1) {
    validateSliceQuery(ns, start, end);
    return admin.queryRelaySubscriptions(this.namespaces.get(ns), filter, start, end);
  }
  getPatterns(ns: string, start = 0, end = -1): Relay.RelayPatternState[] {
    validateSliceQuery(ns, start, end);
    return admin.queryRelayPatterns(this.namespaces.get(ns), start, end);
  }
  getRetained(ns: string, start = 0, end = -1, now = Date.now()): Relay.RelayRetainedState[] {
    validateSliceQuery(ns, start, end);
    return admin.queryRelayRetained(this.namespaces.get(ns), start, end, now);
  }
  getNamespaces(now = Date.now()): string[] {
    return admin.queryRelayNamespaces(this.namespaces, now);
  }
}
