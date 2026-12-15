/**
 * Internal Relay namespace structures, hydration, monotonic mids, and admin queries.
 */

import type {
  RelayCounts,
  RelayInboxEntry,
  RelayNodeInfo,
  RelayNodeState,
  RelayPatternState,
  RelayPersistenceSnapshot,
  RelayRetainedState,
  RelaySubscriptionFilter,
  RelaySubscriptionState,
} from '../types/relay';
import { compareAscii, matchRelayTopic, sliceInclusive } from './topicMatcher';

export interface InternalRelayNode {
  id: string;
  info: RelayNodeInfo;
  registeredAt: number;
  leaseUntil: number;
  lastHeartbeat: number | undefined;
  inboxMaxLength: number;
  dropped: number;
  nextSeq: number;
  inbox: RelayInboxEntry[];
  subscriptions: Map<string, Set<string>>;
}

export interface RelayNamespaceBucket {
  nodes: Map<string, InternalRelayNode>;
  retained: Map<string, RelayRetainedState>;
  lastMidTs: number;
  lastMidSeq: number;
}

export function getOrCreateBucket(
  namespaces: Map<string, RelayNamespaceBucket>,
  namespace: string
): RelayNamespaceBucket {
  let bucket = namespaces.get(namespace);
  if (!bucket) {
    bucket = { nodes: new Map(), retained: new Map(), lastMidTs: 0, lastMidSeq: -1 };
    namespaces.set(namespace, bucket);
  }
  return bucket;
}

export function observeNamespaceMid(bucket: RelayNamespaceBucket, mid: string): void {
  const dash = mid.indexOf('-');
  if (dash <= 0 || dash === mid.length - 1) return;
  const ts = Number(mid.slice(0, dash));
  const seq = Number(mid.slice(dash + 1));
  if (!Number.isSafeInteger(ts) || !Number.isSafeInteger(seq) || ts < 0 || seq < 0) return;
  if (ts > bucket.lastMidTs || (ts === bucket.lastMidTs && seq > bucket.lastMidSeq)) {
    bucket.lastMidTs = ts;
    bucket.lastMidSeq = seq;
  }
}

/** Allocates a strictly lexicographically and chronologically increasing mid per namespace. */
export function allocateNamespaceMid(bucket: RelayNamespaceBucket, ts: number): string {
  const normalizedTs = Math.max(0, Math.floor(ts));
  if (normalizedTs > bucket.lastMidTs) {
    bucket.lastMidTs = normalizedTs;
    bucket.lastMidSeq = 0;
  } else {
    bucket.lastMidSeq += 1;
  }
  return `${String(bucket.lastMidTs).padStart(15, '0')}-${String(bucket.lastMidSeq).padStart(6, '0')}`;
}

export function hydrateRelayNamespaces(
  namespaces: Map<string, RelayNamespaceBucket>,
  snapshot: RelayPersistenceSnapshot
): void {
  namespaces.clear();
  for (const row of snapshot.nodes) {
    const bucket = getOrCreateBucket(namespaces, row.namespace);
    bucket.nodes.set(row.id, {
      id: row.id,
      info: { ...row.info },
      registeredAt: row.registeredAt,
      leaseUntil: row.leaseUntil,
      lastHeartbeat: row.lastHeartbeat ?? undefined,
      inboxMaxLength: row.inboxMaxLength,
      dropped: row.dropped,
      nextSeq: Math.max(1, row.nextSeq),
      inbox: [],
      subscriptions: new Map(),
    });
  }
  for (const sub of snapshot.subscriptions) {
    const node = namespaces.get(sub.namespace)?.nodes.get(sub.nodeId);
    if (!node) continue;
    let patterns = node.subscriptions.get(sub.endpointId);
    if (!patterns) {
      patterns = new Set<string>();
      node.subscriptions.set(sub.endpointId, patterns);
    }
    patterns.add(sub.pattern);
  }
  for (const ret of snapshot.retained) {
    const bucket = getOrCreateBucket(namespaces, ret.namespace);
    bucket.retained.set(ret.topic, { ...ret });
    observeNamespaceMid(bucket, ret.mid);
  }
  for (const entry of snapshot.inbox) {
    const bucket = namespaces.get(entry.namespace);
    const node = bucket?.nodes.get(entry.nodeId);
    if (!bucket || !node) continue;
    node.inbox.push({
      seq: entry.seq,
      mid: entry.mid,
      topic: entry.topic,
      data: entry.data,
      ts: entry.ts,
      endpointIds: [...entry.endpointIds],
    });
    if (entry.seq >= node.nextSeq) node.nextSeq = entry.seq + 1;
    observeNamespaceMid(bucket, entry.mid);
  }
  for (const bucket of namespaces.values()) {
    for (const node of bucket.nodes.values()) node.inbox.sort((a, b) => a.seq - b.seq);
  }
}

export function toRelayNodeState(node: InternalRelayNode, now: number): RelayNodeState {
  let subscriptions = 0;
  for (const patterns of node.subscriptions.values()) subscriptions += patterns.size;
  const state: RelayNodeState = {
    id: node.id,
    info: { ...node.info },
    registeredAt: node.registeredAt,
    leaseUntil: node.leaseUntil,
    backlog: node.inbox.length,
    dropped: node.dropped,
    subscriptions,
  };
  if (node.lastHeartbeat !== undefined && node.leaseUntil > now) {
    state.lastHeartbeat = node.lastHeartbeat;
  }
  return state;
}

export function queryRelayCounts(
  bucket: RelayNamespaceBucket | undefined,
  now: number
): RelayCounts {
  if (!bucket) return { nodes: 0, subscriptions: 0, patterns: 0, retained: 0 };
  let subscriptions = 0;
  const distinctPatterns = new Set<string>();
  for (const node of bucket.nodes.values()) {
    for (const patterns of node.subscriptions.values()) {
      subscriptions += patterns.size;
      for (const pattern of patterns) distinctPatterns.add(pattern);
    }
  }
  let retained = 0;
  for (const entry of bucket.retained.values()) {
    if (entry.expiresAt > now) retained += 1;
  }
  return { nodes: bucket.nodes.size, subscriptions, patterns: distinctPatterns.size, retained };
}

export function queryRelayNodes(
  bucket: RelayNamespaceBucket | undefined,
  start: number,
  end: number,
  now: number
): RelayNodeState[] {
  if (!bucket || bucket.nodes.size === 0) return [];
  const ordered = [...bucket.nodes.values()].sort(
    (a, b) => a.registeredAt - b.registeredAt || compareAscii(a.id, b.id)
  );
  return sliceInclusive(ordered, start, end).map((node) => toRelayNodeState(node, now));
}

export function queryRelaySubscriptions(
  bucket: RelayNamespaceBucket | undefined,
  filter: RelaySubscriptionFilter | undefined,
  start: number,
  end: number
): RelaySubscriptionState[] {
  if (!bucket || bucket.nodes.size === 0) return [];
  const rows: RelaySubscriptionState[] = [];
  const byNode = filter && 'nodeId' in filter ? filter.nodeId : undefined;
  const byPattern = filter && 'pattern' in filter ? filter.pattern : undefined;
  const nodes =
    byNode !== undefined ? [bucket.nodes.get(byNode)].filter(Boolean) : [...bucket.nodes.values()];

  for (const node of nodes) {
    if (!node) continue;
    for (const [endpointId, patterns] of node.subscriptions) {
      for (const pattern of patterns) {
        if (byPattern !== undefined && pattern !== byPattern) continue;
        rows.push({ nodeId: node.id, endpointId, pattern });
      }
    }
  }
  rows.sort(
    byPattern !== undefined
      ? (a, b) =>
          compareAscii(a.pattern, b.pattern) ||
          compareAscii(a.nodeId, b.nodeId) ||
          compareAscii(a.endpointId, b.endpointId)
      : (a, b) =>
          compareAscii(a.nodeId, b.nodeId) ||
          compareAscii(a.endpointId, b.endpointId) ||
          compareAscii(a.pattern, b.pattern)
  );
  return sliceInclusive(rows, start, end);
}

export function queryRelayPatterns(
  bucket: RelayNamespaceBucket | undefined,
  start: number,
  end: number
): RelayPatternState[] {
  if (!bucket || bucket.nodes.size === 0) return [];
  const counts = new Map<string, number>();
  for (const node of bucket.nodes.values()) {
    for (const patterns of node.subscriptions.values()) {
      for (const pattern of patterns) counts.set(pattern, (counts.get(pattern) ?? 0) + 1);
    }
  }
  const ordered = [...counts.entries()]
    .sort(([a], [b]) => compareAscii(a, b))
    .map(([pattern, subscriptions]) => ({ pattern, subscriptions }));
  return sliceInclusive(ordered, start, end);
}

export function queryRelayRetained(
  bucket: RelayNamespaceBucket | undefined,
  start: number,
  end: number,
  now: number
): RelayRetainedState[] {
  if (!bucket || bucket.retained.size === 0) return [];
  const live = [...bucket.retained.values()]
    .filter((entry) => entry.expiresAt > now)
    .map((entry) => ({ ...entry }))
    .sort((a, b) => a.expiresAt - b.expiresAt || compareAscii(a.topic, b.topic));
  return sliceInclusive(live, start, end);
}

export function matchNodeEndpoints(node: InternalRelayNode, topic: string): string[] {
  const matched: string[] = [];
  for (const [endpointId, patterns] of node.subscriptions) {
    for (const pattern of patterns) {
      if (matchRelayTopic(pattern, topic)) {
        matched.push(endpointId);
        break;
      }
    }
  }
  return matched.sort(compareAscii);
}

export function appendNodeInboxEntry(
  node: InternalRelayNode,
  mid: string,
  topic: string,
  data: string,
  ts: number,
  endpointIds: string[]
): { entry: RelayInboxEntry; droppedDelta: number; trimUpToSeq?: number } {
  const entry: RelayInboxEntry = { seq: node.nextSeq++, mid, topic, data, ts, endpointIds };
  node.inbox.push(entry);
  let droppedDelta = 0;
  let trimUpToSeq: number | undefined;
  while (node.inbox.length > node.inboxMaxLength) {
    trimUpToSeq = node.inbox.shift()!.seq;
    node.dropped += 1;
    droppedDelta += 1;
  }
  return { entry, droppedDelta, ...(trimUpToSeq !== undefined && { trimUpToSeq }) };
}

export function queryRelayNamespaces(
  namespaces: ReadonlyMap<string, RelayNamespaceBucket>,
  now: number
): string[] {
  const active: string[] = [];
  for (const [namespace, bucket] of namespaces) {
    if (bucket.nodes.size > 0 || [...bucket.retained.values()].some((e) => e.expiresAt > now)) {
      active.push(namespace);
    }
  }
  return active.sort(compareAscii);
}
