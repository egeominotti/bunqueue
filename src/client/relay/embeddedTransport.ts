/** Embedded Relay transport backed by the real process-shared QueueManager. */

import type {
  RelayCounts,
  RelayHeartbeatResult,
  RelayInboxEntry,
  RelayLagInfo,
  RelayLocalMessageEvent,
  RelayNodeConnection,
  RelayNodeInfo,
  RelayNodeState,
  RelayPatternState,
  RelayPublishOptions,
  RelayPublishResult,
  RelayRetainedMessage,
  RelayRetainedState,
  RelaySubscriptionFilter,
  RelaySubscriptionState,
} from '../../domain/types/relay';
import { getSharedManager } from '../manager';
import type { RelayStreamCallbacks, RelayTransport } from './transport';

interface EmbeddedConnRecord {
  readonly openedAt: number;
  lastActivityAt: number;
}

const activeEmbeddedConnections = new Map<string, Set<EmbeddedConnRecord>>();
const connKey = (namespace: string, nodeId: string): string => `${namespace}\0${nodeId}`;

export class EmbeddedRelayTransport implements RelayTransport {
  private streamUnsub: (() => void) | null = null;
  private activeConn: { key: string; record: EmbeddedConnRecord } | null = null;
  private streamGeneration = 0;
  private closed = false;

  constructor(private readonly dataPath?: string) {}

  private manager() {
    return getSharedManager(this.dataPath);
  }

  registerNode(
    namespace: string,
    nodeId: string,
    info: RelayNodeInfo,
    leaseDurationMs: number,
    inboxMaxLength: number
  ): Promise<RelayNodeState> {
    return this.manager().relayRegisterNode(
      namespace,
      nodeId,
      info,
      leaseDurationMs,
      inboxMaxLength
    );
  }

  heartbeatNode(
    namespace: string,
    nodeId: string,
    leaseDurationMs: number
  ): Promise<RelayHeartbeatResult> {
    return this.manager().relayHeartbeatNode(namespace, nodeId, leaseDurationMs);
  }

  async unregisterNode(namespace: string, nodeId: string): Promise<boolean> {
    this.untrackConn();
    return await this.manager().relayUnregisterNode(namespace, nodeId);
  }

  sweepExpiredNodes(namespace: string): Promise<string[]> {
    return this.manager().relaySweepExpiredNodes(namespace);
  }

  addSubscription(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern: string
  ): Promise<RelayRetainedMessage | null> {
    return this.manager().relaySubscribe(namespace, nodeId, endpointId, pattern);
  }

  removeSubscription(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern?: string
  ): Promise<number> {
    return this.manager().relayUnsubscribe(namespace, nodeId, endpointId, pattern);
  }

  publish(
    namespace: string,
    topic: string,
    data: string,
    opts: RelayPublishOptions
  ): Promise<RelayPublishResult> {
    return this.manager().relayPublish(namespace, topic, data, opts);
  }

  readInbox(
    namespace: string,
    nodeId: string,
    afterSeq = 0,
    limit?: number
  ): Promise<RelayInboxEntry[]> {
    return this.manager().relayReadInbox(namespace, nodeId, afterSeq, limit);
  }

  ackInbox(namespace: string, nodeId: string, upToSeq: number): Promise<number> {
    return this.manager().relayAckInbox(namespace, nodeId, upToSeq);
  }

  deleteRetained(namespace: string, topic: string): Promise<boolean> {
    return this.manager().relayDeleteRetained(namespace, topic);
  }

  getCounts(namespace: string): Promise<RelayCounts> {
    return this.manager().relayGetCounts(namespace);
  }

  getNodes(namespace: string, start = 0, end = -1): Promise<RelayNodeState[]> {
    return this.manager().relayGetNodes(namespace, start, end);
  }

  getSubscriptions(
    namespace: string,
    filter?: RelaySubscriptionFilter,
    start = 0,
    end = -1
  ): Promise<RelaySubscriptionState[]> {
    return this.manager().relayGetSubscriptions(namespace, filter, start, end);
  }

  getPatterns(namespace: string, start = 0, end = -1): Promise<RelayPatternState[]> {
    return this.manager().relayGetPatterns(namespace, start, end);
  }

  getRetained(namespace: string, start = 0, end = -1): Promise<RelayRetainedState[]> {
    return this.manager().relayGetRetained(namespace, start, end);
  }

  async getNodeConnections(namespace: string, nodeId: string): Promise<RelayNodeConnection[]> {
    const set = activeEmbeddedConnections.get(connKey(namespace, nodeId));
    if (!set || set.size === 0) return [];
    const now = Date.now();
    return [...set].map((r) => ({
      address: 'local',
      age: Math.max(0, Math.floor((now - r.openedAt) / 1000)),
      idle: Math.max(0, Math.floor((now - r.lastActivityAt) / 1000)),
    }));
  }

  getNamespaces(): Promise<string[]> {
    return this.manager().relayGetNamespaces();
  }

  async startStream(
    namespace: string,
    nodeId: string,
    afterSeq: number,
    lagThreshold: number,
    callbacks: RelayStreamCallbacks
  ): Promise<void> {
    if (this.closed) return;
    const gen = ++this.streamGeneration;
    this.stopStreamSync();
    const now = Date.now();
    const record: EmbeddedConnRecord = { openedAt: now, lastActivityAt: now };
    const key = connKey(namespace, nodeId);

    let initialDrainDone = false;
    let lastSentSeq = Math.max(0, Math.floor(afterSeq));
    const bufferedEvents: RelayLocalMessageEvent[] = [];
    let bufferedLag: RelayLagInfo | null = null;

    const deliverLive = (ev: RelayLocalMessageEvent): void => {
      if (this.closed || gen !== this.streamGeneration || ev.seq <= lastSentSeq) return;
      lastSentSeq = ev.seq;
      record.lastActivityAt = Date.now();
      callbacks.onMessage(ev);
    };
    const deliverLag = (info: RelayLagInfo): void => {
      if (this.closed || gen !== this.streamGeneration) return;
      record.lastActivityAt = Date.now();
      callbacks.onLag(info);
    };

    const stream = await this.manager().relaySubscribeNodeStream(
      namespace,
      nodeId,
      afterSeq,
      (ev) => {
        if (this.closed || gen !== this.streamGeneration) return;
        if (!initialDrainDone) bufferedEvents.push(ev);
        else deliverLive(ev);
      },
      {
        lagThreshold,
        onLag: (info) => {
          if (this.closed || gen !== this.streamGeneration) return;
          if (!initialDrainDone) bufferedLag = info;
          else deliverLag(info);
        },
        onNodeRemoved: () => {
          if (gen === this.streamGeneration) void this.stopStream();
        },
      }
    );

    if (this.closed || gen !== this.streamGeneration) {
      stream.unsubscribe();
      return;
    }

    let set = activeEmbeddedConnections.get(key);
    if (!set) activeEmbeddedConnections.set(key, (set = new Set()));
    set.add(record);
    this.activeConn = { key, record };
    this.streamUnsub = stream.unsubscribe;

    const initialLagging = stream.backlog >= lagThreshold || stream.dropped > 0;
    for (const entry of stream.initialEntries) {
      if (this.closed || gen !== this.streamGeneration) return;
      if (entry.seq <= lastSentSeq) continue;
      lastSentSeq = entry.seq;
      record.lastActivityAt = Date.now();
      callbacks.onMessage({
        namespace,
        nodeId,
        seq: entry.seq,
        endpointIds: entry.endpointIds,
        message: {
          topic: entry.topic,
          data: entry.data,
          mid: entry.mid,
          ts: entry.ts,
          retained: false,
        },
        backlog: stream.backlog,
        dropped: stream.dropped,
        lagging: initialLagging,
      });
    }
    if (initialLagging) {
      deliverLag({ backlog: stream.backlog, dropped: stream.dropped, threshold: lagThreshold });
    }
    initialDrainDone = true;
    for (const ev of bufferedEvents) deliverLive(ev);
    bufferedEvents.length = 0;
    if (bufferedLag) {
      const lag = bufferedLag;
      bufferedLag = null;
      deliverLag(lag);
    }
  }

  async stopStream(): Promise<void> {
    this.streamGeneration++;
    this.stopStreamSync();
  }

  private stopStreamSync(): void {
    const unsub = this.streamUnsub;
    this.streamUnsub = null;
    unsub?.();
    this.untrackConn();
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.stopStream();
  }

  private untrackConn(): void {
    if (!this.activeConn) return;
    const { key, record } = this.activeConn;
    this.activeConn = null;
    const set = activeEmbeddedConnections.get(key);
    if (!set) return;
    set.delete(record);
    if (set.size === 0) activeEmbeddedConnections.delete(key);
  }
}
