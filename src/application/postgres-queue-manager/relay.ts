import {
  validateNonNegativeInt,
  validatePositiveInt,
  validateRelayId,
} from '../../domain/relay/topicMatcher';
import {
  RelayError,
  RelayErrorCode,
  type RelayCounts,
  type RelayHeartbeatResult,
  type RelayInboxEntry,
  type RelayLocalListenerOptions,
  type RelayLocalNodeListener,
  type RelayLocalMessageEvent,
  type RelayNodeInfo,
  type RelayNodeState,
  type RelayPatternState,
  type RelayPublishOptions,
  type RelayPublishResult,
  type RelayRetainedMessage,
  type RelayRetainedState,
  type RelaySubscriptionFilter,
  type RelaySubscriptionState,
} from '../../domain/types/relay';
import type { RelayNodeStreamSubscription } from '../queue-manager/relay';
import { PostgresQueueManagerServices } from './services';

type Num = string | number;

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

/** Durable PostgreSQL-backed HA Relay operations routed through PostgresQueueStore + PostgresRelayHub. */
export class PostgresQueueManagerRelay extends PostgresQueueManagerServices {
  override relayRegisterNode(
    namespace: string,
    nodeId: string,
    info: RelayNodeInfo,
    leaseDurationMs: number,
    inboxMaxLength: number
  ): Promise<RelayNodeState> {
    return this.runReadyOp(() =>
      this.postgresStore.relayRegisterNode(namespace, nodeId, info, leaseDurationMs, inboxMaxLength)
    );
  }

  override relayHeartbeatNode(
    namespace: string,
    nodeId: string,
    leaseDurationMs: number
  ): Promise<RelayHeartbeatResult> {
    return this.runReadyOp(
      () => this.postgresStore.relayHeartbeatNode(namespace, nodeId, leaseDurationMs),
      'critical'
    );
  }

  override async relayUnregisterNode(namespace: string, nodeId: string): Promise<boolean> {
    const removed = await this.runReadyOp(
      () => this.postgresStore.relayUnregisterNode(namespace, nodeId),
      'critical'
    );
    if (removed) this.pgRelayHub?.evictNode(namespace, nodeId);
    return removed;
  }

  override async relaySweepExpiredNodes(namespace: string): Promise<string[]> {
    const swept = await this.runReadyOp(() => this.postgresStore.relaySweepExpiredNodes(namespace));
    for (const nodeId of swept) this.pgRelayHub?.evictNode(namespace, nodeId);
    return swept;
  }

  override relaySubscribe(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern: string
  ): Promise<RelayRetainedMessage | null> {
    return this.runReadyOp(() =>
      this.postgresStore.relaySubscribe(namespace, nodeId, endpointId, pattern)
    );
  }

  override relayUnsubscribe(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern?: string
  ): Promise<number> {
    return this.runReadyOp(() =>
      this.postgresStore.relayUnsubscribe(namespace, nodeId, endpointId, pattern)
    );
  }

  override relayPublish(
    namespace: string,
    topic: string,
    serializedData: string,
    opts: RelayPublishOptions
  ): Promise<RelayPublishResult> {
    return this.runReadyOp(() =>
      this.postgresStore.relayPublish(namespace, topic, serializedData, {
        retainMs: opts.retainMs,
        maxSize: opts.maxSize,
        ts: opts.ts,
      })
    );
  }

  override relayReadInbox(
    namespace: string,
    nodeId: string,
    afterSeq = 0,
    limit?: number
  ): Promise<RelayInboxEntry[]> {
    return this.runReadyOp(() =>
      this.postgresStore.relayReadInbox(namespace, nodeId, afterSeq, limit)
    );
  }

  override relayAckInbox(namespace: string, nodeId: string, upToSeq: number): Promise<number> {
    return this.runReadyOp(
      () => this.postgresStore.relayAckInbox(namespace, nodeId, upToSeq),
      'critical'
    );
  }

  override relayDeleteRetained(namespace: string, topic: string): Promise<boolean> {
    return this.runReadyOp(() => this.postgresStore.relayDeleteRetained(namespace, topic));
  }

  override relayGetCounts(namespace: string): Promise<RelayCounts> {
    return this.runReadyOp(() => this.postgresStore.relayGetCounts(namespace));
  }

  override relayGetNodes(namespace: string, start = 0, end = -1): Promise<RelayNodeState[]> {
    return this.runReadyOp(() => this.postgresStore.relayGetNodes(namespace, start, end));
  }

  override relayGetSubscriptions(
    namespace: string,
    filter?: RelaySubscriptionFilter,
    start = 0,
    end = -1
  ): Promise<RelaySubscriptionState[]> {
    return this.runReadyOp(() =>
      this.postgresStore.relayGetSubscriptions(namespace, filter, start, end)
    );
  }

  override relayGetPatterns(namespace: string, start = 0, end = -1): Promise<RelayPatternState[]> {
    return this.runReadyOp(() => this.postgresStore.relayGetPatterns(namespace, start, end));
  }

  override relayGetRetained(namespace: string, start = 0, end = -1): Promise<RelayRetainedState[]> {
    return this.runReadyOp(() => this.postgresStore.relayGetRetained(namespace, start, end));
  }

  override relayGetNamespaces(): Promise<string[]> {
    return this.runReadyOp(() => this.postgresStore.relayGetNamespaces());
  }

  override async relaySubscribeNodeStream(
    namespace: string,
    nodeId: string,
    afterSeq: number,
    listener: RelayLocalNodeListener,
    options?: Omit<RelayLocalListenerOptions<string>, 'deserialize'>
  ): Promise<RelayNodeStreamSubscription> {
    return await this.runReadyOp(async () => {
      validateRelayId(namespace, 'namespace');
      validateRelayId(nodeId, 'nodeId');
      validateNonNegativeInt(afterSeq, 'afterSeq');
      if (options?.lagThreshold !== undefined) {
        validatePositiveInt(options.lagThreshold, 'lagThreshold');
      }
      const ctx = this.postgresStore.context;
      const [row] = await ctx.sql<Array<{ inbox_max_length: number; dropped: Num; backlog: Num }>>`
        SELECT n.inbox_max_length, n.dropped,
          (SELECT COUNT(*)::bigint FROM bunqueue_relay_inbox AS i
           WHERE i.namespace = n.namespace AND i.relay_namespace = n.relay_namespace
             AND i.node_id = n.node_id) AS backlog
        FROM bunqueue_relay_nodes AS n
        WHERE n.namespace = ${ctx.config.namespace}
          AND n.relay_namespace = ${namespace}
          AND n.node_id = ${nodeId}
      `;
      if (!row) {
        throw new RelayError(RelayErrorCode.NodeNotRegistered, `node "${nodeId}" missing`);
      }

      const inboxMaxLength = Math.max(1, Number(row.inbox_max_length));
      const initialBacklog = Number(row.backlog);
      let observedDropped = Number(row.dropped);
      const threshold = options?.lagThreshold ?? Math.max(1, Math.floor(inboxMaxLength / 2));

      let live = false;
      const captured: RelayInboxEntry[] = [];

      const { unsubscribe } = await this.ensurePgRelayHub().subscribeNode(
        namespace,
        nodeId,
        (entry, meta) => {
          if (!live) {
            captured.push(entry);
            if (meta.dropped > observedDropped) observedDropped = meta.dropped;
            return;
          }
          const authoritativeDropped = Math.max(observedDropped, meta.dropped);
          const droppedDelta = authoritativeDropped - observedDropped;
          observedDropped = authoritativeDropped;
          const backlog = meta.backlog;
          const lagging = backlog >= threshold || droppedDelta > 0;
          const event: RelayLocalMessageEvent = {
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
            backlog,
            dropped: observedDropped,
            lagging,
          };
          invokeIsolated(() => listener(event));
          if (lagging && options?.onLag) {
            invokeIsolated(() => options.onLag!({ backlog, dropped: observedDropped, threshold }));
          }
        },
        { afterSeq, autoAck: false, onNodeRemoved: options?.onNodeRemoved }
      );
      live = true;
      return {
        initialEntries: captured,
        backlog: initialBacklog,
        dropped: observedDropped,
        unsubscribe,
      };
    });
  }
}
