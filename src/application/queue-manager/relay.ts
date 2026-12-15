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
  type RelayListener,
  type RelayLocalListenerOptions,
  type RelayLocalNodeListener,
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
import type { BufferedJobEvent } from '../eventsManager';
import { QueueManagerServices } from './services';

export interface RelayNodeStreamSubscription {
  readonly initialEntries: RelayInboxEntry[];
  readonly backlog: number;
  readonly dropped: number;
  readonly unsubscribe: () => void;
}

/** Native BullMQ v6 Relay engine operations and async event-replay bridge on QueueManager. */
export class QueueManagerRelay extends QueueManagerServices {
  async getEventsSinceAsync(
    queue: string,
    lastEventId: string,
    limit?: number
  ): Promise<BufferedJobEvent[]> {
    const events = this.eventsManager.getEventsSince(queue, lastEventId);
    return limit !== undefined && limit >= 0 ? events.slice(0, limit) : events;
  }

  async relayRegisterNode(
    namespace: string,
    nodeId: string,
    info: RelayNodeInfo,
    leaseDurationMs: number,
    inboxMaxLength: number
  ): Promise<RelayNodeState> {
    return this.relayManager.registerNode(namespace, nodeId, info, leaseDurationMs, inboxMaxLength);
  }

  async relayHeartbeatNode(
    namespace: string,
    nodeId: string,
    leaseDurationMs: number
  ): Promise<RelayHeartbeatResult> {
    return this.relayManager.heartbeatNode(namespace, nodeId, leaseDurationMs);
  }

  async relayUnregisterNode(namespace: string, nodeId: string): Promise<boolean> {
    return this.relayManager.unregisterNode(namespace, nodeId);
  }

  async relaySweepExpiredNodes(namespace: string): Promise<string[]> {
    return this.relayManager.sweepExpiredNodes(namespace);
  }

  async relaySubscribe(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern: string
  ): Promise<RelayRetainedMessage | null> {
    return this.relayManager.subscribe(namespace, nodeId, endpointId, pattern);
  }

  async relayUnsubscribe(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern?: string
  ): Promise<number> {
    return this.relayManager.unsubscribe(namespace, nodeId, endpointId, pattern);
  }

  async relayPublish(
    namespace: string,
    topic: string,
    serializedData: string,
    opts: RelayPublishOptions
  ): Promise<RelayPublishResult> {
    return this.relayManager.publish(namespace, topic, serializedData, opts);
  }

  async relayReadInbox(
    namespace: string,
    nodeId: string,
    afterSeq = 0,
    limit?: number
  ): Promise<RelayInboxEntry[]> {
    return this.relayManager.readInbox(namespace, nodeId, afterSeq, limit);
  }

  async relayAckInbox(namespace: string, nodeId: string, upToSeq: number): Promise<number> {
    return this.relayManager.ackInbox(namespace, nodeId, upToSeq);
  }

  async relayDeleteRetained(namespace: string, topic: string): Promise<boolean> {
    return this.relayManager.deleteRetained(namespace, topic);
  }

  async relayGetCounts(namespace: string): Promise<RelayCounts> {
    return this.relayManager.getCounts(namespace);
  }

  async relayGetNodes(namespace: string, start = 0, end = -1): Promise<RelayNodeState[]> {
    return this.relayManager.getNodes(namespace, start, end);
  }

  async relayGetSubscriptions(
    namespace: string,
    filter?: RelaySubscriptionFilter,
    start = 0,
    end = -1
  ): Promise<RelaySubscriptionState[]> {
    return this.relayManager.getSubscriptions(namespace, filter, start, end);
  }

  async relayGetPatterns(namespace: string, start = 0, end = -1): Promise<RelayPatternState[]> {
    return this.relayManager.getPatterns(namespace, start, end);
  }

  async relayGetRetained(namespace: string, start = 0, end = -1): Promise<RelayRetainedState[]> {
    return this.relayManager.getRetained(namespace, start, end);
  }

  async relayGetNamespaces(): Promise<string[]> {
    return this.relayManager.getNamespaces();
  }

  relayAddNodeListener(
    namespace: string,
    nodeId: string,
    listener: RelayLocalNodeListener,
    options?: Omit<RelayLocalListenerOptions<string>, 'deserialize'>
  ): () => void {
    return this.relayManager.addNodeListener(namespace, nodeId, listener, options);
  }

  relayAddEndpointListener<T = unknown>(
    namespace: string,
    nodeId: string,
    endpointId: string,
    listener: RelayListener<T>,
    options?: RelayLocalListenerOptions<T>
  ): () => void {
    return this.relayManager.addEndpointListener(namespace, nodeId, endpointId, listener, options);
  }

  async relaySubscribeNodeStream(
    namespace: string,
    nodeId: string,
    afterSeq: number,
    listener: RelayLocalNodeListener,
    options?: Omit<RelayLocalListenerOptions<string>, 'deserialize'>
  ): Promise<RelayNodeStreamSubscription> {
    validateRelayId(namespace, 'namespace');
    validateRelayId(nodeId, 'nodeId');
    validateNonNegativeInt(afterSeq, 'afterSeq');
    if (options?.lagThreshold !== undefined) {
      validatePositiveInt(options.lagThreshold, 'lagThreshold');
    }
    const node = this.relayManager.getNodes(namespace).find((n) => n.id === nodeId);
    if (!node) {
      throw new RelayError(RelayErrorCode.NodeNotRegistered, `node "${nodeId}" missing`);
    }
    const unsubscribe = this.relayManager.addNodeListener(namespace, nodeId, listener, options);
    const initialEntries = this.relayManager.readInbox(namespace, nodeId, afterSeq);
    return { initialEntries, backlog: node.backlog, dropped: node.dropped, unsubscribe };
  }
}
