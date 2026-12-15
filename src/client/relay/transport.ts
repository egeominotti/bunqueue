/** Transport contract shared by EmbeddedRelayTransport and TcpRelayTransport. */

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

export interface RelayStreamCallbacks {
  readonly onMessage: (event: RelayLocalMessageEvent) => void;
  readonly onLag: (info: RelayLagInfo) => void;
  readonly onNodeNotRegistered: () => void;
  readonly onError: (error: Error) => void;
}

export interface RelayTransport {
  registerNode(
    namespace: string,
    nodeId: string,
    info: RelayNodeInfo,
    leaseDurationMs: number,
    inboxMaxLength: number
  ): Promise<RelayNodeState>;
  heartbeatNode(
    namespace: string,
    nodeId: string,
    leaseDurationMs: number
  ): Promise<RelayHeartbeatResult>;
  unregisterNode(namespace: string, nodeId: string): Promise<boolean>;
  sweepExpiredNodes(namespace: string): Promise<string[]>;
  addSubscription(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern: string
  ): Promise<RelayRetainedMessage | null>;
  removeSubscription(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern?: string
  ): Promise<number>;
  publish(
    namespace: string,
    topic: string,
    data: string,
    opts: RelayPublishOptions
  ): Promise<RelayPublishResult>;
  readInbox(
    namespace: string,
    nodeId: string,
    afterSeq?: number,
    limit?: number
  ): Promise<RelayInboxEntry[]>;
  ackInbox(namespace: string, nodeId: string, upToSeq: number): Promise<number>;
  deleteRetained(namespace: string, topic: string): Promise<boolean>;
  getCounts(namespace: string): Promise<RelayCounts>;
  getNodes(namespace: string, start?: number, end?: number): Promise<RelayNodeState[]>;
  getSubscriptions(
    namespace: string,
    filter?: RelaySubscriptionFilter,
    start?: number,
    end?: number
  ): Promise<RelaySubscriptionState[]>;
  getPatterns(namespace: string, start?: number, end?: number): Promise<RelayPatternState[]>;
  getRetained(namespace: string, start?: number, end?: number): Promise<RelayRetainedState[]>;
  getNodeConnections(namespace: string, nodeId: string): Promise<RelayNodeConnection[]>;
  getNamespaces(): Promise<string[]>;
  startStream(
    namespace: string,
    nodeId: string,
    afterSeq: number,
    lagThreshold: number,
    callbacks: RelayStreamCallbacks
  ): Promise<void>;
  stopStream(): Promise<void>;
  close(): Promise<void>;
}
