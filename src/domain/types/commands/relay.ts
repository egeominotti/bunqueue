import type { RelayNodeInfo, RelaySubscriptionFilter } from '../relay';
import type { BaseCommand } from './base';

export interface RelayRegisterNodeCommand extends BaseCommand {
  readonly cmd: 'RelayRegisterNode';
  readonly namespace: string;
  readonly nodeId: string;
  readonly info?: RelayNodeInfo;
  readonly leaseDurationMs: number;
  readonly inboxMaxLength: number;
}

export interface RelayHeartbeatCommand extends BaseCommand {
  readonly cmd: 'RelayHeartbeat';
  readonly namespace: string;
  readonly nodeId: string;
  readonly leaseDurationMs: number;
}

export interface RelayUnregisterNodeCommand extends BaseCommand {
  readonly cmd: 'RelayUnregisterNode';
  readonly namespace: string;
  readonly nodeId: string;
}

export interface RelaySweepNodesCommand extends BaseCommand {
  readonly cmd: 'RelaySweepNodes';
  readonly namespace: string;
}

export interface RelayAddSubscriptionCommand extends BaseCommand {
  readonly cmd: 'RelayAddSubscription';
  readonly namespace: string;
  readonly nodeId: string;
  readonly endpointId: string;
  readonly pattern: string;
}

export interface RelayRemoveSubscriptionCommand extends BaseCommand {
  readonly cmd: 'RelayRemoveSubscription';
  readonly namespace: string;
  readonly nodeId: string;
  readonly endpointId: string;
  readonly pattern?: string;
}

export interface RelayPublishCommand extends BaseCommand {
  readonly cmd: 'RelayPublish';
  readonly namespace: string;
  readonly topic: string;
  readonly data: string;
  readonly retainMs?: number;
  readonly maxSize?: number;
}

export interface RelayReadInboxCommand extends BaseCommand {
  readonly cmd: 'RelayReadInbox';
  readonly namespace: string;
  readonly nodeId: string;
  readonly afterSeq?: number;
  readonly limit?: number;
}

export interface RelayAckCommand extends BaseCommand {
  readonly cmd: 'RelayAck';
  readonly namespace: string;
  readonly nodeId: string;
  readonly upToSeq: number;
}

export interface RelayDeleteRetainedCommand extends BaseCommand {
  readonly cmd: 'RelayDeleteRetained';
  readonly namespace: string;
  readonly topic: string;
}

export interface RelayGetCountsCommand extends BaseCommand {
  readonly cmd: 'RelayGetCounts';
  readonly namespace: string;
}

export interface RelayGetNodesCommand extends BaseCommand {
  readonly cmd: 'RelayGetNodes';
  readonly namespace: string;
  readonly start?: number;
  readonly end?: number;
}

export interface RelayGetSubscriptionsCommand extends BaseCommand {
  readonly cmd: 'RelayGetSubscriptions';
  readonly namespace: string;
  readonly filter?: RelaySubscriptionFilter;
  readonly start?: number;
  readonly end?: number;
}

export interface RelayGetPatternsCommand extends BaseCommand {
  readonly cmd: 'RelayGetPatterns';
  readonly namespace: string;
  readonly start?: number;
  readonly end?: number;
}

export interface RelayGetRetainedCommand extends BaseCommand {
  readonly cmd: 'RelayGetRetained';
  readonly namespace: string;
  readonly start?: number;
  readonly end?: number;
}

export interface RelayGetNamespacesCommand extends BaseCommand {
  readonly cmd: 'RelayGetNamespaces';
}

export interface RelayGetNodeConnectionsCommand extends BaseCommand {
  readonly cmd: 'RelayGetNodeConnections';
  readonly namespace: string;
  readonly nodeId: string;
}
