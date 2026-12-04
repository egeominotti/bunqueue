/** Multi-node cluster data contracts for `bunqueue top`. */

import type { TopMemory, TopThroughput } from './types';

export interface TopNodeEndpoint {
  readonly id: string;
  readonly label: string;
  readonly host: string;
  readonly port: number;
}

export type ClusterNodeState = 'online' | 'degraded' | 'stale' | 'offline';

export interface TopClusterNodeRow {
  readonly id: string;
  readonly label: string;
  readonly address: string | null;
  readonly brokerId: string | null;
  readonly namespace: string | null;
  readonly version: string | null;
  readonly direct: boolean;
  readonly status: ClusterNodeState;
  readonly isSelf: boolean;
  readonly focused: boolean;
  readonly rttMs: number | null;
  readonly uptimeSec: number;
  readonly heartbeatAgeMs: number | null;
  readonly activeLeases: number | null;
  readonly workers: number;
  readonly throughput: TopThroughput | null;
  readonly latencyP99Ms: number | null;
  readonly memory: TopMemory | null;
  readonly storageError: string | null;
  readonly error: string | null;
  readonly queues: number | null;
}

export interface TopClusterSummary {
  readonly mode: 'cluster' | 'postgres-peers' | 'standalone';
  readonly sharedState: boolean;
  readonly namespace: string | null;
  readonly focusedNodeId: string | null;
  readonly directCount: number;
  readonly onlineCount: number;
  readonly totalCount: number;
  readonly nodes: readonly TopClusterNodeRow[];
}
