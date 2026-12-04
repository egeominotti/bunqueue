/** Pure multi-node snapshot merger and PostgreSQL cluster peer reconciler for `bunqueue top`. */

import { formatEndpointAddress } from './clusterArgs';
import {
  aggregateClusterLatency,
  maxLatencyP99,
  mergeClusterCrons,
  mergeClusterStorage,
  mergeClusterWebhooks,
  mergeClusterWorkers,
  mergeIndependentQueues,
  mergeIndependentStats,
  sumClusterMemory,
  sumClusterThroughput,
  type NodePollOutcome,
  type OnlineOutcome,
} from './clusterMetrics';
import type { ClusterNodeState, TopClusterNodeRow, TopClusterSummary } from './clusterTypes';
import type { TopOverviewStats, TopSnapshot } from './types';

export type { NodePollOutcome, OnlineOutcome } from './clusterMetrics';

function selfPgNode(snap: TopSnapshot): TopClusterNodeRow | undefined {
  return snap.cluster?.nodes.find((n) => n.isSelf);
}

function detectSharedCluster(online: readonly OnlineOutcome[]): {
  sharedState: boolean;
  namespace: string | null;
} {
  if (online.length === 0) return { sharedState: false, namespace: null };
  const firstNs = online[0].snapshot.cluster?.namespace ?? null;
  const allSharedPg =
    firstNs !== null &&
    online.every(
      (o) => o.snapshot.cluster?.sharedState === true && o.snapshot.cluster.namespace === firstNs
    );
  return { sharedState: allSharedPg, namespace: allSharedPg ? firstNs : null };
}

function dedupeDistinctBrokers(
  online: readonly OnlineOutcome[],
  sharedState: boolean
): readonly OnlineOutcome[] {
  if (!sharedState) return online;
  const seen = new Set<string>();
  const out: OnlineOutcome[] = [];
  for (const item of online) {
    const bid = selfPgNode(item.snapshot)?.brokerId;
    if (bid) {
      if (seen.has(bid)) continue;
      seen.add(bid);
    }
    out.push(item);
  }
  return out;
}

function buildClusterRows(
  outcomes: readonly NodePollOutcome[],
  focusedNodeId: string | null,
  sharedState: boolean,
  namespace: string | null
): readonly TopClusterNodeRow[] {
  const pgPeers = new Map<string, TopClusterNodeRow>();
  for (const o of outcomes) {
    if (!o.ok || !o.snapshot.cluster) continue;
    for (const peer of o.snapshot.cluster.nodes) {
      if (peer.brokerId && !pgPeers.has(peer.brokerId)) pgPeers.set(peer.brokerId, peer);
    }
  }

  const directBrokerIds = new Set<string>();
  const rows: TopClusterNodeRow[] = outcomes.map((o) => {
    const address = formatEndpointAddress(o.endpoint.host, o.endpoint.port);
    if (!o.ok) {
      const brokerId = o.brokerId ?? null;
      if (brokerId) directBrokerIds.add(brokerId);
      return {
        id: o.endpoint.id,
        label: o.endpoint.label,
        address,
        brokerId,
        namespace,
        version: null,
        direct: true,
        status: 'offline',
        isSelf: false,
        focused: focusedNodeId === o.endpoint.id,
        rttMs: null,
        uptimeSec: 0,
        heartbeatAgeMs: null,
        activeLeases: null,
        workers: 0,
        throughput: null,
        latencyP99Ms: null,
        memory: null,
        storageError: null,
        error: o.error,
        queues: null,
      };
    }

    const selfPeer = selfPgNode(o.snapshot);
    const brokerId = selfPeer?.brokerId ?? null;
    if (brokerId) directBrokerIds.add(brokerId);
    const peerInfo = brokerId ? pgPeers.get(brokerId) : undefined;
    const storageError = o.snapshot.storage.error;
    const status: ClusterNodeState =
      o.snapshot.storage.diskFull || storageError ? 'degraded' : 'online';
    return {
      id: o.endpoint.id,
      label: o.endpoint.label,
      address,
      brokerId,
      namespace: o.snapshot.cluster?.namespace ?? namespace,
      version: o.snapshot.serverVersion,
      direct: true,
      status,
      isSelf: false,
      focused: focusedNodeId === o.endpoint.id,
      rttMs: o.rttMs,
      uptimeSec: peerInfo?.uptimeSec ?? o.snapshot.stats.uptime,
      heartbeatAgeMs: peerInfo?.heartbeatAgeMs ?? null,
      activeLeases: peerInfo?.activeLeases ?? null,
      workers: peerInfo?.workers ?? o.snapshot.workers.active,
      throughput: o.snapshot.throughput,
      latencyP99Ms: maxLatencyP99(o.snapshot.latency),
      memory: o.snapshot.memory,
      storageError,
      error: null,
      queues: o.snapshot.queues.length,
    };
  });

  if (sharedState) {
    for (const [brokerId, peer] of pgPeers) {
      if (directBrokerIds.has(brokerId)) continue;
      rows.push({ ...peer, id: `pg:${brokerId}`, direct: false, isSelf: false, focused: false });
    }
  }
  return rows;
}

/** Merge parallel multi-node poll outcomes into a single cluster-aware TopSnapshot. */
export function mergeClusterSnapshots(
  outcomes: readonly NodePollOutcome[],
  focusedNodeId: string | null
): TopSnapshot {
  const online = outcomes.filter((o): o is OnlineOutcome => o.ok);
  if (online.length === 0) {
    const details = outcomes.map((o) => `${o.endpoint.label}: ${o.ok ? 'ok' : o.error}`).join('; ');
    throw new Error(`All cluster nodes unreachable (${details})`);
  }

  const { sharedState, namespace } = detectSharedCluster(online);
  const distinctOnline = dedupeDistinctBrokers(online, sharedState);
  const focusedOutcome = focusedNodeId
    ? outcomes.find((o) => o.endpoint.id === focusedNodeId)
    : undefined;
  const resolvedFocusId = focusedOutcome ? focusedOutcome.endpoint.id : null;
  const clusterRows = buildClusterRows(outcomes, resolvedFocusId, sharedState, namespace);
  const onlineCount = clusterRows.filter(
    (r) => r.status === 'online' || r.status === 'degraded'
  ).length;

  const cluster: TopClusterSummary = {
    mode: 'cluster',
    sharedState,
    namespace,
    focusedNodeId: resolvedFocusId,
    directCount: outcomes.length,
    onlineCount,
    totalCount: clusterRows.length,
    nodes: clusterRows,
  };

  if (focusedOutcome?.ok) {
    return { ...focusedOutcome.snapshot, cluster };
  }

  const primary = distinctOnline[0];
  if (focusedOutcome && !focusedOutcome.ok) {
    const zeroPct = { p50: 0, p95: 0, p99: 0 };
    const now = Date.now();
    return {
      connected: false,
      host: focusedOutcome.endpoint.host,
      port: focusedOutcome.endpoint.port,
      serverVersion: null,
      timestamp: now,
      stats: {
        waiting: 0,
        active: 0,
        delayed: 0,
        completed: 0,
        dlq: 0,
        totalPushed: 0,
        totalPulled: 0,
        totalCompleted: 0,
        totalFailed: 0,
        uptime: 0,
      },
      throughput: { pushPerSec: 0, pullPerSec: 0, completePerSec: 0, failPerSec: 0 },
      latency: {
        averages: { pushMs: 0, pullMs: 0, ackMs: 0 },
        percentiles: { push: zeroPct, pull: zeroPct, ack: zeroPct },
      },
      memory: { heapUsed: 0, heapTotal: 0, rss: 0 },
      storage: {
        diskFull: false,
        error: `Focused node ${focusedOutcome.endpoint.label} offline: ${focusedOutcome.error}`,
        since: now,
      },
      queues: [],
      workers: { total: 0, active: 0, list: [] },
      crons: [],
      webhooks: [],
      cluster,
    };
  }

  const stats: TopOverviewStats = sharedState
    ? {
        ...primary.snapshot.stats,
        uptime: Math.max(0, ...distinctOnline.map((n) => n.snapshot.stats.uptime)),
      }
    : mergeIndependentStats(distinctOnline);

  return {
    connected: true,
    host: `cluster (${onlineCount}/${clusterRows.length})`,
    port: primary.endpoint.port,
    serverVersion: primary.snapshot.serverVersion,
    timestamp: Math.max(...distinctOnline.map((n) => n.snapshot.timestamp)),
    stats,
    throughput: sumClusterThroughput(distinctOnline),
    latency: aggregateClusterLatency(distinctOnline),
    memory: sumClusterMemory(distinctOnline),
    storage: mergeClusterStorage(distinctOnline),
    queues: sharedState ? primary.snapshot.queues : mergeIndependentQueues(distinctOnline),
    workers: sharedState ? primary.snapshot.workers : mergeClusterWorkers(distinctOnline),
    crons: sharedState ? primary.snapshot.crons : mergeClusterCrons(distinctOnline),
    webhooks: mergeClusterWebhooks(distinctOnline),
    cluster,
  };
}
