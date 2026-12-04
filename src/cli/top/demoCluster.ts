/** Realistic 3-node PostgreSQL cluster simulation helper for `bunqueue top --demo`. */

import type { TopClusterNodeRow, TopClusterSummary } from './clusterTypes';
import type { TopMemory, TopThroughput, WorkerRow } from './types';

export interface DemoClusterInput {
  readonly tick: number;
  readonly version: string;
  readonly uptimeSec: number;
  readonly totalThroughput: TopThroughput;
  readonly totalMemory: TopMemory;
  readonly totalActive: number;
  readonly queueCount: number;
  readonly focusedNodeId: string | null;
}

export interface DemoClusterOutput {
  readonly cluster: TopClusterSummary;
  readonly effectiveThroughput: TopThroughput;
  readonly effectiveMemory: TopMemory;
  readonly effectiveHost: string;
}

const DEMO_NODES = [
  { id: 'bq-eu-1', host: '10.30.0.71', port: 6789, weight: 0.38, rttBase: 2, p99Base: 1.9 },
  { id: 'bq-eu-2', host: '10.30.0.72', port: 6789, weight: 0.34, rttBase: 3, p99Base: 2.3 },
  { id: 'bq-eu-3', host: '10.30.0.73', port: 6789, weight: 0.28, rttBase: 4, p99Base: 2.6 },
] as const;

function round1(value: number): number {
  return Math.round(value * 10) / 10;
}

/** Build a live 3-node cluster summary and optionally scope metrics to a focused demo node. */
export function buildDemoClusterSnapshot(input: DemoClusterInput): DemoClusterOutput {
  const { tick, version, uptimeSec, totalThroughput, totalMemory, totalActive, queueCount } = input;
  const focusedId = DEMO_NODES.some((n) => n.id === input.focusedNodeId)
    ? input.focusedNodeId
    : null;

  let remainingLeases = totalActive;
  const nodes: TopClusterNodeRow[] = DEMO_NODES.map((spec, idx) => {
    const drift =
      idx === 0
        ? 0.03 * Math.sin(tick * 0.5)
        : idx === 1
          ? -0.02 * Math.sin(tick * 0.5)
          : -0.01 * Math.sin(tick * 0.5);
    const share = Math.max(0.15, spec.weight + drift);
    const leases =
      idx === DEMO_NODES.length - 1
        ? Math.max(0, remainingLeases)
        : Math.min(remainingLeases, Math.max(0, Math.round(totalActive * share)));
    remainingLeases -= leases;

    const throughput: TopThroughput = {
      pushPerSec: round1(totalThroughput.pushPerSec * share),
      pullPerSec: round1(totalThroughput.pullPerSec * share),
      completePerSec: round1(totalThroughput.completePerSec * share),
      failPerSec: round1(totalThroughput.failPerSec * share),
    };
    const memory: TopMemory = {
      heapUsed: Math.max(16, Math.round(totalMemory.heapUsed * (0.85 + share))),
      heapTotal: totalMemory.heapTotal,
      rss: Math.max(40, Math.round(totalMemory.rss * (0.85 + share))),
    };

    return {
      id: spec.id,
      label: spec.id,
      address: `${spec.host}:${spec.port}`,
      brokerId: spec.id,
      namespace: 'production',
      version,
      direct: true,
      status: 'online',
      isSelf: idx === 0,
      focused: focusedId === spec.id,
      rttMs: spec.rttBase + ((tick + idx) % 3),
      uptimeSec: Math.max(60, uptimeSec - idx * 420),
      heartbeatAgeMs: 400 + ((tick * 130 + idx * 210) % 900),
      activeLeases: leases,
      workers: idx === 0 ? 2 : 1,
      throughput,
      latencyP99Ms: round1(spec.p99Base + ((tick + idx) % 4) * 0.2),
      memory,
      storageError: null,
      error: null,
      queues: queueCount,
    };
  });

  const focusedNode = focusedId ? nodes.find((n) => n.id === focusedId) : undefined;
  const totalClusterMemory: TopMemory = {
    heapUsed: nodes.reduce((s, n) => s + (n.memory?.heapUsed ?? 0), 0),
    heapTotal: nodes.reduce((s, n) => s + (n.memory?.heapTotal ?? 0), 0),
    rss: nodes.reduce((s, n) => s + (n.memory?.rss ?? 0), 0),
  };

  return {
    cluster: {
      mode: 'cluster',
      sharedState: true,
      namespace: 'production',
      focusedNodeId: focusedId,
      directCount: nodes.length,
      onlineCount: nodes.length,
      totalCount: nodes.length,
      nodes,
    },
    effectiveThroughput: focusedNode?.throughput ?? totalThroughput,
    effectiveMemory: focusedNode?.memory ?? totalClusterMemory,
    effectiveHost: focusedNode ? focusedNode.id : `demo-cluster (${nodes.length}/${nodes.length})`,
  };
}

/** Synthesize demo worker rows across demo queues. */
export function buildDemoWorkers(
  now: number,
  tick: number,
  activeFor: (queue: string) => number
): WorkerRow[] {
  return [
    {
      id: 'w-eu-1',
      name: 'worker-eu-billing-1',
      queues: ['billing-webhooks'],
      lastSeen: now - 1200,
      activeJobs: activeFor('billing-webhooks'),
      processedJobs: 62_400 + tick * 18,
      failedJobs: 49,
    },
    {
      id: 'w-eu-2',
      name: 'worker-eu-mailer-2',
      queues: ['emails-transactional', 'audit-export'],
      lastSeen: now - 800,
      activeJobs: activeFor('emails-transactional'),
      processedJobs: 91_200 + tick * 24,
      failedJobs: 3,
    },
    {
      id: 'w-ai-1',
      name: 'worker-agent-gpu-1',
      queues: ['ai-agent-runs'],
      lastSeen: now - 2100,
      activeJobs: activeFor('ai-agent-runs'),
      processedJobs: 18_300 + tick * 7,
      failedJobs: 2,
    },
    {
      id: 'w-pdf-old',
      name: 'worker-pdf-standby',
      queues: ['pdf-render'],
      lastSeen: now - 48_000,
      activeJobs: 0,
      processedJobs: 11_000,
      failedJobs: 0,
    },
  ];
}
