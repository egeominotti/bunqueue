/** Pure filtered/sorted list selectors and selection clamping for `bunqueue top`. */

import { formatEndpointAddress } from './clusterArgs';
import { maxLatencyP99 } from './clusterMetrics';
import type {
  ActivityEvent,
  CronRow,
  DlqClusterRow,
  QueueJobPreview,
  QueueRow,
  QueueSortField,
  TopClusterNodeRow,
  TopState,
  WebhookRow,
  WorkerRow,
  WorkflowExecutionRow,
} from './types';

function compareQueues(a: QueueRow, b: QueueRow, field: QueueSortField, desc: boolean): number {
  const dir = desc ? -1 : 1;
  if (field === 'name') return a.name.localeCompare(b.name) * dir;
  const diff = (a[field] - b[field]) * dir;
  return diff !== 0 ? diff : a.name.localeCompare(b.name);
}

export function visibleQueues(state: TopState): readonly QueueRow[] {
  const rows = state.snapshot?.queues ?? [];
  const needle = state.filterText.trim().toLowerCase();
  const filtered = needle ? rows.filter((q) => q.name.toLowerCase().includes(needle)) : rows;
  return [...filtered].sort((a, b) => compareQueues(a, b, state.sortField, state.sortDesc));
}

export function visibleWorkers(state: TopState): readonly WorkerRow[] {
  const rows = state.snapshot?.workers.list ?? [];
  const needle = state.filterText.trim().toLowerCase();
  return needle
    ? rows.filter(
        (w) =>
          w.name.toLowerCase().includes(needle) ||
          w.queues.some((q) => q.toLowerCase().includes(needle))
      )
    : rows;
}

export function visibleCrons(state: TopState): readonly CronRow[] {
  const rows = state.snapshot?.crons ?? [];
  const needle = state.filterText.trim().toLowerCase();
  return needle
    ? rows.filter(
        (c) => c.name.toLowerCase().includes(needle) || c.queue.toLowerCase().includes(needle)
      )
    : rows;
}

export function visibleDlqClusters(state: TopState): readonly DlqClusterRow[] {
  const triage = state.dlqTriage;
  if (!triage || (state.dlqQueue && triage.queue !== state.dlqQueue)) return [];
  const rows = triage.clusters;
  const needle = state.filterText.trim().toLowerCase();
  return needle
    ? rows.filter(
        (c) =>
          c.normalizedError.toLowerCase().includes(needle) ||
          c.primaryReason.toLowerCase().includes(needle)
      )
    : rows;
}

export function visibleWebhooks(state: TopState): readonly WebhookRow[] {
  const rows = state.snapshot?.webhooks ?? [];
  const needle = state.filterText.trim().toLowerCase();
  return needle
    ? rows.filter(
        (w) =>
          w.url.toLowerCase().includes(needle) ||
          w.id.toLowerCase().includes(needle) ||
          (w.queue ?? '').toLowerCase().includes(needle)
      )
    : rows;
}

export function visibleActivity(state: TopState): readonly ActivityEvent[] {
  const rows = state.activity;
  const needle = state.filterText.trim().toLowerCase();
  return needle ? rows.filter((e) => e.message.toLowerCase().includes(needle)) : rows;
}

export function visibleWorkflows(state: TopState): readonly WorkflowExecutionRow[] {
  const rows = state.workflows?.executions ?? [];
  const needle = state.filterText.trim().toLowerCase();
  return needle
    ? rows.filter(
        (w) =>
          w.id.toLowerCase().includes(needle) ||
          w.workflowName.toLowerCase().includes(needle) ||
          w.state.toLowerCase().includes(needle) ||
          (w.waitEvent ?? '').toLowerCase().includes(needle)
      )
    : rows;
}

export function allClusterNodes(state: TopState): readonly TopClusterNodeRow[] {
  const snap = state.snapshot;
  if (!snap) return [];
  if (snap.cluster) return snap.cluster.nodes;
  const address = formatEndpointAddress(snap.host, snap.port);
  return [
    {
      id: address,
      label: address,
      address,
      brokerId: null,
      namespace: null,
      version: snap.serverVersion,
      direct: true,
      status: snap.storage.diskFull || snap.storage.error ? 'degraded' : 'online',
      isSelf: true,
      focused: false,
      rttMs: null,
      uptimeSec: snap.stats.uptime,
      heartbeatAgeMs: null,
      activeLeases: null,
      workers: snap.workers.active,
      throughput: snap.throughput,
      latencyP99Ms: maxLatencyP99(snap.latency),
      memory: snap.memory,
      storageError: snap.storage.error,
      error: null,
      queues: snap.queues.length,
    },
  ];
}

export function visibleNodes(state: TopState): readonly TopClusterNodeRow[] {
  const rows = allClusterNodes(state);
  const needle = state.filterText.trim().toLowerCase();
  return needle
    ? rows.filter(
        (n) =>
          n.label.toLowerCase().includes(needle) ||
          (n.brokerId ?? '').toLowerCase().includes(needle) ||
          (n.address ?? '').toLowerCase().includes(needle) ||
          n.status.toLowerCase().includes(needle)
      )
    : rows;
}

export function directOnlineClusterCount(state: TopState): number {
  const c = state.snapshot?.cluster;
  if (!c || c.mode !== 'cluster' || c.focusedNodeId) return 0;
  return c.nodes.filter((n) => n.direct && (n.status === 'online' || n.status === 'degraded'))
    .length;
}

/** Cycle focused node across directly connected nodes (null -> n1 -> n2 -> ... -> null). */
export function nextFocusedNodeId(state: TopState, delta: 1 | -1): string | null | undefined {
  const directNodes = allClusterNodes(state).filter((n) => n.direct);
  if (directNodes.length < 2) return undefined;
  const ids: (string | null)[] = [null, ...directNodes.map((n) => n.id)];
  const curIdx = Math.max(0, ids.indexOf(state.focusedNodeId));
  return ids[(curIdx + delta + ids.length) % ids.length];
}

/** Validate a node focus request (by row or `:node <target>`) against direct cluster capabilities. */
export function resolveNodeFocus(
  state: TopState,
  target: string | TopClusterNodeRow
): { readonly nodeId: string } | { readonly level: 'info' | 'warn'; readonly message: string } {
  let hit: TopClusterNodeRow | undefined;
  if (typeof target === 'string') {
    const nodes = allClusterNodes(state);
    const needle = target.toLowerCase();
    const idx = /^\d+$/.test(target) ? Number.parseInt(target, 10) - 1 : -1;
    hit =
      (idx >= 0 && idx < nodes.length ? nodes[idx] : undefined) ??
      nodes.find(
        (n) =>
          n.id.toLowerCase() === needle ||
          n.label.toLowerCase() === needle ||
          (n.brokerId ?? '').toLowerCase() === needle
      );
    if (!hit) return { level: 'warn', message: `Node "${target}" not found` };
  } else {
    hit = target;
  }
  if (!hit.direct) {
    return {
      level: 'warn',
      message: `Peer "${hit.label}" is PG-discovered; pass --nodes to focus directly`,
    };
  }
  if ((state.snapshot?.cluster?.directCount ?? 1) < 2) {
    return {
      level: 'info',
      message: `Already connected to single direct node "${hit.label}"`,
    };
  }
  return { nodeId: hit.id };
}

export interface InspectJobRow extends QueueJobPreview {
  readonly stateLabel: 'active' | 'waiting' | 'paused' | 'delayed' | 'dlq';
}

export function inspectJobRows(state: TopState): readonly InspectJobRow[] {
  const d = state.inspectData;
  if (!d || (state.inspectQueue && d.name !== state.inspectQueue)) return [];
  return [
    ...d.jobs.active.map((j) => ({ ...j, stateLabel: 'active' as const })),
    ...d.jobs.waiting.map((j) => ({ ...j, stateLabel: 'waiting' as const })),
    ...d.jobs.paused.map((j) => ({ ...j, stateLabel: 'paused' as const })),
    ...d.jobs.delayed.map((j) => ({ ...j, stateLabel: 'delayed' as const })),
    ...d.dlqPreview.map((j) => ({
      id: j.id,
      priority: 0,
      createdAt: j.createdAt,
      runAt: j.createdAt,
      attempts: j.attempts,
      progress: 0,
      stateLabel: 'dlq' as const,
    })),
  ];
}

export function currentListLength(state: TopState): number {
  if (state.view === 'queues') return visibleQueues(state).length;
  if (state.view === 'workers') return visibleWorkers(state).length;
  if (state.view === 'crons') return visibleCrons(state).length;
  if (state.view === 'dlq') return visibleDlqClusters(state).length;
  if (state.view === 'webhooks') return visibleWebhooks(state).length;
  if (state.view === 'workflows') return visibleWorkflows(state).length;
  if (state.view === 'nodes') return visibleNodes(state).length;
  return visibleActivity(state).length;
}

export function clampSelection(state: TopState, preferredIndex?: number): TopState {
  if (state.inspectQueue) {
    const jobCount = inspectJobRows(state).length;
    const jIdx = jobCount === 0 ? 0 : Math.max(0, Math.min(state.inspectJobIndex, jobCount - 1));
    return { ...state, inspectJobIndex: jIdx };
  }
  if (state.view === 'queues') {
    const rows = visibleQueues(state);
    if (rows.length === 0) return { ...state, selectedIndex: 0 };
    if (preferredIndex === undefined && state.selectedQueueName) {
      const idx = rows.findIndex((q) => q.name === state.selectedQueueName);
      if (idx >= 0) return { ...state, selectedIndex: idx };
    }
    const idx = Math.max(0, Math.min(preferredIndex ?? state.selectedIndex, rows.length - 1));
    return { ...state, selectedIndex: idx, selectedQueueName: rows[idx].name };
  }
  const len = currentListLength(state);
  const idx = len === 0 ? 0 : Math.max(0, Math.min(preferredIndex ?? state.selectedIndex, len - 1));
  return { ...state, selectedIndex: idx };
}
