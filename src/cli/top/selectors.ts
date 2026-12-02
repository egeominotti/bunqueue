/** Pure filtered/sorted list selectors and selection clamping for `bunqueue top`. */

import type {
  ActivityEvent,
  CronRow,
  DlqClusterRow,
  QueueJobPreview,
  QueueRow,
  QueueSortField,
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
