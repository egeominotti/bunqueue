/** Pure top-level state machine and reducer for `bunqueue top`. */

import { diffSnapshotEvents, prependActivity } from './activity';
import { handleFilterKey, handleInputPromptKey, type ReduceResult } from './prompts';
import {
  clampSelection,
  directOnlineClusterCount,
  nextFocusedNodeId,
  visibleQueues,
} from './selectors';
import { nextTheme } from './themes';
import type {
  KeyEvent,
  QueueSortField,
  TopCliOptions,
  TopSnapshot,
  TopState,
  TopView,
} from './types';
import {
  handleJobInspectKey,
  handleQueueKey,
  handleViewActionKey,
  moveListSelection,
} from './viewKeys';

export { parseKeyChunk } from './keys';
export {
  allClusterNodes,
  inspectJobRows,
  visibleActivity,
  visibleCrons,
  visibleDlqClusters,
  visibleNodes,
  visibleQueues,
  visibleWebhooks,
  visibleWorkers,
  visibleWorkflows,
} from './selectors';

export const MAX_SPARKLINE_HISTORY = 80;

const VIEWS: readonly TopView[] = [
  'queues',
  'workers',
  'crons',
  'dlq',
  'webhooks',
  'activity',
  'workflows',
  'nodes',
];
const SORT_ORDER: readonly QueueSortField[] = ['dlq', 'waiting', 'active', 'delayed', 'name'];
const SPEED_STEPS: readonly number[] = [200, 500, 1000, 2000, 5000];

function pushBounded(series: readonly number[], value: number): readonly number[] {
  const safe = Number.isFinite(value) && value >= 0 ? value : 0;
  const next = [...series, safe];
  return next.length > MAX_SPARKLINE_HISTORY
    ? next.slice(next.length - MAX_SPARKLINE_HISTORY)
    : next;
}

export function createInitialState(options: TopCliOptions): TopState {
  return {
    options,
    snapshot: null,
    history: { push: [], pull: [], complete: [], fail: [] },
    queueDeltas: Object.create(null) as Record<string, number>,
    activity: [],
    tickCount: 0,
    intervalMs: options.intervalMs,
    theme: options.theme,
    showSplit: true,
    view: options.view,
    sortField: 'dlq',
    sortDesc: true,
    selectedIndex: 0,
    inspectJobIndex: 0,
    selectedQueueName: options.queue ?? null,
    filterActive: false,
    filterText: '',
    frozen: false,
    showHelp: false,
    inspectQueue: null,
    inspectData: null,
    inspectJobId: null,
    inspectJobData: null,
    workflows: null,
    inspectWorkflowId: null,
    inspectWorkflowData: null,
    dlqQueue: options.queue ?? null,
    dlqTriage: null,
    inputPrompt: null,
    confirm: null,
    notice: null,
    reconnecting: false,
    lastError: null,
    focusedNodeId: null,
  };
}

/** Merge a newly polled snapshot into state, advancing Braille history, deltas, and activity feed. */
export function applySnapshot(state: TopState, snapshot: TopSnapshot): TopState {
  const { events, queueDeltas } = diffSnapshotEvents(state.snapshot, snapshot);
  return clampSelection({
    ...state,
    snapshot,
    focusedNodeId: snapshot.cluster ? snapshot.cluster.focusedNodeId : state.focusedNodeId,
    queueDeltas,
    activity: prependActivity(state.activity, events),
    tickCount: state.tickCount + 1,
    reconnecting: !snapshot.connected,
    lastError: snapshot.connected ? null : (snapshot.storage.error ?? 'Node offline'),
    history: {
      push: pushBounded(state.history.push, snapshot.throughput.pushPerSec),
      pull: pushBounded(state.history.pull, snapshot.throughput.pullPerSec),
      complete: pushBounded(state.history.complete, snapshot.throughput.completePerSec),
      fail: pushBounded(state.history.fail, snapshot.throughput.failPerSec),
    },
  });
}

function switchView(state: TopState, view: TopView): ReduceResult {
  const activeQueue =
    state.selectedQueueName ??
    state.dlqQueue ??
    visibleQueues(state)[0]?.name ??
    state.options.queue ??
    null;
  const nextDlqQueue = view === 'dlq' ? activeQueue : state.dlqQueue;
  const next = clampSelection(
    {
      ...state,
      view,
      inspectQueue: null,
      inspectData: null,
      inspectJobId: null,
      inspectJobData: null,
      inspectWorkflowId: null,
      inspectWorkflowData: null,
      selectedIndex: 0,
      dlqQueue: nextDlqQueue,
      dlqTriage: view === 'dlq' && nextDlqQueue !== state.dlqTriage?.queue ? null : state.dlqTriage,
    },
    0
  );
  const action =
    view === 'dlq' && activeQueue
      ? ({ type: 'load-dlq', queue: activeQueue } as const)
      : view === 'workflows'
        ? ({ type: 'load-workflows' } as const)
        : null;
  return { state: next, action };
}

function cycleThemeResult(state: TopState): ReduceResult {
  const theme = nextTheme(state.theme);
  return {
    state: { ...state, theme, notice: { level: 'info', text: `Theme: ${theme}`, at: Date.now() } },
    action: null,
  };
}

function handleJobOverlayKey(state: TopState, key: KeyEvent): ReduceResult {
  if (key.name === 'space') return { state: { ...state, frozen: !state.frozen }, action: null };
  if (key.name === 'char') {
    if (key.char === 'q') return { state, action: { type: 'quit' } };
    if (key.char === 'r') return { state, action: { type: 'refresh' } };
    if (key.char === '?') return { state: { ...state, showHelp: true }, action: null };
    if (key.char === 't') return cycleThemeResult(state);
  }
  return handleJobInspectKey(state, key) ?? { state, action: null };
}

function stepInterval(state: TopState, faster: boolean): ReduceResult {
  let idx = SPEED_STEPS.findIndex((ms) => ms >= state.intervalMs);
  if (idx < 0) idx = SPEED_STEPS.length - 1;
  const nextMs =
    SPEED_STEPS[faster ? Math.max(0, idx - 1) : Math.min(SPEED_STEPS.length - 1, idx + 1)];
  return {
    state: {
      ...state,
      intervalMs: nextMs,
      notice: { level: 'info', text: `Refresh interval: ${nextMs}ms`, at: Date.now() },
    },
    action: { type: 'set-interval', intervalMs: nextMs },
  };
}

/** Pure keypress reducer returning next state and optional async side-effect action. */
export function reduceKey(state: TopState, key: KeyEvent): ReduceResult {
  if (key.name === 'ctrl-c') return { state, action: { type: 'quit' } };
  if (state.confirm) {
    if (key.name === 'char' && (key.char === 'y' || key.char === 'Y')) {
      return { state: { ...state, confirm: null }, action: state.confirm.action };
    }
    if (key.name === 'escape' || (key.name === 'char' && (key.char === 'n' || key.char === 'N'))) {
      return { state: { ...state, confirm: null }, action: null };
    }
    return { state, action: null };
  }
  if (state.inputPrompt) return handleInputPromptKey(state, key);
  if (state.filterActive) return handleFilterKey(state, key);
  if (state.showHelp) {
    if (key.name === 'escape' || (key.name === 'char' && (key.char === '?' || key.char === 'q'))) {
      return { state: { ...state, showHelp: false }, action: null };
    }
    return { state, action: null };
  }

  if (key.name === 'escape' || key.name === 'backspace') {
    if (state.inspectJobId)
      return { state: { ...state, inspectJobId: null, inspectJobData: null }, action: null };
    if (state.inspectWorkflowId) {
      return {
        state: { ...state, inspectWorkflowId: null, inspectWorkflowData: null },
        action: null,
      };
    }
    if (state.inspectQueue)
      return { state: { ...state, inspectQueue: null, inspectData: null }, action: null };
    if (state.filterText)
      return { state: clampSelection({ ...state, filterText: '' }, 0), action: null };
    if (state.focusedNodeId) {
      return { state, action: { type: 'focus-node', nodeId: null } };
    }
    if (state.view === 'dlq') return switchView(state, 'queues');
    return { state, action: null };
  }

  if (state.inspectJobId) return handleJobOverlayKey(state, key);

  if (key.name === 'tab' || key.name === 'shift-tab') {
    const idx = VIEWS.indexOf(state.view);
    const next = VIEWS[(idx + (key.name === 'tab' ? 1 : VIEWS.length - 1)) % VIEWS.length];
    return switchView(state, next);
  }
  if (key.name === 'space') return { state: { ...state, frozen: !state.frozen }, action: null };

  if (key.name === 'char') {
    if (key.char === 'q') return { state, action: { type: 'quit' } };
    if (key.char === '?') return { state: { ...state, showHelp: true }, action: null };
    if (key.char === 'r') return { state, action: { type: 'refresh' } };
    if (key.char === '/') return { state: { ...state, filterActive: true }, action: null };
    if (key.char === ':') {
      return {
        state: { ...state, inputPrompt: { kind: 'command', label: ':', value: '' } },
        action: null,
      };
    }
    if (key.char === 't') return cycleThemeResult(state);
    if (key.char === 'v') return { state: { ...state, showSplit: !state.showSplit }, action: null };
    if (key.char === '+' || key.char === '=') return stepInterval(state, true);
    if (key.char === '-' || key.char === '_') return stepInterval(state, false);
    if (key.char === '[' || key.char === ']') {
      const nextNode = nextFocusedNodeId(state, key.char === ']' ? 1 : -1);
      if (nextNode !== undefined)
        return { state, action: { type: 'focus-node', nodeId: nextNode } };
    }
    if (key.char === 'M') {
      const n = directOnlineClusterCount(state);
      const message =
        n > 1 ? `Compact memory on ${n} online nodes? [y/N]` : 'Compact broker memory now? [y/N]';
      return {
        state: { ...state, confirm: { message, action: { type: 'compact-memory' } } },
        action: null,
      };
    }
    const digit = Number(key.char);
    if (digit >= 1 && digit <= VIEWS.length) return switchView(state, VIEWS[digit - 1]);
    if (key.char === 's' && state.view === 'queues' && !state.inspectQueue) {
      const sortField = SORT_ORDER[(SORT_ORDER.indexOf(state.sortField) + 1) % SORT_ORDER.length];
      return {
        state: clampSelection({ ...state, sortField, sortDesc: sortField !== 'name' }),
        action: null,
      };
    }
    if (key.char === 'S' && state.view === 'queues' && !state.inspectQueue) {
      return { state: clampSelection({ ...state, sortDesc: !state.sortDesc }), action: null };
    }
  }

  if (state.view === 'queues') {
    const handled = handleQueueKey(state, key);
    if (handled) return handled;
  } else {
    const handled = handleViewActionKey(state, key);
    if (handled) return handled;
  }

  if (!state.inspectQueue && !state.inspectWorkflowId) {
    const moved = moveListSelection(state, key);
    if (moved) return { state: moved, action: null };
  }
  return { state, action: null };
}
