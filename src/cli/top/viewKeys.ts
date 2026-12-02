/** View-specific key handlers and list navigation for `bunqueue top`. */

import { safeLabel } from './dlqCluster';
import type { ReduceResult } from './prompts';
import {
  clampSelection,
  currentListLength,
  inspectJobRows,
  visibleCrons,
  visibleDlqClusters,
  visibleQueues,
  visibleWebhooks,
} from './selectors';
import type { KeyEvent, TopState } from './types';

const PAGE_STEP = 10;

export function handleJobInspectKey(state: TopState, key: KeyEvent): ReduceResult | null {
  const jobId = state.inspectJobId;
  if (!jobId || key.name !== 'char') return null;
  const displayId = safeLabel(jobId);
  if (key.char === 'x') {
    return {
      state: {
        ...state,
        confirm: {
          message: `Cancel job "${displayId}"? [y/N]`,
          action: { type: 'cancel-job', jobId },
        },
      },
      action: null,
    };
  }
  if (key.char === 'm') return { state, action: { type: 'promote-job', jobId } };
  if (key.char === 'X') {
    return {
      state: {
        ...state,
        confirm: {
          message: `Discard job "${displayId}" to DLQ? [y/N]`,
          action: { type: 'discard-job', jobId },
        },
      },
      action: null,
    };
  }
  return null;
}

export function handleQueueKey(state: TopState, key: KeyEvent): ReduceResult | null {
  const selected = visibleQueues(state)[state.selectedIndex];
  const target = state.inspectQueue ?? selected?.name;
  if (!target) return null;

  if (state.inspectQueue) {
    const jobs = inspectJobRows(state);
    if (key.name === 'down' || (key.name === 'char' && key.char === 'j')) {
      return {
        state: {
          ...state,
          inspectJobIndex: Math.min(Math.max(0, jobs.length - 1), state.inspectJobIndex + 1),
        },
        action: null,
      };
    }
    if (key.name === 'up' || (key.name === 'char' && key.char === 'k')) {
      return {
        state: { ...state, inspectJobIndex: Math.max(0, state.inspectJobIndex - 1) },
        action: null,
      };
    }
    if (key.name === 'enter' && jobs[state.inspectJobIndex]) {
      const jobId = jobs[state.inspectJobIndex].id;
      return {
        state: { ...state, inspectJobId: jobId, inspectJobData: null },
        action: { type: 'inspect-job', jobId },
      };
    }
  } else if (key.name === 'enter') {
    return {
      state: {
        ...state,
        inspectQueue: target,
        inspectData: state.inspectData?.name === target ? state.inspectData : null,
        inspectJobIndex: 0,
        selectedQueueName: target,
      },
      action: { type: 'inspect-queue', queue: target },
    };
  }

  if (key.name !== 'char') return null;
  const displayTarget = safeLabel(target);
  if (key.char === 'p') {
    const row = state.snapshot?.queues.find((q) => q.name === target);
    return {
      state,
      action: { type: 'toggle-pause', queue: target, pause: !(row?.paused ?? false) },
    };
  }
  if (key.char === 'd') {
    return {
      state: {
        ...state,
        view: 'dlq',
        inspectQueue: null,
        inspectData: null,
        dlqQueue: target,
        dlqTriage: state.dlqTriage?.queue === target ? state.dlqTriage : null,
        selectedQueueName: target,
        selectedIndex: 0,
      },
      action: { type: 'load-dlq', queue: target },
    };
  }
  if (key.char === 'l') {
    return {
      state: {
        ...state,
        inputPrompt: {
          kind: 'rate-limit',
          label: `Rate limit for "${displayTarget}" (jobs/s, 0=clear)`,
          value: '',
          queue: target,
        },
      },
      action: null,
    };
  }
  if (key.char === 'c') {
    return {
      state: {
        ...state,
        inputPrompt: {
          kind: 'concurrency',
          label: `Concurrency for "${displayTarget}" (max active, 0=clear)`,
          value: '',
          queue: target,
        },
      },
      action: null,
    };
  }
  if (key.char === 'n') {
    return {
      state: {
        ...state,
        inputPrompt: {
          kind: 'push-job',
          label: `Push JSON to "${displayTarget}" (Enter={})`,
          value: '',
          queue: target,
        },
      },
      action: null,
    };
  }
  if (key.char === 'D') {
    return {
      state: {
        ...state,
        confirm: {
          message: `Drain ALL waiting jobs in "${displayTarget}"? [y/N]`,
          action: { type: 'drain-queue', queue: target },
        },
      },
      action: null,
    };
  }
  return null;
}

export function handleViewActionKey(state: TopState, key: KeyEvent): ReduceResult | null {
  if (state.view === 'dlq' && state.dlqQueue) {
    const triage = state.dlqTriage?.queue === state.dlqQueue ? state.dlqTriage : null;
    if (!triage) return null;
    const cluster = visibleDlqClusters(state)[state.selectedIndex];
    const displayQueue = safeLabel(state.dlqQueue);
    if (key.name === 'enter' && cluster?.sampleJobIds[0]) {
      const jobId = cluster.sampleJobIds[0];
      return {
        state: { ...state, inspectJobId: jobId, inspectJobData: null },
        action: { type: 'inspect-job', jobId },
      };
    }
    if (key.name === 'char' && key.char === 'R' && cluster?.sampleJobIds[0]) {
      const jobId = cluster.sampleJobIds[0];
      return {
        state: {
          ...state,
          confirm: {
            message: `Retry canary DLQ job "${safeLabel(jobId)}" in "${displayQueue}"? [y/N]`,
            action: { type: 'retry-dlq-job', queue: state.dlqQueue, jobId },
          },
        },
        action: null,
      };
    }
    if (key.name === 'char' && key.char === 'A' && triage.totalInDlq > 0) {
      return {
        state: {
          ...state,
          confirm: {
            message: `Retry ALL ${triage.totalInDlq} DLQ jobs in "${displayQueue}"? [y/N]`,
            action: { type: 'retry-dlq-all', queue: state.dlqQueue },
          },
        },
        action: null,
      };
    }
    if (key.name === 'char' && key.char === 'P' && triage.totalInDlq > 0) {
      return {
        state: {
          ...state,
          confirm: {
            message: `PERMANENTLY PURGE all ${triage.totalInDlq} DLQ jobs in "${displayQueue}"? [y/N]`,
            action: { type: 'purge-dlq', queue: state.dlqQueue },
          },
        },
        action: null,
      };
    }
  }
  if (state.view === 'webhooks' && key.name === 'char') {
    const wh = visibleWebhooks(state)[state.selectedIndex];
    if (wh && key.char === 'e') {
      return { state, action: { type: 'toggle-webhook', id: wh.id, enabled: !wh.enabled } };
    }
    if (wh && key.char === 'X') {
      return {
        state: {
          ...state,
          confirm: {
            message: `Remove webhook "${safeLabel(wh.id)}"? [y/N]`,
            action: { type: 'remove-webhook', id: wh.id },
          },
        },
        action: null,
      };
    }
  }
  if (state.view === 'crons' && key.name === 'char' && key.char === 'X') {
    const cron = visibleCrons(state)[state.selectedIndex];
    if (cron) {
      return {
        state: {
          ...state,
          confirm: {
            message: `Delete cron "${safeLabel(cron.name)}"? [y/N]`,
            action: { type: 'delete-cron', name: cron.name },
          },
        },
        action: null,
      };
    }
  }
  return null;
}

export function moveListSelection(state: TopState, key: KeyEvent): TopState | null {
  const len = currentListLength(state);
  if (len === 0) return null;
  if (key.name === 'down' || (key.name === 'char' && key.char === 'j')) {
    return clampSelection(state, state.selectedIndex + 1);
  }
  if (key.name === 'up' || (key.name === 'char' && key.char === 'k')) {
    return clampSelection(state, state.selectedIndex - 1);
  }
  if (key.name === 'pagedown') return clampSelection(state, state.selectedIndex + PAGE_STEP);
  if (key.name === 'pageup') return clampSelection(state, state.selectedIndex - PAGE_STEP);
  if (key.name === 'home' || (key.name === 'char' && key.char === 'g')) {
    return clampSelection(state, 0);
  }
  if (key.name === 'end' || (key.name === 'char' && key.char === 'G')) {
    return clampSelection(state, len - 1);
  }
  return null;
}
