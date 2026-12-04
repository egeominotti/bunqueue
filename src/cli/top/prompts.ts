/** Inline prompt and k9s-style `:` command palette submission logic for `bunqueue top`. */

import { parsePaletteCommand } from './commandPalette';
import { safeLabel } from './dlqCluster';
import {
  clampSelection,
  directOnlineClusterCount,
  resolveNodeFocus,
  visibleQueues,
} from './selectors';
import type { KeyEvent, TopAction, TopState } from './types';

export type ReduceResult = { state: TopState; action: TopAction | null };

function notice(level: 'info' | 'ok' | 'warn' | 'error', text: string) {
  return { level, text, at: Date.now() };
}

function submitPalette(state: TopState, raw: string): ReduceResult {
  const parsed = parsePaletteCommand(raw);
  const base: TopState = { ...state, inputPrompt: null };

  if (parsed.kind === 'quit') return { state: base, action: { type: 'quit' } };
  if (parsed.kind === 'help') return { state: { ...base, showHelp: true }, action: null };
  if (parsed.kind === 'error') {
    return { state: { ...base, notice: notice('warn', parsed.message) }, action: null };
  }
  if (parsed.kind === 'theme') {
    return {
      state: { ...base, theme: parsed.theme, notice: notice('info', `Theme: ${parsed.theme}`) },
      action: null,
    };
  }
  if (parsed.kind === 'view') {
    return {
      state: clampSelection(
        {
          ...base,
          view: parsed.view,
          inspectQueue: null,
          inspectData: null,
          inspectJobId: null,
          inspectJobData: null,
          inspectWorkflowId: null,
          inspectWorkflowData: null,
          selectedIndex: 0,
        },
        0
      ),
      action: parsed.view === 'workflows' ? { type: 'load-workflows' } : null,
    };
  }
  if (parsed.kind === 'dlq') {
    const queue = parsed.queue ?? base.selectedQueueName ?? visibleQueues(base)[0]?.name ?? null;
    if (!queue) {
      return {
        state: { ...base, notice: notice('warn', 'No queue available for DLQ triage') },
        action: null,
      };
    }
    return {
      state: {
        ...base,
        view: 'dlq',
        inspectQueue: null,
        inspectData: null,
        inspectJobId: null,
        inspectJobData: null,
        inspectWorkflowId: null,
        inspectWorkflowData: null,
        dlqQueue: queue,
        dlqTriage: base.dlqTriage?.queue === queue ? base.dlqTriage : null,
        selectedQueueName: queue,
        selectedIndex: 0,
      },
      action: { type: 'load-dlq', queue },
    };
  }
  if (parsed.kind === 'focus-node') {
    if (parsed.target === null) {
      if (!base.focusedNodeId && (base.snapshot?.cluster?.directCount ?? 1) < 2) {
        return {
          state: { ...base, notice: notice('info', 'Already showing ALL NODES view') },
          action: null,
        };
      }
      return { state: base, action: { type: 'focus-node', nodeId: null } };
    }
    const resolved = resolveNodeFocus(base, parsed.target);
    if ('message' in resolved) {
      return {
        state: { ...base, notice: notice(resolved.level, resolved.message) },
        action: null,
      };
    }
    return { state: base, action: { type: 'focus-node', nodeId: resolved.nodeId } };
  }
  if (parsed.kind === 'pause') {
    return {
      state: base,
      action: { type: 'toggle-pause', queue: parsed.queue, pause: parsed.pause },
    };
  }
  if (parsed.kind === 'drain') {
    return {
      state: {
        ...base,
        confirm: {
          message: `Drain ALL waiting jobs from "${safeLabel(parsed.queue)}"? [y/N]`,
          action: { type: 'drain-queue', queue: parsed.queue },
        },
      },
      action: null,
    };
  }
  if (parsed.kind === 'compact') {
    const n = directOnlineClusterCount(base);
    const message =
      n > 1
        ? `Run CompactMemory on ${n} online nodes? [y/N]`
        : 'Run CompactMemory on broker now? [y/N]';
    return {
      state: { ...base, confirm: { message, action: { type: 'compact-memory' } } },
      action: null,
    };
  }
  return { state: base, action: null };
}

function submitNumericLimit(
  state: TopState,
  kind: 'rate-limit' | 'concurrency',
  queue: string,
  raw: string
): ReduceResult {
  const base: TopState = { ...state, inputPrompt: null };
  const trimmed = raw.trim();
  if (!trimmed || !queue) return { state: base, action: null };
  const num = /^\d+$/.test(trimmed) ? Number.parseInt(trimmed, 10) : Number.NaN;
  if (!Number.isInteger(num) || num < 0 || num > 1_000_000) {
    return {
      state: {
        ...base,
        notice: notice(
          'error',
          `Invalid ${kind}: "${trimmed}" (enter 0 to clear or a positive integer)`
        ),
      },
      action: null,
    };
  }
  const limit = num === 0 ? null : num;
  return {
    state: base,
    action:
      kind === 'rate-limit'
        ? { type: 'set-rate-limit', queue, limit }
        : { type: 'set-concurrency', queue, limit },
  };
}

function submitPushJob(state: TopState, queue: string, raw: string): ReduceResult {
  const base: TopState = { ...state, inputPrompt: null };
  if (!queue) return { state: base, action: null };
  const trimmed = raw.trim();
  if (!trimmed) {
    return { state: base, action: { type: 'push-job', queue, data: {} } };
  }
  try {
    const data: unknown = JSON.parse(trimmed);
    return { state: base, action: { type: 'push-job', queue, data } };
  } catch {
    return {
      state: { ...base, notice: notice('error', 'Invalid JSON payload for quick push') },
      action: null,
    };
  }
}

function submitWorkflowSignal(state: TopState, executionId: string, raw: string): ReduceResult {
  const base: TopState = { ...state, inputPrompt: null };
  const trimmed = raw.trim();
  if (!trimmed || !executionId) return { state: base, action: null };
  const eqIdx = trimmed.indexOf('=');
  const event = (eqIdx >= 0 ? trimmed.slice(0, eqIdx) : trimmed).trim();
  if (!event) {
    return {
      state: { ...base, notice: notice('error', 'Signal event name must not be empty') },
      action: null,
    };
  }
  let payload: unknown = undefined;
  if (eqIdx >= 0) {
    const rawPayload = trimmed.slice(eqIdx + 1).trim();
    if (rawPayload) {
      try {
        payload = JSON.parse(rawPayload);
      } catch {
        return {
          state: {
            ...base,
            notice: notice(
              'error',
              'Invalid JSON after "=" (example: payment.approved={"ok":true})'
            ),
          },
          action: null,
        };
      }
    }
  }
  return { state: base, action: { type: 'signal-workflow', executionId, event, payload } };
}

/** Handle keyboard input while an inline prompt (`:`, `l`, `c`, `n`, `s`) is active. */
export function handleInputPromptKey(state: TopState, key: KeyEvent): ReduceResult {
  const prompt = state.inputPrompt;
  if (!prompt) return { state, action: null };

  if (key.name === 'escape') {
    return { state: { ...state, inputPrompt: null }, action: null };
  }
  if (key.name === 'backspace') {
    return {
      state: { ...state, inputPrompt: { ...prompt, value: prompt.value.slice(0, -1) } },
      action: null,
    };
  }
  if (key.name === 'char') {
    if (prompt.value.length >= 512) return { state, action: null };
    return {
      state: { ...state, inputPrompt: { ...prompt, value: `${prompt.value}${key.char}` } },
      action: null,
    };
  }
  if (key.name === 'space') {
    if (prompt.value.length >= 512) return { state, action: null };
    return {
      state: { ...state, inputPrompt: { ...prompt, value: `${prompt.value} ` } },
      action: null,
    };
  }
  if (key.name === 'enter') {
    if (prompt.kind === 'command') return submitPalette(state, prompt.value);
    if (prompt.kind === 'signal-workflow') {
      return submitWorkflowSignal(state, prompt.executionId ?? '', prompt.value);
    }
    const queue = prompt.queue ?? '';
    if (prompt.kind === 'rate-limit' || prompt.kind === 'concurrency') {
      return submitNumericLimit(state, prompt.kind, queue, prompt.value);
    }
    return submitPushJob(state, queue, prompt.value);
  }
  return { state, action: null };
}

/** Handle keystrokes while the live `/` filter bar is focused. */
export function handleFilterKey(state: TopState, key: KeyEvent): ReduceResult {
  if (key.name === 'escape') {
    return {
      state: clampSelection({ ...state, filterActive: false, filterText: '' }, 0),
      action: null,
    };
  }
  if (key.name === 'enter') {
    return { state: clampSelection({ ...state, filterActive: false }, 0), action: null };
  }
  if (key.name === 'backspace') {
    return {
      state: clampSelection({ ...state, filterText: state.filterText.slice(0, -1) }, 0),
      action: null,
    };
  }
  if (key.name === 'char' || key.name === 'space') {
    if (state.filterText.length >= 128) return { state, action: null };
    const ch = key.name === 'space' ? ' ' : key.char;
    return {
      state: clampSelection({ ...state, filterText: `${state.filterText}${ch}` }, 0),
      action: null,
    };
  }
  return { state, action: null };
}
