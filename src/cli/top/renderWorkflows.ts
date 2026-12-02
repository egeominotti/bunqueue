/** Terminal renderers for `[7] Workflows` table and step-by-step Workflow Inspect overlay. */

import {
  type Palette,
  formatCountdown,
  formatMs,
  formatRelativeAge,
  padLeft,
  padRight,
  truncate,
} from './ansi';
import { safeLabel } from './dlqCluster';
import { fillBox, scrollSlice } from './renderViews';
import { visibleWorkflows } from './selectors';
import type { TopState, WorkflowExecutionRow, WorkflowStateName } from './types';

function stateColor(state: WorkflowStateName | string, p: Palette): string {
  if (state === 'running') return `${p.green}${p.bold}`;
  if (state === 'waiting') return p.cyan;
  if (state === 'completed') return p.dim;
  if (state === 'cancelled') return p.yellow;
  if (state === 'compensating') return `${p.yellow}${p.bold}`;
  return `${p.red}${p.bold}`;
}

function waitLabel(row: WorkflowExecutionRow, now: number): string {
  if (row.waitEvent) return `gate:${safeLabel(row.waitEvent)}`;
  if (row.sleepWakeAt !== null) return `sleep:${formatCountdown(row.sleepWakeAt, now)}`;
  if (row.needsRollback) return 'rollback-owed';
  return '─';
}

function durationText(row: WorkflowExecutionRow, now: number): string {
  const end = row.completedAt ?? now;
  if (!Number.isFinite(end) || !Number.isFinite(row.createdAt)) return '─';
  const ms = Math.max(0, end - row.createdAt);
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const sec = Math.floor(ms / 1000);
  if (sec < 60) return `${(ms / 1000).toFixed(1)}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m${String(sec % 60).padStart(2, '0')}s`;
  const hr = Math.floor(min / 60);
  return `${hr}h${String(min % 60).padStart(2, '0')}m`;
}

/** Render `[7] Workflows` execution list with state summary strip and setup guidance. */
export function renderWorkflowsPane(
  state: TopState,
  cols: number,
  height: number,
  p: Palette
): string[] {
  const wf = state.workflows;
  const now = state.snapshot?.timestamp ?? Date.now();
  if (!wf) {
    return fillBox(
      `${p.bold}Workflows${p.reset}`,
      '',
      [`  ${p.dim}Loading workflow executions…${p.reset}`],
      cols,
      height,
      p
    );
  }
  if (!wf.configured) {
    const body = [
      `  ${p.yellow}${p.bold}No workflow store configured.${p.reset}`,
      '',
      `  ${p.dim}Attach bunqueue top to your Workflow Engine execution store (read + signal, zero DDL):${p.reset}`,
      `    ${p.cyan}bunqueue top --workflow-db ./workflow.db${p.reset}`,
      `    ${p.cyan}bunqueue top --workflow-pg "$DATABASE_URL" --workflow-ns orders${p.reset}`,
      '',
      `  ${p.dim}Or try live simulated workflows right now: ${p.accent}bunqueue top --demo --view workflows${p.reset}`,
    ];
    return fillBox(
      `${p.bold}Workflows${p.reset}`,
      `${p.dim}unconfigured${p.reset}`,
      body,
      cols,
      height,
      p
    );
  }

  const s = wf.summary;
  const stuckBadge =
    s.stuck > 0 ? `${p.red}${p.bold}stuck:${s.stuck} !${p.reset}` : `${p.dim}stuck:0${p.reset}`;
  const summaryLine =
    `  ${p.dim}${safeLabel(wf.targetLabel)}${p.reset}  ${p.border}│${p.reset}  ` +
    `${p.green}run:${s.running}${p.reset}  ${p.cyan}wait:${s.waiting}${p.reset}  ` +
    `${p.dim}done:${s.completed}${p.reset}  ${s.failed > 0 ? p.red : p.dim}fail:${s.failed}${p.reset}  ` +
    `${s.compensating > 0 ? p.yellow : p.dim}comp:${s.compensating}${p.reset}  ${stuckBadge}`;

  const rows = visibleWorkflows(state);
  const inner = Math.max(20, cols - 4);
  const idW = Math.min(18, Math.max(12, Math.floor(inner * 0.18)));
  const wfW = Math.min(22, Math.max(14, Math.floor(inner * 0.2)));
  const stateW = 14;
  const waitW = Math.max(12, inner - idW - wfW - stateW - 26);

  const header =
    `  ${p.dim}${padRight('EXECUTION', idW)} ${padRight('WORKFLOW', wfW)} ` +
    `${padRight('STATE', stateW)} ${padLeft('STEPS', 5)} ${padRight('WAIT / GATE', waitW)} ` +
    `${padLeft('AGE', 6)} ${padLeft('DUR', 7)}${p.reset}`;
  const body: string[] = [summaryLine, header];

  if (rows.length === 0) {
    body.push('', `  ${p.dim}No workflow executions match filter.${p.reset}`);
  } else {
    const slots = Math.max(1, height - 4);
    const { start, rows: slice } = scrollSlice(rows, state.selectedIndex, slots);
    slice.forEach((row, idx) => {
      const sel = start + idx === state.selectedIndex;
      const ptr = sel ? `${p.accent}${p.bold}▸${p.reset}` : ' ';
      const st = safeLabel(row.state === 'compensation-stuck' ? 'comp-stuck' : row.state);
      const steps = `${row.completedSteps}/${row.stepCount}`;
      const line =
        `${ptr} ${sel ? `${p.accent}${p.bold}` : ''}${padRight(truncate(safeLabel(row.id), idW), idW)}${sel ? p.reset : ''} ` +
        `${padRight(truncate(safeLabel(row.workflowName), wfW), wfW)} ` +
        `${stateColor(row.state, p)}${padRight(st, stateW)}${p.reset} ` +
        `${padLeft(steps, 5)} ` +
        `${p.dim}${padRight(truncate(waitLabel(row, now), waitW), waitW)}${p.reset} ` +
        `${p.dim}${padLeft(formatRelativeAge(row.createdAt, now), 6)}${p.reset} ` +
        `${padLeft(durationText(row, now), 7)}`;
      body.push(line);
    });
  }

  const right = `${p.dim}${rows.length}/${wf.summary.total} · Enter inspect · s signal${p.reset}`;
  return fillBox(`${p.bold}Workflows${p.reset}`, right, body, cols, height, p);
}

/** Render detailed Workflow Execution overlay with step timeline, signals, and scrubbed input. */
export function renderWorkflowInspectPane(
  state: TopState,
  cols: number,
  height: number,
  p: Palette
): string[] {
  const id = state.inspectWorkflowId ?? '';
  const data = state.inspectWorkflowData;
  const title = `${p.bold}${p.accent}Workflow: ${safeLabel(id)}${p.reset}`;
  if (!data || data.execution.id !== id) {
    return fillBox(
      title,
      '',
      [`  ${p.dim}Loading workflow "${safeLabel(id)}"…${p.reset}`],
      cols,
      height,
      p
    );
  }
  const ex = data.execution;
  const now = state.snapshot?.timestamp ?? Date.now();
  const inner = Math.max(20, cols - 4);
  const body: string[] = [
    `  ${p.dim}Name:${p.reset} ${p.bold}${safeLabel(ex.workflowName)}${p.reset}  ` +
      `${p.dim}State:${p.reset} ${stateColor(ex.state, p)}${safeLabel(ex.state)}${p.reset}  ` +
      `${p.dim}Node:${p.reset} #${ex.currentNodeIndex}  ` +
      `${p.dim}Age:${p.reset} ${formatRelativeAge(ex.createdAt, now)}` +
      (ex.idempotencyKey ? `  ${p.dim}Key:${p.reset} ${safeLabel(ex.idempotencyKey)}` : ''),
    `  ${p.dim}Wait:${p.reset} ${waitLabel(ex, now)}  ` +
      `${p.dim}Hash:${p.reset} ${safeLabel(data.definitionHash ?? '─')}  ` +
      `${p.dim}Rollback:${p.reset} ${ex.needsRollback ? `${p.yellow}owed${p.reset}` : `${p.dim}no${p.reset}`}`,
  ];
  if (data.errorPreview) {
    body.push(
      `  ${p.red}${p.bold}Error:${p.reset} ${p.red}${truncate(safeLabel(data.errorPreview), inner - 10)}${p.reset}`
    );
  }
  body.push('', `  ${p.accent}${p.bold}Steps (${data.steps.length})${p.reset}`);
  for (const step of data.steps.slice(0, Math.max(3, height - 10))) {
    const dur = step.durationMs !== null ? formatMs(step.durationMs) : '─';
    const detail = step.errorPreview
      ? `${p.red}${truncate(safeLabel(step.errorPreview), Math.max(12, inner - 44))}${p.reset}`
      : step.resultPreview
        ? `${p.dim}${truncate(safeLabel(step.resultPreview), Math.max(12, inner - 44))}${p.reset}`
        : '';
    body.push(
      `  ${stateColor(step.status, p)}${padRight(safeLabel(step.status), 10)}${p.reset} ` +
        `${padRight(truncate(safeLabel(step.name), 20), 20)} ` +
        `${p.dim}att:${step.attempts} ${padLeft(dur, 6)}${p.reset} ${detail}`
    );
  }
  if (data.signals.length > 0) {
    body.push('', `  ${p.cyan}${p.bold}Signals (${data.signals.length})${p.reset}`);
    for (const sig of data.signals.slice(-3)) {
      const age = sig.receivedAt !== null ? `${formatRelativeAge(sig.receivedAt, now)} · ` : '';
      body.push(
        `  ${p.cyan}${safeLabel(sig.event)}${p.reset} ${p.dim}${age}${truncate(safeLabel(sig.payloadPreview), Math.max(10, inner - 30))}${p.reset}`
      );
    }
  }
  body.push('', `  ${p.dim}Input:${p.reset} ${truncate(safeLabel(data.inputPreview), inner - 10)}`);
  return fillBox(title, `${p.dim}s send signal · Esc back${p.reset}`, body, cols, height, p);
}
