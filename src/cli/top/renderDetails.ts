/** Drill-down inspectors (Queue + Job/Logs) and live bottom split preview for `bunqueue top`. */

import {
  type Palette,
  boxBottom,
  boxRow,
  boxTop,
  formatClock,
  formatCount,
  formatRelativeAge,
  padLeft,
  padRight,
  truncate,
} from './ansi';
import { renderStackedBar } from './braille';
import { safeLabel } from './dlqCluster';
import { fillBox, scrollSlice } from './renderViews';
import { inspectJobRows, visibleQueues } from './selectors';
import type { TopState } from './types';

export function renderInspectPane(
  state: TopState,
  cols: number,
  height: number,
  p: Palette
): string[] {
  const queue = state.inspectQueue ?? '';
  const title = `${p.bold}${p.accent}Inspect Queue: ${safeLabel(queue)}${p.reset}`;
  const data = state.inspectData;
  if (!data || data.name !== queue) {
    return fillBox(
      title,
      '',
      [`  ${p.dim}Loading queue detail for "${safeLabel(queue)}"…${p.reset}`],
      cols,
      height,
      p
    );
  }
  const now = state.snapshot?.timestamp ?? data.loadedAt;
  const c = data.counts;
  const lim = data.limits;
  const status = data.paused
    ? `${p.yellow}${p.bold}PAUSED${p.reset}`
    : `${p.green}${p.bold}RUNNING${p.reset}`;
  const rateText = lim?.rateLimit ? `${lim.rateLimit}/s` : 'unlimited';
  const concText = lim?.concurrencyLimit
    ? `${lim.activeCount}/${lim.concurrencyLimit}`
    : 'unlimited';
  const barW = Math.max(16, Math.min(44, cols - 30));
  const stacked = renderStackedBar(
    [
      { value: c.waiting + c.prioritized + c.paused, color: p.cyan },
      { value: c.active, color: p.green },
      { value: c.delayed, color: p.yellow },
      { value: c.failed, color: p.red },
    ],
    barW,
    p
  );

  const body: string[] = [
    `  State: ${status}   ${p.dim}Rate:${p.reset} ${p.cyan}${rateText}${p.reset}   ${p.dim}Concurrency:${p.reset} ${p.cyan}${concText}${p.reset}`,
    `  ${p.dim}Wait${p.reset} ${formatCount(c.waiting)} · ${p.dim}Prio${p.reset} ${formatCount(c.prioritized)} · ` +
      `${p.dim}Active${p.reset} ${p.green}${formatCount(c.active)}${p.reset} · ${p.dim}Delay${p.reset} ${formatCount(c.delayed)} · ` +
      `${p.dim}Done${p.reset} ${formatCount(c.completed)} · ${p.dim}DLQ${p.reset} ${c.failed > 0 ? p.red : p.green}${formatCount(c.failed)}${p.reset}`,
    `  ${p.dim}Mix ${p.reset}${stacked}`,
    `  ${p.bold}${padRight('JOB ID', 26)} ${padRight('STATE', 9)} ${padLeft('PRIO', 5)} ${padLeft('ATT', 4)} ${padLeft('PROG', 5)} ${padLeft('AGE', 8)}${p.reset}`,
  ];

  const jobs = inspectJobRows(state);
  if (jobs.length === 0) {
    body.push(
      `  ${p.dim}No active, waiting, delayed, or DLQ preview jobs in this queue.${p.reset}`
    );
  } else {
    const { start, rows } = scrollSlice(jobs, state.inspectJobIndex, Math.max(1, height - 6));
    rows.forEach((j, idx) => {
      const selected = start + idx === state.inspectJobIndex;
      const pointer = selected ? `${p.accent}${p.bold}▸${p.reset}` : ' ';
      const stateColor =
        j.stateLabel === 'active'
          ? p.green
          : j.stateLabel === 'dlq'
            ? p.red
            : j.stateLabel === 'paused' || j.stateLabel === 'delayed'
              ? p.yellow
              : p.cyan;
      const idCell = selected
        ? `${p.accent}${p.bold}${padRight(safeLabel(j.id), 26)}${p.reset}`
        : padRight(safeLabel(j.id), 26);
      body.push(
        `${pointer} ${idCell} ${stateColor}${padRight(j.stateLabel, 9)}${p.reset} ` +
          `${padLeft(String(j.priority), 5)} ${padLeft(String(j.attempts), 4)} ` +
          `${padLeft(`${j.progress}%`, 5)} ${p.dim}${padLeft(formatRelativeAge(j.createdAt, now), 8)}${p.reset}`
      );
    });
  }
  return fillBox(
    title,
    `${p.dim}Enter job detail · l/c/n/p/d/D · Esc back${p.reset}`,
    body,
    cols,
    height,
    p
  );
}

export function renderJobInspectPane(
  state: TopState,
  cols: number,
  height: number,
  p: Palette
): string[] {
  const jobId = state.inspectJobId ?? '';
  const title = `${p.bold}${p.magenta}Inspect Job: ${safeLabel(jobId)}${p.reset}`;
  const data = state.inspectJobData;
  const inner = Math.max(10, cols - 4);
  if (!data || data.id !== jobId) {
    return fillBox(
      title,
      '',
      [`  ${p.dim}Loading job details and logs for "${safeLabel(jobId)}"…${p.reset}`],
      cols,
      height,
      p
    );
  }
  const now = state.snapshot?.timestamp ?? data.loadedAt;
  const body: string[] = [
    `  ${p.dim}Queue:${p.reset} ${p.accent}${safeLabel(data.queue)}${p.reset}   ` +
      `${p.dim}Name:${p.reset} ${safeLabel(data.name)}   ` +
      `${p.dim}State:${p.reset} ${p.bold}${safeLabel(data.state)}${p.reset}   ` +
      `${p.dim}Attempts:${p.reset} ${data.attempts}/${data.maxAttempts}   ` +
      `${p.dim}Progress:${p.reset} ${data.progress}%   ` +
      `${p.dim}Age:${p.reset} ${formatRelativeAge(data.createdAt, now)}`,
    `  ${p.bold}${p.cyan}Payload (redacted preview):${p.reset}`,
  ];
  const payloadBudget = Math.max(2, Math.min(6, Math.floor((height - 6) / 2)));
  const logBudget = Math.max(1, Math.min(6, height - payloadBudget - 6));
  const payloadLines = data.dataPreview.split('\n').slice(0, payloadBudget);
  for (const pl of payloadLines) {
    body.push(`    ${truncate(pl, Math.max(10, inner - 6))}`);
  }
  body.push('', `  ${p.bold}${p.yellow}Job Logs (${data.logs.length}):${p.reset}`);
  if (data.logs.length === 0) {
    body.push(`    ${p.dim}No logs recorded for this job.${p.reset}`);
  } else {
    for (const log of data.logs.slice(-logBudget)) {
      const lvlColor = log.level === 'error' ? p.red : log.level === 'warn' ? p.yellow : p.cyan;
      body.push(
        `    ${p.dim}${formatClock(log.timestamp)}${p.reset} ${lvlColor}${padRight(safeLabel(log.level), 5)}${p.reset} ` +
          `${truncate(safeLabel(log.message), Math.max(10, inner - 22))}`
      );
    }
  }
  return fillBox(
    title,
    `${p.dim}x cancel · m promote · X discard · Esc back${p.reset}`,
    body,
    cols,
    height,
    p
  );
}

/** 3-line bottom live split preview strip showing selected queue mix bar and actions. */
export function renderSplitPreview(state: TopState, cols: number, p: Palette): string[] {
  const selected = visibleQueues(state)[state.selectedIndex];
  if (!selected) return [];
  const barW = Math.max(14, Math.min(34, cols - 60));
  const bar = renderStackedBar(
    [
      { value: selected.waiting + selected.prioritized, color: p.cyan },
      { value: selected.active, color: p.green },
      { value: selected.delayed, color: p.yellow },
      { value: selected.dlq, color: p.red },
    ],
    barW,
    p
  );
  const delta = Object.hasOwn(state.queueDeltas, selected.name)
    ? (state.queueDeltas[selected.name] ?? 0)
    : 0;
  const trend =
    delta > 0
      ? `${p.yellow}▲+${delta}${p.reset}`
      : delta < 0
        ? `${p.green}▼${delta}${p.reset}`
        : `${p.dim}steady${p.reset}`;
  const content =
    ` ${p.accent}${p.bold}${safeLabel(selected.name)}${p.reset} ${bar} ` +
    `${p.cyan}W:${formatCount(selected.waiting)}${p.reset} ` +
    `${p.green}A:${formatCount(selected.active)}${p.reset} ` +
    `${p.yellow}D:${formatCount(selected.delayed)}${p.reset} ` +
    `${selected.dlq > 0 ? p.red : p.dim}DLQ:${formatCount(selected.dlq)}${p.reset} ` +
    `${p.border}│${p.reset} ${trend}`;
  return [
    boxTop(
      `${p.dim}Selected Queue Preview${p.reset}`,
      `${p.dim}v hide · Enter inspect · d DLQ${p.reset}`,
      cols,
      p
    ),
    boxRow(content, cols, p),
    boxBottom(cols, p),
  ];
}
