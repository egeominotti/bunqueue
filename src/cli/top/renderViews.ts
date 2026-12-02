/** Main list pane renderers for `bunqueue top`: Queues, Workers, Crons, and Webhooks. */

import {
  type Palette,
  boxBottom,
  boxRow,
  boxTop,
  formatCountdown,
  formatCount,
  formatRelativeAge,
  padLeft,
  padRight,
} from './ansi';
import { renderHeatBar } from './braille';
import { safeLabel } from './dlqCluster';
import { visibleCrons, visibleQueues, visibleWebhooks, visibleWorkers } from './selectors';
import type { TopState } from './types';

const WORKER_STALE_MS = 30_000;

export function scrollSlice<T>(
  items: readonly T[],
  selected: number,
  maxRows: number
): { start: number; rows: readonly T[] } {
  if (maxRows <= 0 || items.length === 0) return { start: 0, rows: [] };
  const clamped = Math.max(0, Math.min(selected, items.length - 1));
  const half = Math.floor(maxRows / 2);
  let start = Math.max(0, clamped - half);
  if (start + maxRows > items.length) start = Math.max(0, items.length - maxRows);
  return { start, rows: items.slice(start, start + maxRows) };
}

export function fillBox(
  title: string,
  right: string,
  bodyLines: readonly string[],
  cols: number,
  height: number,
  p: Palette
): string[] {
  const maxBody = Math.max(1, height - 2);
  const out = [boxTop(title, right, cols, p)];
  for (let i = 0; i < maxBody; i++) {
    out.push(boxRow(bodyLines[i] ?? '', cols, p));
  }
  out.push(boxBottom(cols, p));
  return out;
}

function deltaCell(delta: number | undefined, p: Palette): string {
  if (!delta) return `${p.dim}${padLeft('─', 6)}${p.reset}`;
  if (delta > 0) return `${p.yellow}${padLeft(`▲+${formatCount(delta)}`, 6)}${p.reset}`;
  return `${p.green}${padLeft(`▼${formatCount(delta)}`, 6)}${p.reset}`;
}

export function renderQueuesPane(
  state: TopState,
  cols: number,
  height: number,
  color: boolean,
  p: Palette
): string[] {
  const queues = visibleQueues(state);
  const inner = Math.max(10, cols - 4);
  const showLoad = cols >= 96;
  const showDelta = cols >= 108;
  const fixedW = 50 + (showLoad ? 12 : 0) + (showDelta ? 7 : 0);
  const nameW = Math.max(12, inner - fixedW);
  const maxLoad = queues.reduce((m, q) => Math.max(m, q.waiting + q.active + q.delayed + q.dlq), 1);

  const header =
    `  ${p.bold}${padRight('QUEUE', nameW)} ${padRight('STATE', 8)}` +
    `${padLeft('WAIT', 8)}${showDelta ? ` ${padLeft('Δ', 6)}` : ''}` +
    `${padLeft('PRIO', 6)}${padLeft('ACTIVE', 8)}${padLeft('DELAY', 8)}${padLeft('DLQ', 8)}` +
    `${showLoad ? `  ${padRight('LOAD', 10)}` : ''}${p.reset}`;

  const body: string[] = [header];
  if (queues.length === 0) {
    const empty = state.filterText
      ? 'No queues match filter.'
      : 'No queues found yet. Press n to push a job or run with --demo.';
    body.push(`  ${p.dim}${empty}${p.reset}`);
  } else {
    const { start, rows } = scrollSlice(queues, state.selectedIndex, Math.max(1, height - 3));
    rows.forEach((q, idx) => {
      const selected = start + idx === state.selectedIndex;
      const pointer = selected ? `${p.accent}${p.bold}▸${p.reset}` : ' ';
      const nameCell = selected
        ? `${p.accent}${p.bold}${padRight(safeLabel(q.name), nameW)}${p.reset}`
        : padRight(safeLabel(q.name), nameW);
      const stateBadge = q.paused
        ? `${p.yellow}PAUSED  ${p.reset}`
        : `${p.green}RUNNING ${p.reset}`;
      const dlqCell =
        q.dlq > 0
          ? `${p.red}${p.bold}${padLeft(formatCount(q.dlq), 8)}${p.reset}`
          : `${p.dim}${padLeft('0', 8)}${p.reset}`;
      const load = (q.waiting + q.active + q.delayed + q.dlq) / maxLoad;
      const loadCol = showLoad ? `  ${renderHeatBar(load, 10, state.theme, color)}` : '';
      const rawDelta = Object.hasOwn(state.queueDeltas, q.name)
        ? state.queueDeltas[q.name]
        : undefined;
      const deltaCol = showDelta ? ` ${deltaCell(rawDelta, p)}` : '';
      body.push(
        `${pointer} ${nameCell} ${stateBadge}${padLeft(formatCount(q.waiting), 8)}${deltaCol}` +
          `${padLeft(formatCount(q.prioritized), 6)}` +
          `${q.active > 0 ? p.green : p.dim}${padLeft(formatCount(q.active), 8)}${p.reset}` +
          `${padLeft(formatCount(q.delayed), 8)}${dlqCell}${loadCol}`
      );
    });
  }
  const right =
    queues.length > 0 ? `${p.dim}${state.selectedIndex + 1}/${queues.length}${p.reset}` : '';
  return fillBox(`${p.bold}Queues${p.reset}`, right, body, cols, height, p);
}

export function renderWorkersPane(
  state: TopState,
  cols: number,
  height: number,
  p: Palette
): string[] {
  const workers = visibleWorkers(state);
  const now = state.snapshot?.timestamp ?? Date.now();
  const inner = Math.max(10, cols - 4);
  const nameW = Math.max(14, Math.floor((inner - 49) * 0.45));
  const queuesW = Math.max(10, inner - 49 - nameW);

  const header =
    `  ${p.bold}${padRight('WORKER', nameW)} ${padRight('STATUS', 7)} ${padRight('QUEUES', queuesW)}` +
    `${padLeft('ACT', 5)}${padLeft('DONE', 9)}${padLeft('FAIL', 7)}${padLeft('OK%', 7)} ${padLeft('SEEN', 8)}${p.reset}`;
  const body: string[] = [header];

  if (workers.length === 0) {
    body.push(`  ${p.dim}No registered workers.${p.reset}`);
  } else {
    const { start, rows } = scrollSlice(workers, state.selectedIndex, Math.max(1, height - 3));
    rows.forEach((w, idx) => {
      const selected = start + idx === state.selectedIndex;
      const active = now - w.lastSeen < WORKER_STALE_MS;
      const status = active ? `${p.green}ACTIVE ${p.reset}` : `${p.dim}STALE  ${p.reset}`;
      const qList = w.queues.map(safeLabel).join(', ') || '—';
      const pointer = selected ? `${p.accent}${p.bold}▸${p.reset}` : ' ';
      const nameCell = selected
        ? `${p.accent}${p.bold}${padRight(safeLabel(w.name), nameW)}${p.reset}`
        : padRight(safeLabel(w.name), nameW);
      const total = w.processedJobs + w.failedJobs;
      const okRate = total > 0 ? `${((w.processedJobs / total) * 100).toFixed(1)}%` : '100%';
      body.push(
        `${pointer} ${nameCell} ${status} ${padRight(qList, queuesW)}${padLeft(String(w.activeJobs), 5)}` +
          `${padLeft(formatCount(w.processedJobs), 9)}` +
          `${w.failedJobs > 0 ? p.red : p.dim}${padLeft(formatCount(w.failedJobs), 7)}${p.reset}` +
          `${p.green}${padLeft(okRate, 7)}${p.reset} ${p.dim}${padLeft(formatRelativeAge(w.lastSeen, now), 8)}${p.reset}`
      );
    });
  }
  return fillBox(
    `${p.bold}Workers${p.reset}`,
    `${p.dim}${workers.length} total${p.reset}`,
    body,
    cols,
    height,
    p
  );
}

export function renderCronsPane(
  state: TopState,
  cols: number,
  height: number,
  p: Palette
): string[] {
  const crons = visibleCrons(state);
  const now = state.snapshot?.timestamp ?? Date.now();
  const inner = Math.max(10, cols - 4);
  const nameW = Math.max(14, Math.floor((inner - 39) * 0.5));
  const queueW = Math.max(10, inner - 39 - nameW);

  const header =
    `  ${p.bold}${padRight('CRON', nameW)} ${padRight('QUEUE', queueW)} ${padRight('SCHEDULE', 16)}` +
    `${padLeft('NEXT RUN', 10)}${padLeft('RUNS', 8)}${p.reset}`;
  const body: string[] = [header];

  if (crons.length === 0) {
    body.push(`  ${p.dim}No cron schedules configured.${p.reset}`);
  } else {
    const { start, rows } = scrollSlice(crons, state.selectedIndex, Math.max(1, height - 3));
    rows.forEach((c, idx) => {
      const selected = start + idx === state.selectedIndex;
      const sched = c.schedule
        ? safeLabel(c.schedule)
        : c.repeatEvery
          ? `every ${c.repeatEvery}ms`
          : '—';
      const pointer = selected ? `${p.accent}${p.bold}▸${p.reset}` : ' ';
      const nameCell = selected
        ? `${p.accent}${p.bold}${padRight(safeLabel(c.name), nameW)}${p.reset}`
        : padRight(safeLabel(c.name), nameW);
      body.push(
        `${pointer} ${nameCell} ${padRight(safeLabel(c.queue), queueW)} ${p.cyan}${padRight(sched, 16)}${p.reset}` +
          `${padLeft(formatCountdown(c.nextRun, now), 10)}${padLeft(formatCount(c.executions), 8)}`
      );
    });
  }
  return fillBox(
    `${p.bold}Cron Schedules${p.reset}`,
    `${p.dim}${crons.length} total${p.reset}`,
    body,
    cols,
    height,
    p
  );
}

export function renderWebhooksPane(
  state: TopState,
  cols: number,
  height: number,
  p: Palette
): string[] {
  const hooks = visibleWebhooks(state);
  const inner = Math.max(10, cols - 4);
  const fixedW = 46;
  const urlW = Math.max(16, inner - fixedW);

  const header =
    `  ${p.bold}${padRight('ID', 14)} ${padRight('STATE', 7)} ${padRight('QUEUE', 12)} ` +
    `${padRight('URL', urlW)}${padLeft('OK', 6)}${padLeft('FAIL', 6)}${p.reset}`;
  const body: string[] = [header];

  if (hooks.length === 0) {
    body.push(`  ${p.dim}No webhooks configured.${p.reset}`);
  } else {
    const { start, rows } = scrollSlice(hooks, state.selectedIndex, Math.max(1, height - 3));
    rows.forEach((w, idx) => {
      const selected = start + idx === state.selectedIndex;
      const pointer = selected ? `${p.accent}${p.bold}▸${p.reset}` : ' ';
      const idCell = selected
        ? `${p.accent}${p.bold}${padRight(safeLabel(w.id), 14)}${p.reset}`
        : padRight(safeLabel(w.id), 14);
      const st = w.enabled ? `${p.green}ON     ${p.reset}` : `${p.yellow}OFF    ${p.reset}`;
      body.push(
        `${pointer} ${idCell} ${st} ${padRight(safeLabel(w.queue ?? '*'), 12)} ` +
          `${padRight(safeLabel(w.url), urlW)}${p.green}${padLeft(formatCount(w.successCount), 6)}${p.reset}` +
          `${w.failureCount > 0 ? p.red : p.dim}${padLeft(formatCount(w.failureCount), 6)}${p.reset}`
      );
    });
  }
  return fillBox(
    `${p.bold}Webhooks${p.reset}`,
    `${p.dim}${hooks.length} total · e toggle · X remove${p.reset}`,
    body,
    cols,
    height,
    p
  );
}
