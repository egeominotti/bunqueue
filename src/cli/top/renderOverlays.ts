/** Overlay and diagnostic pane renderers: DLQ Triage, Live Activity Feed, and Help. */

import {
  type Palette,
  formatClock,
  formatCount,
  padLeft,
  padRight,
  truncate,
  visibleWidth,
} from './ansi';
import { safeLabel } from './dlqCluster';
import { fillBox, scrollSlice } from './renderViews';
import { visibleActivity, visibleDlqClusters } from './selectors';
import type { TopState } from './types';

export function renderDlqPane(state: TopState, cols: number, height: number, p: Palette): string[] {
  const queue = state.dlqQueue ?? state.selectedQueueName;
  const title = queue
    ? `${p.bold}${p.red}DLQ Triage: ${safeLabel(queue)}${p.reset}`
    : `${p.bold}DLQ Triage${p.reset}`;
  const triage = state.dlqTriage;
  const inner = Math.max(10, cols - 4);

  if (!queue) {
    return fillBox(
      title,
      '',
      [`  ${p.dim}Select a queue first, then press 'd' to inspect DLQ clusters.${p.reset}`],
      cols,
      height,
      p
    );
  }
  if (!triage || triage.queue !== queue) {
    return fillBox(
      title,
      '',
      [`  ${p.dim}Loading DLQ entries for "${safeLabel(queue)}"…${p.reset}`],
      cols,
      height,
      p
    );
  }

  const clusters = visibleDlqClusters(state);
  const reasons = Object.entries(triage.byReason)
    .filter(([, count]) => count > 0)
    .map(([k, v]) => `${safeLabel(k)}=${formatCount(v)}`)
    .join(' · ');
  const summary =
    `  ${p.dim}Analyzed${p.reset} ${p.bold}${triage.analyzed}${p.reset}/${formatCount(triage.totalInDlq)} entries` +
    (reasons ? `  ${p.border}│${p.reset}  ${p.dim}${reasons}${p.reset}` : '');
  const body: string[] = [summary];

  if (triage.totalInDlq === 0) {
    body.push('', `  ${p.green}${p.bold}✓ DLQ is empty for "${safeLabel(queue)}".${p.reset}`);
  } else if (clusters.length === 0) {
    body.push('', `  ${p.dim}No DLQ clusters match filter.${p.reset}`);
  } else {
    const slots = Math.max(1, Math.floor((height - 4) / 2));
    const { start, rows } = scrollSlice(clusters, state.selectedIndex, slots);
    rows.forEach((c, idx) => {
      const selected = start + idx === state.selectedIndex;
      const num = start + idx + 1;
      const pct = `${(c.share * 100).toFixed(1)}%`;
      const pointer = selected ? `${p.accent}${p.bold}▸${p.reset}` : ' ';
      const prefix =
        `${pointer} ${p.red}${p.bold}#${num} ${padLeft(String(c.count), 4)} (${pct})${p.reset} ` +
        `${p.yellow}[${safeLabel(c.primaryReason)}]${p.reset} `;
      const errBudget = Math.max(10, inner - visibleWidth(prefix));
      const line1 = `${prefix}${selected ? p.bold : ''}${truncate(safeLabel(c.normalizedError), errBudget)}${selected ? p.reset : ''}`;
      const samples = c.sampleJobIds.slice(0, 3).map(safeLabel).join(', ');
      const line2 = `     ${p.dim}attempts: ${truncate(safeLabel(c.attemptPattern), 32)}  ·  samples: ${samples}${p.reset}`;
      body.push(line1, line2);
    });
  }
  const right = `${p.dim}${clusters.length} cluster${clusters.length === 1 ? '' : 's'} · Enter sample · R/A/P${p.reset}`;
  return fillBox(title, right, body, cols, height, p);
}

export function renderActivityPane(
  state: TopState,
  cols: number,
  height: number,
  p: Palette
): string[] {
  const events = visibleActivity(state);
  const inner = Math.max(10, cols - 4);
  const body: string[] = [];

  if (events.length === 0) {
    body.push(`  ${p.dim}Waiting for live broker activity events…${p.reset}`);
  } else {
    const { start, rows } = scrollSlice(events, state.selectedIndex, Math.max(1, height - 2));
    rows.forEach((ev, idx) => {
      const selected = start + idx === state.selectedIndex;
      const pointer = selected ? `${p.accent}${p.bold}▸${p.reset}` : ' ';
      const badge =
        ev.level === 'error'
          ? `${p.red}${p.bold}ERR ${p.reset}`
          : ev.level === 'warn'
            ? `${p.yellow}${p.bold}WARN${p.reset}`
            : ev.level === 'ok'
              ? `${p.green}OK  ${p.reset}`
              : `${p.cyan}INFO${p.reset}`;
      body.push(
        `${pointer} ${p.dim}${formatClock(ev.at)}${p.reset} ${badge} ` +
          `${selected ? p.bold : ''}${truncate(safeLabel(ev.message), Math.max(10, inner - 18))}${selected ? p.reset : ''}`
      );
    });
  }
  return fillBox(
    `${p.bold}Live Activity Feed${p.reset}`,
    `${p.dim}${events.length} events · M compact memory${p.reset}`,
    body,
    cols,
    height,
    p
  );
}

export function renderHelpPane(cols: number, height: number, p: Palette): string[] {
  const rows = [
    `  ${p.accent}${p.bold}Navigation & Views${p.reset}`,
    `  ${padRight('1..8 / Tab', 22)}Switch: Queues, Workers, Crons, DLQ, Webhooks, Activity, Workflows, Nodes`,
    `  ${padRight('↑↓ / j k / PgUp/Dn', 22)}Move selection (g/G jump top/bottom)`,
    `  ${padRight('Enter / Esc', 22)}Drill down (Queue/Job/Workflow) or focus node / go back`,
    `  ${padRight('[ / ]  or  a (Nodes)', 22)}Cycle focused cluster node / return to ALL NODES aggregate`,
    `  ${padRight(':  /  s / S', 22)}k9s palette (:nodes, :node <id|all>) / live filter / sort queues`,
    `  ${padRight('t / v / + - / Space', 22)}Cycle theme / split preview / speed / freeze polling`,
    '',
    `  ${p.accent}${p.bold}Live Broker Operations${p.reset}`,
    `  ${padRight('p / l / c / n / D', 22)}Pause/resume, rate limit, concurrency, push job, drain [y/N]`,
    `  ${padRight('d  (then R / A / P)', 22)}DLQ clusters -> canary retry / retry all / purge [y/N]`,
    `  ${padRight('x / m / X (in Job)', 22)}Cancel [y/N] / promote delayed / discard to DLQ [y/N]`,
    `  ${padRight('s (in Workflows)', 22)}Deliver signal (event or event={json}) to workflow execution`,
    `  ${padRight('e / X (Hooks/Crons)', 22)}Toggle webhook enabled / delete cron or webhook [y/N]`,
    `  ${padRight('M / r / q / Ctrl+C', 22)}Compact memory [y/N] / refresh now / quit cleanly`,
  ];
  return fillBox(
    `${p.bold}${p.magenta}Keybindings & Commands${p.reset}`,
    `${p.dim}Esc or ? to close${p.reset}`,
    rows,
    cols,
    height,
    p
  );
}
