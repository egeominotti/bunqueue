/** Header Braille telemetry box, 8-tab bar, and smart footer for `bunqueue top`. */

import { VERSION } from '../../shared/version';
import {
  type Palette,
  boxBottom,
  boxRow,
  boxTop,
  formatCount,
  formatMs,
  formatRate,
  formatUptime,
  padLeft,
  padRight,
  truncate,
  visibleWidth,
} from './ansi';
import { renderBrailleChart, renderHeatBar } from './braille';
import { safeLabel } from './dlqCluster';
import type { TopState, TopView } from './types';

function statusBadge(state: TopState, p: Palette): string {
  if (state.snapshot && !state.snapshot.connected) return `${p.red}${p.bold}✕ OFFLINE${p.reset}`;
  if (state.reconnecting) return `${p.yellow}${p.bold}◐ RECONNECTING${p.reset}`;
  if (state.frozen) return `${p.yellow}${p.bold}❚❚ FROZEN${p.reset}`;
  const pulse = state.tickCount % 2 === 0 ? '◉' : '◎';
  const mode = state.options.demo ? `${p.magenta}${p.bold}DEMO${p.reset} ` : '';
  return `${mode}${p.green}${p.bold}${pulse} LIVE${p.reset} ${p.dim}${state.intervalMs}ms${p.reset}`;
}

function renderThroughputPanel(
  state: TopState,
  width: number,
  color: boolean,
  p: Palette
): string[] {
  const t = state.snapshot?.throughput;
  const peak = Math.max(0, ...state.history.push, ...state.history.fail);
  const titleLeft =
    width >= 44
      ? `${p.bold}${p.accent}THROUGHPUT${p.reset} ${p.dim}peak ${formatRate(peak)}${p.reset}`
      : `${p.bold}${p.accent}TPUT${p.reset} ${p.dim}${formatRate(peak)}${p.reset}`;
  const stats =
    `${p.cyan}▲${formatRate(t?.pushPerSec ?? 0)}${p.reset} ` +
    `${p.green}✓${formatRate(t?.completePerSec ?? 0)}${p.reset} ` +
    `${(t?.failPerSec ?? 0) > 0 ? p.red : p.gray}✗${formatRate(t?.failPerSec ?? 0)}${p.reset}`;
  const gap = Math.max(1, width - visibleWidth(titleLeft) - visibleWidth(stats));
  const topLine = `${titleLeft}${' '.repeat(gap)}${stats}`;
  const chartRows = renderBrailleChart(
    state.history.push,
    state.history.fail,
    Math.max(10, width),
    4,
    color,
    state.theme
  );
  return [topLine, ...chartRows];
}

function renderLatencyPanel(state: TopState, color: boolean, p: Palette): string[] {
  const pct = state.snapshot?.latency.percentiles;
  const line = (label: string, x?: { p50: number; p95: number; p99: number }) =>
    `${p.dim}${padRight(label, 5)}${p.reset}p50 ${p.cyan}${padLeft(formatMs(x?.p50 ?? 0), 4)}${p.reset} ` +
    `p95 ${p.yellow}${padLeft(formatMs(x?.p95 ?? 0), 4)}${p.reset} ` +
    `p99 ${p.magenta}${padLeft(formatMs(x?.p99 ?? 0), 4)}${p.reset}`;

  const mem = state.snapshot?.memory;
  const heapRatio = mem && mem.heapTotal > 0 ? mem.heapUsed / mem.heapTotal : 0;
  const memLine =
    state.snapshot && !state.snapshot.connected
      ? `${p.red}${p.bold}⚠ OFFLINE: ${truncate(safeLabel(state.snapshot.storage.error ?? 'unreachable'), 19)}${p.reset}`
      : state.snapshot?.storage.diskFull
        ? `${p.red}${p.bold}⚠ DISK FULL: ${truncate(safeLabel(state.snapshot.storage.error ?? 'storage error'), 18)}${p.reset}`
        : `${p.dim}Heap ${p.reset}${renderHeatBar(heapRatio, 10, state.theme, color)} ${p.dim}${mem?.heapUsed ?? 0}/${mem?.heapTotal ?? 0}M${p.reset}`;

  const s = state.snapshot?.stats;
  const totalFinished = (s?.totalCompleted ?? 0) + (s?.totalFailed ?? 0);
  const okPct =
    totalFinished > 0 ? ((s!.totalCompleted / totalFinished) * 100).toFixed(1) : '100.0';
  const okColor = Number(okPct) >= 98 ? p.green : Number(okPct) >= 90 ? p.yellow : p.red;
  const title = `${p.bold}${p.magenta}LATENCY (ms)${p.reset}  ${okColor}${p.bold}${okPct}% OK${p.reset}`;

  return [title, line('Push', pct?.push), line('Pull', pct?.pull), line('Ack', pct?.ack), memLine];
}

function renderTotalsPanel(state: TopState, p: Palette): string[] {
  const s = state.snapshot?.stats;
  const dlq = s?.dlq ?? 0;
  const dlqVal =
    dlq > 0
      ? `${p.red}${p.bold}${padLeft(formatCount(dlq), 8)} !${p.reset}`
      : `${p.green}${padLeft('0', 8)}${p.reset}`;
  return [
    `${p.bold}${p.yellow}TOTALS${p.reset} ${p.dim}W:${state.snapshot?.workers.active ?? 0}/${state.snapshot?.workers.total ?? 0}${p.reset}`,
    `${p.dim}Wait  ${p.reset}${p.cyan}${padLeft(formatCount(s?.waiting ?? 0), 8)}${p.reset}`,
    `${p.dim}Active${p.reset}${p.green}${padLeft(formatCount(s?.active ?? 0), 8)}${p.reset}`,
    `${p.dim}Delay ${p.reset}${p.yellow}${padLeft(formatCount(s?.delayed ?? 0), 8)}${p.reset}`,
    `${p.dim}DLQ   ${p.reset}${dlqVal}`,
  ];
}

/** Render top overview telemetry box (7 lines tall) with Braille RGB throughput graph. */
export function renderHeader(state: TopState, cols: number, color: boolean, p: Palette): string[] {
  const snap = state.snapshot;
  const version = snap?.serverVersion ? `v${safeLabel(snap.serverVersion)}` : `v${VERSION}`;
  const cluster = snap?.cluster;
  const clusterBadge =
    cluster && (cluster.totalCount > 1 || cluster.mode !== 'standalone')
      ? cluster.focusedNodeId
        ? `${p.accent}${p.bold}NODE:${safeLabel(cluster.focusedNodeId)}${p.reset} ${p.dim}(${cluster.onlineCount}/${cluster.totalCount})${p.reset}`
        : `${cluster.onlineCount < cluster.totalCount ? p.yellow : p.green}${p.bold}CLUSTER ${cluster.onlineCount}/${cluster.totalCount}${p.reset}`
      : null;
  const target = clusterBadge
    ? clusterBadge
    : snap
      ? `${safeLabel(snap.host)}:${snap.port}`
      : 'connecting…';
  const leftTitle =
    `${p.brand}${p.bold}(\\(\\ bunqueue top${p.reset} ${p.dim}${version}${p.reset} ` +
    `${p.gray}·${p.reset} ${target} ${statusBadge(state, p)}`;
  const rightTitle = snap
    ? cols >= 100
      ? `${p.dim}[${state.theme}]${p.reset} ${p.gray}│${p.reset} ${p.dim}up${p.reset} ${formatUptime(snap.stats.uptime)} ${p.gray}│${p.reset} ${p.dim}RSS${p.reset} ${snap.memory.rss}MB`
      : `${p.dim}[${state.theme}]${p.reset}`
    : '';

  const inner = Math.max(10, cols - 4);
  const wide = cols >= 96;
  const lines: string[] = [boxTop(leftTitle, rightTitle, cols, p)];

  if (wide) {
    const totalsW = 18;
    const latencyW = 31;
    const throughputW = Math.max(24, inner - totalsW - latencyW - 6);
    const tLines = renderThroughputPanel(state, throughputW, color, p);
    const lLines = renderLatencyPanel(state, color, p);
    const gLines = renderTotalsPanel(state, p);
    const sep = ` ${p.border}│${p.reset} `;
    for (let i = 0; i < 5; i++) {
      const row =
        ` ${padRight(tLines[i], throughputW)}${sep}` +
        `${padRight(lLines[i], latencyW)}${sep}` +
        `${padRight(gLines[i], totalsW)}`;
      lines.push(boxRow(row, cols, p));
    }
  } else {
    const totalsW = 18;
    const throughputW = Math.max(24, inner - totalsW - 3);
    const tLines = renderThroughputPanel(state, throughputW, color, p);
    const gLines = renderTotalsPanel(state, p);
    const sep = ` ${p.border}│${p.reset} `;
    for (let i = 0; i < 5; i++) {
      const row = ` ${padRight(tLines[i], throughputW)}${sep}${padRight(gLines[i], totalsW)}`;
      lines.push(boxRow(row, cols, p));
    }
  }

  lines.push(boxBottom(cols, p));
  return lines;
}

/** Render 8-view tab strip with sort and filter indicators (1 line). */
export function renderTabBar(state: TopState, cols: number, p: Palette): string {
  const snap = state.snapshot;
  const narrow = cols < 96;
  const compact = cols < 126;
  const tab = (id: TopView, key: string, label: string) => {
    const active =
      state.view === id && !state.inspectQueue && !state.inspectJobId && !state.inspectWorkflowId;
    const text = narrow ? `${key}:${label}` : `[${key}] ${label}`;
    return active ? `${p.accent}${p.bold}${text}${p.reset}` : `${p.dim}${text}${p.reset}`;
  };
  const qCount = snap?.queues.length ?? 0;
  const wCount = snap?.workers.total ?? 0;
  const cCount = snap?.crons.length ?? 0;
  const dlqTotal = snap?.stats.dlq ?? 0;
  const whCount = snap?.webhooks.length ?? 0;
  const actCount = state.activity.length;
  const wfCount = state.workflows?.configured ? state.workflows.summary.total : null;
  const wfLabel =
    wfCount !== null
      ? compact
        ? `Wf(${wfCount})`
        : `Workflows(${wfCount})`
      : compact
        ? 'Wf'
        : 'Workflows';
  const nodeTotal = snap?.cluster ? snap.cluster.totalCount : snap ? 1 : 0;
  const nodeOnline = snap?.cluster ? snap.cluster.onlineCount : snap ? 1 : 0;
  const nodeTag =
    nodeTotal > 0 && nodeOnline < nodeTotal ? `${nodeOnline}/${nodeTotal}!` : `${nodeTotal}`;
  const nodeLabel = narrow ? `Nd(${nodeTag})` : `Nodes(${nodeTag})`;

  const left = [
    tab('queues', '1', `Queues(${qCount})`),
    tab('workers', '2', compact ? `Wrk(${wCount})` : `Workers(${wCount})`),
    tab('crons', '3', compact ? `Crn(${cCount})` : `Crons(${cCount})`),
    tab('dlq', '4', dlqTotal > 0 ? `DLQ(${formatCount(dlqTotal)})` : 'DLQ'),
    tab('webhooks', '5', compact ? `Hooks(${whCount})` : `Webhooks(${whCount})`),
    tab('activity', '6', compact ? `Log(${actCount})` : `Activity(${actCount})`),
    tab('workflows', '7', wfLabel),
    tab('nodes', '8', nodeLabel),
  ].join(compact ? ' ' : '  ');

  const arrow = state.sortDesc ? '▼' : '▲';
  const sortLabel =
    state.view === 'queues' && !state.inspectQueue && !state.inspectJobId
      ? `${p.dim}Sort:${p.reset}${p.accent}${state.sortField}${arrow}${p.reset}`
      : '';
  const filterLabel = state.filterText
    ? `${p.yellow}/${safeLabel(state.filterText)}${p.reset}`
    : compact
      ? ''
      : `${p.dim}:cmd /filter${p.reset}`;
  const fullRight = [sortLabel, filterLabel].filter(Boolean).join(' ');
  const available = cols - 2 - visibleWidth(left);
  const right =
    fullRight && available >= visibleWidth(fullRight) + 1
      ? fullRight
      : filterLabel && available >= visibleWidth(filterLabel) + 1
        ? filterLabel
        : '';
  if (!right) {
    return padRight(` ${left}`, cols);
  }
  const gap = Math.max(1, available - visibleWidth(right));
  return padRight(` ${left}${' '.repeat(gap)}${right}`, cols);
}

/** Render context-aware footer bar (confirm, inline prompt, filter, notice, or key hints). */
export function renderFooter(state: TopState, cols: number, p: Palette): string {
  if (state.confirm) {
    return padRight(
      ` ${p.bgAlert}${p.bold} CONFIRM ${p.reset} ${p.yellow}${p.bold}${safeLabel(state.confirm.message)}${p.reset}`,
      cols
    );
  }
  if (state.inputPrompt) {
    const prefix =
      state.inputPrompt.kind === 'command' ? ':' : `${safeLabel(state.inputPrompt.label)}: `;
    return padRight(
      ` ${p.accent}${p.bold}${prefix}${p.reset}${safeLabel(state.inputPrompt.value)}▌  ${p.dim}(Enter run · Esc cancel)${p.reset}`,
      cols
    );
  }
  if (state.filterActive) {
    return padRight(
      ` ${p.yellow}${p.bold}Filter:${p.reset} /${safeLabel(state.filterText)}▌  ${p.dim}(Enter lock · Esc clear)${p.reset}`,
      cols
    );
  }
  if (state.notice) {
    const color =
      state.notice.level === 'error'
        ? p.red
        : state.notice.level === 'warn'
          ? p.yellow
          : state.notice.level === 'ok'
            ? p.green
            : p.accent;
    return padRight(` ${color}${p.bold}${safeLabel(state.notice.text)}${p.reset}`, cols);
  }
  if (state.lastError) {
    return padRight(` ${p.red}${safeLabel(state.lastError)}${p.reset}`, cols);
  }

  let hints =
    'Enter inspect · p pause · d DLQ · l rate · c conc · n push · D drain · : cmd · t theme · +/- speed · ? help · q quit';
  if (state.inspectJobId) {
    hints = 'Esc back · x cancel [y/N] · m promote delayed · X discard [y/N] · r refresh · q quit';
  } else if (state.inspectWorkflowId) {
    hints = 'Esc back · s send signal (event={json}) · r refresh · t theme · q quit';
  } else if (state.inspectQueue) {
    hints =
      '↑↓/jk select job · Enter job detail · p pause · d DLQ · l rate · c conc · n push · D drain · Esc back';
  } else if (state.view === 'dlq') {
    hints =
      '↑↓/jk cluster · Enter inspect sample · R canary retry [y/N] · A retry all [y/N] · P purge [y/N] · Esc back';
  } else if (state.view === 'webhooks') {
    hints = '↑↓/jk select · e enable/disable · X remove [y/N] · : cmd · t theme · q quit';
  } else if (state.view === 'crons') {
    hints = '↑↓/jk select · X delete cron [y/N] · : cmd · t theme · q quit';
  } else if (state.view === 'workflows') {
    hints = '↑↓/jk select · Enter inspect steps · s send signal · / filter · r refresh · q quit';
  } else if (state.view === 'nodes') {
    hints =
      '↑↓/jk select node · Enter focus node · a all nodes · [ / ] cycle node · M compact all [y/N] · q quit';
  } else if (state.view === 'activity') {
    hints = '↑↓/jk scroll · M compact memory [y/N] · / filter · Space freeze · t theme · q quit';
  }
  return padRight(` ${p.dim}${truncate(hints, Math.max(1, cols - 2))}${p.reset}`, cols);
}
