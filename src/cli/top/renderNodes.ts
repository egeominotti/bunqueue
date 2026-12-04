/** Cluster Nodes pane renderer (`[8] Nodes`) for `bunqueue top`. */

import {
  type Palette,
  formatCount,
  formatMs,
  formatRate,
  formatUptime,
  padLeft,
  padRight,
  truncate,
} from './ansi';
import type { TopClusterNodeRow, TopClusterSummary } from './clusterTypes';
import { safeLabel } from './dlqCluster';
import { fillBox, scrollSlice } from './renderViews';
import { visibleNodes } from './selectors';
import type { TopState } from './types';

function formatHbAge(ms: number | null): string {
  if (ms === null) return '—';
  if (ms < 1000) return `${Math.round(ms)}ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)}s`;
  return `${Math.round(ms / 60_000)}m`;
}

function statusCell(node: TopClusterNodeRow, p: Palette): string {
  if (node.status === 'offline') return `${p.red}${p.bold}OFFLINE ${p.reset}`;
  if (node.status === 'stale') return `${p.red}${p.bold}STALE   ${p.reset}`;
  if (node.status === 'degraded') return `${p.yellow}${p.bold}DEGRADED${p.reset}`;
  if (!node.direct) return `${p.cyan}PEER    ${p.reset}`;
  return `${p.green}ONLINE  ${p.reset}`;
}

function modeBanner(cluster: TopClusterSummary | undefined, p: Palette): string {
  if (!cluster) return `  ${p.dim}Single-node connection${p.reset}`;
  const kind =
    cluster.mode === 'cluster'
      ? cluster.sharedState
        ? `PostgreSQL shared cluster${cluster.namespace ? ` (ns: ${safeLabel(cluster.namespace)})` : ''}`
        : 'Multi-node cluster (independent brokers)'
      : cluster.mode === 'postgres-peers'
        ? `PostgreSQL cluster via VIP${cluster.namespace ? ` (ns: ${safeLabel(cluster.namespace)})` : ''}`
        : 'Standalone broker';
  const focus = cluster.focusedNodeId
    ? `${p.accent}${p.bold}FOCUSED: ${safeLabel(cluster.focusedNodeId)}${p.reset} ${p.dim}(a=all)${p.reset}`
    : `${p.green}ALL NODES${p.reset}`;
  const healthColor = cluster.onlineCount < cluster.totalCount ? p.yellow : p.green;
  return (
    `  ${p.dim}Mode:${p.reset} ${kind}  ${p.border}│${p.reset}  ` +
    `${healthColor}${p.bold}${cluster.onlineCount}/${cluster.totalCount} online${p.reset}  ` +
    `${p.border}│${p.reset}  ${focus}`
  );
}

/** Render `[8] Nodes` cluster topology and per-node health/telemetry table. */
export function renderNodesPane(
  state: TopState,
  cols: number,
  height: number,
  p: Palette
): string[] {
  const nodes = visibleNodes(state);
  const cluster = state.snapshot?.cluster;
  const inner = Math.max(10, cols - 4);
  const showAddr = cols >= 106;
  const showMem = cols >= 96;
  const showRtt = cols >= 118;
  const showLeases = cols >= 82;

  const fixedW =
    34 + (showAddr ? 19 : 0) + (showMem ? 13 : 0) + (showLeases ? 7 : 0) + (showRtt ? 7 : 0);
  const nameW = Math.max(12, inner - fixedW);

  const header =
    `  ${p.bold}${padRight('NODE / BROKER', nameW)} ` +
    `${showAddr ? `${padRight('ADDRESS', 18)} ` : ''}` +
    `${padRight('STATUS', 8)} ` +
    `${padLeft('PUSH/S', 8)} ${padLeft('P99', 6)}` +
    `${showMem ? ` ${padLeft('HEAP/RSS', 12)}` : ''}` +
    `${showLeases ? ` ${padLeft('LEASE', 6)}` : ''}` +
    ` ${padLeft('UPTIME', 7)}` +
    `${showRtt ? ` ${padLeft('RTT', 6)}` : ''}${p.reset}`;

  const body: string[] = [modeBanner(cluster, p), header];

  const selectedNode = nodes[state.selectedIndex];
  const detailHint =
    selectedNode?.error || selectedNode?.storageError
      ? `  ${p.red}⚠ ${truncate(safeLabel(selectedNode.error ?? selectedNode.storageError ?? ''), Math.max(10, inner - 4))}${p.reset}`
      : cluster?.mode === 'postgres-peers' && cluster.totalCount > 1
        ? `  ${p.dim}Tip: pass --nodes host1:6789,host2:6789 to poll per-node throughput, latency & RSS directly${p.reset}`
        : null;

  if (nodes.length === 0) {
    const empty = state.filterText
      ? 'No cluster nodes match filter.'
      : 'No cluster nodes reported yet.';
    body.push(`  ${p.dim}${empty}${p.reset}`);
  } else {
    const rowBudget = Math.max(1, height - (detailHint ? 5 : 4));
    const { start, rows } = scrollSlice(nodes, state.selectedIndex, rowBudget);
    rows.forEach((node, idx) => {
      const selected = start + idx === state.selectedIndex;
      const pointer = selected ? `${p.accent}${p.bold}▸${p.reset}` : ' ';
      const marker = node.focused ? '★ ' : node.isSelf ? '● ' : '';
      const rawName =
        node.brokerId && node.brokerId !== node.label
          ? `${marker}${node.label} (${node.brokerId})`
          : `${marker}${node.label}`;
      const nameCell = selected
        ? `${p.accent}${p.bold}${padRight(truncate(safeLabel(rawName), nameW), nameW)}${p.reset}`
        : padRight(truncate(safeLabel(rawName), nameW), nameW);
      const addrText = node.address ? safeLabel(node.address) : '(pg-peer)';
      const addrCol = showAddr ? `${p.dim}${padRight(truncate(addrText, 18), 18)}${p.reset} ` : '';
      const tputText = node.throughput ? formatRate(node.throughput.pushPerSec) : '—';
      const p99Text = node.latencyP99Ms !== null ? formatMs(node.latencyP99Ms) : '—';
      const memText = node.memory ? `${node.memory.heapUsed}/${node.memory.rss}M` : '—';
      const leaseText = node.activeLeases !== null ? formatCount(node.activeLeases) : '—';
      const upText = node.status === 'offline' ? '—' : formatUptime(node.uptimeSec);
      const rttText =
        node.rttMs !== null
          ? `${node.rttMs}ms`
          : node.heartbeatAgeMs !== null
            ? formatHbAge(node.heartbeatAgeMs)
            : '—';

      body.push(
        `${pointer} ${nameCell} ${addrCol}${statusCell(node, p)} ` +
          `${node.throughput ? p.cyan : p.dim}${padLeft(tputText, 8)}${p.reset} ` +
          `${node.latencyP99Ms !== null ? p.magenta : p.dim}${padLeft(p99Text, 6)}${p.reset}` +
          `${showMem ? ` ${p.dim}${padLeft(memText, 12)}${p.reset}` : ''}` +
          `${showLeases ? ` ${node.activeLeases ? p.green : p.dim}${padLeft(leaseText, 6)}${p.reset}` : ''}` +
          ` ${p.dim}${padLeft(upText, 7)}${p.reset}` +
          `${showRtt ? ` ${p.dim}${padLeft(rttText, 6)}${p.reset}` : ''}`
      );
    });
  }

  if (detailHint && body.length < Math.max(1, height - 2)) {
    body.push(detailHint);
  }

  const right =
    nodes.length > 0
      ? `${p.dim}${state.selectedIndex + 1}/${nodes.length} · Enter focus · a all${p.reset}`
      : '';
  return fillBox(`${p.bold}Cluster Nodes${p.reset}`, right, body, cols, height, p);
}
