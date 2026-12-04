/** `[8] Nodes` cluster topology and per-node health table for the browser `bunqueue top` simulator. */

import type { TopClusterNodeRow, TopClusterSummary } from '../../../../src/cli/top/clusterTypes';
import { visibleNodes } from '../../../../src/cli/top/selectors';
import type { KeyEvent, TopState } from '../../../../src/cli/top/types';
import { fmtCount, fmtMs, fmtRate, fmtUptime } from './topTuiTheme';

interface NodesPaneProps {
  readonly state: TopState;
  readonly onSelectIndex: (index: number) => void;
  readonly onKey: (key: KeyEvent) => void;
}

function formatHbAge(ms: number | null): string {
  if (ms === null) return '—';
  if (ms < 1000) return `${Math.round(ms)}ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)}s`;
  return `${Math.round(ms / 60_000)}m`;
}

function statusDisplay(node: TopClusterNodeRow): { readonly label: string; readonly cls: string } {
  if (node.status === 'offline') return { label: 'OFFLINE', cls: 'tt-red tt-bold' };
  if (node.status === 'stale') return { label: 'STALE', cls: 'tt-red tt-bold' };
  if (node.status === 'degraded') return { label: 'DEGRADED', cls: 'tt-yellow tt-bold' };
  if (!node.direct) return { label: 'PEER', cls: 'tt-cyan' };
  return { label: 'ONLINE', cls: 'tt-green' };
}

function clusterModeLabel(cluster: TopClusterSummary): string {
  if (cluster.mode === 'cluster') {
    return cluster.sharedState
      ? `PostgreSQL shared cluster${cluster.namespace ? ` (ns: ${cluster.namespace})` : ''}`
      : 'Multi-node cluster (independent brokers)';
  }
  if (cluster.mode === 'postgres-peers') {
    return `PostgreSQL cluster via VIP${cluster.namespace ? ` (ns: ${cluster.namespace})` : ''}`;
  }
  return 'Standalone broker';
}

function nodeDisplayName(node: TopClusterNodeRow): string {
  const marker = node.focused ? '★ ' : node.isSelf ? '● ' : '';
  return node.brokerId && node.brokerId !== node.label
    ? `${marker}${node.label} (${node.brokerId})`
    : `${marker}${node.label}`;
}

export function TopTuiNodesPane({ state, onSelectIndex, onKey }: NodesPaneProps) {
  const nodes = visibleNodes(state);
  const cluster = state.snapshot?.cluster;
  const selectedNode = nodes[state.selectedIndex];
  const nodeError = selectedNode?.error || selectedNode?.storageError;
  const tipText =
    cluster?.mode === 'postgres-peers' && cluster.totalCount > 1
      ? 'Tip: pass --nodes host1:6789,host2:6789 to poll per-node throughput, latency & RSS directly'
      : cluster && cluster.directCount > 1
        ? 'Tip: double-click or press Enter to focus one broker, [ / ] to cycle, or a for all nodes'
        : null;

  return (
    <div className="tt-pane">
      <div className="tt-pane-head">
        <span className="tt-bold">Cluster Nodes</span>
        <span className="tt-dim">
          {nodes.length > 0 ? `${state.selectedIndex + 1}/${nodes.length}` : '0'} · double-click or
          Enter focus · a all
        </span>
      </div>
      <div className="tt-detail-body">
        <div className="tt-meta-strip">
          {!cluster ? (
            <span className="tt-dim">Single-node connection</span>
          ) : (
            <>
              <span>
                <em className="tt-dim">Mode:</em> {clusterModeLabel(cluster)}
              </span>
              <span
                className={`${cluster.onlineCount < cluster.totalCount ? 'tt-yellow' : 'tt-green'} tt-bold`}
              >
                {cluster.onlineCount}/{cluster.totalCount} online
              </span>
              {cluster.focusedNodeId ? (
                <span>
                  <strong className="tt-accent">FOCUSED: {cluster.focusedNodeId}</strong>{' '}
                  <button
                    type="button"
                    className="tt-inline-btn"
                    onClick={() => onKey({ name: 'char', char: 'a' })}
                    title="Return to aggregated all-nodes view (a)"
                  >
                    (a=all)
                  </button>
                </span>
              ) : (
                <span className="tt-green">ALL NODES</span>
              )}
            </>
          )}
        </div>

        <div className="tt-scroll">
          <table className="tt-table" aria-label="Cluster nodes">
            <thead>
              <tr>
                <th scope="col" className="tt-col-ptr" aria-label="Selected" />
                <th scope="col">NODE / BROKER</th>
                <th scope="col">ADDRESS</th>
                <th scope="col">STATUS</th>
                <th scope="col" className="tt-num">
                  PUSH/S
                </th>
                <th scope="col" className="tt-num">
                  P99
                </th>
                <th scope="col" className="tt-num">
                  HEAP/RSS
                </th>
                <th scope="col" className="tt-num">
                  LEASE
                </th>
                <th scope="col" className="tt-num">
                  UPTIME
                </th>
                <th scope="col" className="tt-num">
                  RTT
                </th>
              </tr>
            </thead>
            <tbody>
              {nodes.length === 0 ? (
                <tr>
                  <td colSpan={10} className="tt-dim">
                    {state.filterText
                      ? 'No cluster nodes match filter.'
                      : 'No cluster nodes reported yet.'}
                  </td>
                </tr>
              ) : (
                nodes.map((node, idx) => {
                  const sel = idx === state.selectedIndex;
                  const st = statusDisplay(node);
                  const rttText =
                    node.rttMs !== null
                      ? `${node.rttMs}ms`
                      : node.heartbeatAgeMs !== null
                        ? formatHbAge(node.heartbeatAgeMs)
                        : '—';
                  return (
                    <tr
                      key={node.id}
                      className={sel ? 'tt-selected' : undefined}
                      onClick={() => onSelectIndex(idx)}
                      onDoubleClick={() => {
                        onSelectIndex(idx);
                        onKey({ name: 'enter' });
                      }}
                    >
                      <td className="tt-accent tt-bold">{sel ? '▸' : ''}</td>
                      <td className={sel ? 'tt-accent tt-bold' : undefined}>
                        {nodeDisplayName(node)}
                      </td>
                      <td className="tt-dim">{node.address ?? '(pg-peer)'}</td>
                      <td className={st.cls}>{st.label}</td>
                      <td className={`tt-num ${node.throughput ? 'tt-cyan' : 'tt-dim'}`}>
                        {node.throughput ? fmtRate(node.throughput.pushPerSec) : '—'}
                      </td>
                      <td
                        className={`tt-num ${node.latencyP99Ms !== null ? 'tt-magenta' : 'tt-dim'}`}
                      >
                        {node.latencyP99Ms !== null ? fmtMs(node.latencyP99Ms) : '—'}
                      </td>
                      <td className="tt-num tt-dim">
                        {node.memory ? `${node.memory.heapUsed}/${node.memory.rss}M` : '—'}
                      </td>
                      <td className={`tt-num ${node.activeLeases ? 'tt-green' : 'tt-dim'}`}>
                        {node.activeLeases !== null ? fmtCount(node.activeLeases) : '—'}
                      </td>
                      <td className="tt-num tt-dim">
                        {node.status === 'offline' ? '—' : fmtUptime(node.uptimeSec)}
                      </td>
                      <td className="tt-num tt-dim">{rttText}</td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>

        {nodeError ? (
          <div className="tt-nodes-hint tt-red" role="alert">
            ⚠ {nodeError}
          </div>
        ) : tipText ? (
          <div className="tt-nodes-hint tt-dim">{tipText}</div>
        ) : null}
      </div>
    </div>
  );
}
