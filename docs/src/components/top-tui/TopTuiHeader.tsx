/** Window chrome, 3-column telemetry header box (Braille + Latency + Totals), and 8-tab bar. */

import { useMemo } from 'react';
import { TOP_THEMES } from '../../../../src/cli/top/themes';
import type { KeyEvent, TopState, TopTheme, TopView } from '../../../../src/cli/top/types';
import { HeatMeter } from './TopTuiMeters';
import { buildBrowserBrailleRows, fmtCount, fmtMs, fmtRate, fmtUptime } from './topTuiTheme';

interface HeaderProps {
  readonly state: TopState;
  readonly focused: boolean;
  readonly onTheme: (theme: TopTheme) => void;
  readonly onKey: (key: KeyEvent) => void;
  readonly onReset: () => void;
}

export function TopTuiHeader({ state, focused, onTheme, onKey, onReset }: HeaderProps) {
  const snap = state.snapshot;
  const { stats: s, throughput: t, memory: mem, cluster } = snap ?? {};
  const pct = snap?.latency.percentiles;
  const peakRate = Math.max(0, ...state.history.push, ...state.history.fail);
  const totalFinished = (s?.totalCompleted ?? 0) + (s?.totalFailed ?? 0);
  const okPct =
    totalFinished > 0 ? (((s?.totalCompleted ?? 0) / totalFinished) * 100).toFixed(1) : '100.0';
  const heapRatio = mem && mem.heapTotal > 0 ? mem.heapUsed / mem.heapTotal : 0;

  const brailleRows = useMemo(
    () => buildBrowserBrailleRows(state.history.push, state.history.fail, 38, state.theme),
    [state.history.push, state.history.fail, state.theme]
  );

  const wfLabel =
    state.workflows?.configured && state.workflows.summary.total > 0
      ? `Workflows(${state.workflows.summary.total})`
      : 'Workflows';

  const tabs: readonly { id: TopView; num: string; label: string }[] = [
    { id: 'queues', num: '1', label: `Queues(${snap?.queues.length ?? 0})` },
    { id: 'workers', num: '2', label: `Workers(${snap?.workers.total ?? 0})` },
    { id: 'crons', num: '3', label: `Crons(${snap?.crons.length ?? 0})` },
    { id: 'dlq', num: '4', label: s && s.dlq > 0 ? `DLQ(${fmtCount(s.dlq)})` : 'DLQ' },
    { id: 'webhooks', num: '5', label: `Hooks(${snap?.webhooks.length ?? 0})` },
    { id: 'activity', num: '6', label: `Activity(${state.activity.length})` },
    { id: 'workflows', num: '7', label: wfLabel },
    { id: 'nodes', num: '8', label: cluster ? `Nodes(${cluster.totalCount})` : 'Nodes' },
  ];

  return (
    <>
      <div className="tt-chrome">
        <div className="tt-chrome-left">
          <span className="tt-dots" aria-hidden="true">
            <span className="tt-dot tt-dot-red" />
            <span className="tt-dot tt-dot-yellow" />
            <span className="tt-dot tt-dot-green" />
          </span>
          <span className="tt-chrome-title">bunqueue top --demo</span>
          <span className="tt-chrome-hint">
            {focused ? 'Keyboard active' : 'Click to use keyboard'}
          </span>
        </div>
        <div className="tt-chrome-controls">
          <div className="tt-theme-group" role="group" aria-label="Color theme">
            {TOP_THEMES.map((th) => (
              <button
                key={th}
                type="button"
                className={`tt-pill ${state.theme === th ? 'tt-pill-active' : ''}`}
                onClick={() => onTheme(th)}
              >
                {th}
              </button>
            ))}
          </div>
          <button
            type="button"
            className={`tt-pill ${state.frozen ? 'tt-pill-warn' : ''}`}
            onClick={() => onKey({ name: 'space' })}
            title="Freeze or resume live polling (Space)"
          >
            {state.frozen ? '▶ Resume' : '❚❚ Freeze'}
          </button>
          <button
            type="button"
            className="tt-pill"
            onClick={() => onKey({ name: 'char', char: '+' })}
            title="Faster refresh (+)"
          >
            +
          </button>
          <button
            type="button"
            className="tt-pill"
            onClick={() => onKey({ name: 'char', char: '-' })}
            title="Slower refresh (-)"
          >
            −
          </button>
          <button type="button" className="tt-pill" onClick={onReset} title="Reset demo state">
            Reset
          </button>
        </div>
      </div>

      <div className="tt-header-box">
        <div className="tt-header-top">
          <div className="tt-brand-line">
            <span className="tt-brand tt-bold">(\(\ bunqueue top</span>
            <span className="tt-dim">v{snap?.serverVersion ?? 'demo'}</span>
            <span className="tt-dim">·</span>
            <span>demo:6789</span>
            {cluster && (cluster.totalCount > 1 || cluster.mode !== 'standalone') && (
              <span
                className={`tt-cluster-badge tt-bold ${cluster.focusedNodeId ? 'tt-accent' : cluster.onlineCount < cluster.totalCount ? 'tt-yellow' : 'tt-green'}`}
              >
                {cluster.focusedNodeId
                  ? `NODE:${cluster.focusedNodeId}`
                  : `CLUSTER ${cluster.onlineCount}/${cluster.totalCount}`}
              </span>
            )}
            <span className="tt-magenta tt-bold">DEMO</span>
            {state.frozen ? (
              <span className="tt-yellow tt-bold">❚❚ FROZEN</span>
            ) : (
              <span className="tt-green tt-bold">
                {state.tickCount % 2 === 0 ? '◉' : '◎'} LIVE{' '}
                <em className="tt-dim">{state.intervalMs}ms</em>
              </span>
            )}
          </div>
          <div className="tt-header-right tt-dim">
            <span>[{state.theme}]</span>
            <span>│</span>
            <span>up {fmtUptime(s?.uptime ?? 0)}</span>
            <span>│</span>
            <span>RSS {mem?.rss ?? 0}MB</span>
          </div>
        </div>

        <div className="tt-bento">
          <div className="tt-panel tt-panel-chart">
            <div className="tt-panel-head">
              <span>
                <strong className="tt-accent">THROUGHPUT</strong>{' '}
                <span className="tt-dim">peak {fmtRate(peakRate)}</span>
              </span>
              <span className="tt-rates">
                <span className="tt-cyan">▲{fmtRate(t?.pushPerSec ?? 0)}</span>
                <span className="tt-green">✓{fmtRate(t?.completePerSec ?? 0)}</span>
                <span className={(t?.failPerSec ?? 0) > 0 ? 'tt-red' : 'tt-dim'}>
                  ✗{fmtRate(t?.failPerSec ?? 0)}
                </span>
              </span>
            </div>
            <div className="tt-braille" role="img" aria-label="Live throughput Braille chart">
              {brailleRows.map((row, rIdx) => (
                <div key={rIdx} className="tt-braille-row" aria-hidden="true">
                  {row.map((cell, cIdx) => (
                    <span key={cIdx} style={{ color: cell.color, opacity: cell.dim ? 0.45 : 1 }}>
                      {cell.ch}
                    </span>
                  ))}
                </div>
              ))}
            </div>
          </div>

          <div className="tt-panel tt-panel-latency">
            <div className="tt-panel-head">
              <strong className="tt-magenta">LATENCY (ms)</strong>
              <strong
                className={
                  Number(okPct) >= 98 ? 'tt-green' : Number(okPct) >= 90 ? 'tt-yellow' : 'tt-red'
                }
              >
                {okPct}% OK
              </strong>
            </div>
            <div className="tt-lat-rows">
              {(
                [
                  ['Push', pct?.push],
                  ['Pull', pct?.pull],
                  ['Ack', pct?.ack],
                ] as const
              ).map(([label, p]) => (
                <div key={label} className="tt-lat-row">
                  <span className="tt-dim">{label}</span>
                  <span>
                    p50 <em className="tt-cyan">{fmtMs(p?.p50 ?? 0)}</em>
                  </span>
                  <span>
                    p95 <em className="tt-yellow">{fmtMs(p?.p95 ?? 0)}</em>
                  </span>
                  <span>
                    p99 <em className="tt-magenta">{fmtMs(p?.p99 ?? 0)}</em>
                  </span>
                </div>
              ))}
              <div className="tt-lat-row">
                <span className="tt-dim">Heap</span>
                <HeatMeter ratio={heapRatio} />
                <span className="tt-dim">
                  {mem?.heapUsed ?? 0}/{mem?.heapTotal ?? 64}M
                </span>
              </div>
            </div>
          </div>

          <div className="tt-panel tt-panel-totals">
            <div className="tt-panel-head">
              <strong className="tt-yellow">TOTALS</strong>
              <span className="tt-dim">
                W:{snap?.workers.active ?? 0}/{snap?.workers.total ?? 0}
              </span>
            </div>
            <div className="tt-tot-rows">
              <div className="tt-tot-row">
                <span className="tt-dim">Wait</span>
                <span className="tt-cyan">{fmtCount(s?.waiting ?? 0)}</span>
              </div>
              <div className="tt-tot-row">
                <span className="tt-dim">Active</span>
                <span className="tt-green">{fmtCount(s?.active ?? 0)}</span>
              </div>
              <div className="tt-tot-row">
                <span className="tt-dim">Delay</span>
                <span className="tt-yellow">{fmtCount(s?.delayed ?? 0)}</span>
              </div>
              <div className="tt-tot-row">
                <span className="tt-dim">DLQ</span>
                <span className={(s?.dlq ?? 0) > 0 ? 'tt-red tt-bold' : 'tt-green'}>
                  {fmtCount(s?.dlq ?? 0)}
                  {(s?.dlq ?? 0) > 0 ? ' !' : ''}
                </span>
              </div>
            </div>
          </div>
        </div>
      </div>

      <div className="tt-tabbar" role="tablist" aria-label="Dashboard views">
        <div className="tt-tabs">
          {tabs.map((tab) => {
            const active =
              state.view === tab.id &&
              !state.inspectQueue &&
              !state.inspectJobId &&
              !state.inspectWorkflowId;
            return (
              <button
                key={tab.id}
                type="button"
                role="tab"
                aria-selected={active}
                className={`tt-tab ${active ? 'tt-tab-active' : ''}`}
                onClick={() => onKey({ name: 'char', char: tab.num })}
              >
                [{tab.num}] {tab.label}
              </button>
            );
          })}
        </div>
        <div className="tt-tab-tools">
          {state.view === 'queues' && !state.inspectQueue && !state.inspectJobId && (
            <button
              type="button"
              className="tt-inline-btn"
              onClick={() => onKey({ name: 'char', char: 's' })}
              title="Cycle sort field (s)"
            >
              Sort:{' '}
              <strong className="tt-accent">
                {state.sortField}
                {state.sortDesc ? '▼' : '▲'}
              </strong>
            </button>
          )}
          <button
            type="button"
            className="tt-inline-btn"
            onClick={() => onKey({ name: 'char', char: ':' })}
            title="Open k9s command palette (:)"
          >
            :cmd
          </button>
          <button
            type="button"
            className="tt-inline-btn"
            onClick={() => onKey({ name: 'char', char: '/' })}
            title="Filter current view (/)"
          >
            {state.filterText ? <span className="tt-yellow">/{state.filterText}</span> : '/filter'}
          </button>
        </div>
      </div>
    </>
  );
}
