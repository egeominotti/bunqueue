/** Queues table pane and bottom selected-queue split preview for the browser `bunqueue top` simulator. */

import { visibleQueues } from '../../../../src/cli/top/selectors';
import type { KeyEvent, TopState } from '../../../../src/cli/top/types';
import { HeatMeter, StackedMixBar } from './TopTuiMeters';
import { fmtCount } from './topTuiTheme';

export function TopTuiQueuesPane({
  state,
  onSelectIndex,
  onKey,
}: {
  readonly state: TopState;
  readonly onSelectIndex: (index: number, queueName?: string) => void;
  readonly onKey: (key: KeyEvent) => void;
}) {
  const queues = visibleQueues(state);
  const maxLoad = queues.reduce((m, q) => Math.max(m, q.waiting + q.active + q.delayed + q.dlq), 1);
  return (
    <div className="tt-pane">
      <div className="tt-pane-head">
        <span className="tt-bold">Queues</span>
        <span className="tt-dim">
          {queues.length > 0 ? `${state.selectedIndex + 1}/${queues.length}` : '0'} · double-click
          or Enter to inspect
        </span>
      </div>
      <div className="tt-scroll">
        <table className="tt-table">
          <thead>
            <tr>
              <th className="tt-col-ptr" />
              <th>QUEUE</th>
              <th>STATE</th>
              <th className="tt-num">WAIT</th>
              <th className="tt-num">Δ</th>
              <th className="tt-num">PRIO</th>
              <th className="tt-num">ACTIVE</th>
              <th className="tt-num">DELAY</th>
              <th className="tt-num">DLQ</th>
              <th>LOAD</th>
            </tr>
          </thead>
          <tbody>
            {queues.length === 0 ? (
              <tr>
                <td colSpan={10} className="tt-dim">
                  No queues match filter.
                </td>
              </tr>
            ) : (
              queues.map((q, idx) => {
                const sel = idx === state.selectedIndex;
                const delta = Object.hasOwn(state.queueDeltas, q.name)
                  ? state.queueDeltas[q.name]
                  : 0;
                const load = (q.waiting + q.active + q.delayed + q.dlq) / maxLoad;
                return (
                  <tr
                    key={q.name}
                    className={sel ? 'tt-selected' : undefined}
                    onClick={() => onSelectIndex(idx, q.name)}
                    onDoubleClick={() => {
                      onSelectIndex(idx, q.name);
                      onKey({ name: 'enter' });
                    }}
                  >
                    <td className="tt-accent tt-bold">{sel ? '▸' : ''}</td>
                    <td className={sel ? 'tt-accent tt-bold' : undefined}>{q.name}</td>
                    <td className={q.paused ? 'tt-yellow' : 'tt-green'}>
                      {q.paused ? 'PAUSED' : 'RUNNING'}
                    </td>
                    <td className="tt-num">{fmtCount(q.waiting)}</td>
                    <td
                      className={`tt-num ${delta > 0 ? 'tt-yellow' : delta < 0 ? 'tt-green' : 'tt-dim'}`}
                    >
                      {delta > 0 ? `▲+${fmtCount(delta)}` : delta < 0 ? `▼${fmtCount(delta)}` : '─'}
                    </td>
                    <td className="tt-num">{fmtCount(q.prioritized)}</td>
                    <td className={`tt-num ${q.active > 0 ? 'tt-green' : 'tt-dim'}`}>
                      {fmtCount(q.active)}
                    </td>
                    <td className="tt-num">{fmtCount(q.delayed)}</td>
                    <td className={`tt-num ${q.dlq > 0 ? 'tt-red tt-bold' : 'tt-dim'}`}>
                      {fmtCount(q.dlq)}
                    </td>
                    <td>
                      <HeatMeter ratio={load} />
                    </td>
                  </tr>
                );
              })
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}

export function TopTuiSplitPreview({
  state,
  onKey,
}: {
  readonly state: TopState;
  readonly onKey: (key: KeyEvent) => void;
}) {
  if (
    !state.showSplit ||
    state.showHelp ||
    state.inspectQueue ||
    state.inspectJobId ||
    state.view !== 'queues'
  ) {
    return null;
  }
  const selected = visibleQueues(state)[state.selectedIndex];
  if (!selected) return null;
  const delta = Object.hasOwn(state.queueDeltas, selected.name)
    ? (state.queueDeltas[selected.name] ?? 0)
    : 0;
  return (
    <div className="tt-split">
      <div className="tt-split-left">
        <span className="tt-accent tt-bold">{selected.name}</span>
        <StackedMixBar
          waiting={selected.waiting + selected.prioritized}
          active={selected.active}
          delayed={selected.delayed}
          dlq={selected.dlq}
        />
        <span className="tt-cyan">W:{fmtCount(selected.waiting)}</span>
        <span className="tt-green">A:{fmtCount(selected.active)}</span>
        <span className="tt-yellow">D:{fmtCount(selected.delayed)}</span>
        <span className={selected.dlq > 0 ? 'tt-red tt-bold' : 'tt-dim'}>
          DLQ:{fmtCount(selected.dlq)}
        </span>
        <span className={delta > 0 ? 'tt-yellow' : delta < 0 ? 'tt-green' : 'tt-dim'}>
          {delta > 0 ? `▲+${delta}` : delta < 0 ? `▼${delta}` : 'steady'}
        </span>
      </div>
      <div className="tt-split-right">
        <button type="button" className="tt-inline-btn" onClick={() => onKey({ name: 'enter' })}>
          Enter inspect
        </button>
        <button
          type="button"
          className="tt-inline-btn"
          onClick={() => onKey({ name: 'char', char: 'd' })}
        >
          d DLQ
        </button>
      </div>
    </div>
  );
}
