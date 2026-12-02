/** Workers, Crons, Webhooks, and Activity Feed panes for the browser `bunqueue top` simulator. */

import {
  visibleActivity,
  visibleCrons,
  visibleWebhooks,
  visibleWorkers,
} from '../../../../src/cli/top/selectors';
import type { TopState } from '../../../../src/cli/top/types';
import { fmtClock, fmtCount, fmtCountdown, fmtRelAge } from './topTuiTheme';

interface ListPaneProps {
  readonly state: TopState;
  readonly onSelectIndex: (index: number) => void;
}

export function TopTuiEntityPane({ state, onSelectIndex }: ListPaneProps) {
  const now = state.snapshot?.timestamp ?? Date.now();

  if (state.view === 'workers') {
    const workers = visibleWorkers(state);
    return (
      <div className="tt-pane">
        <div className="tt-pane-head">
          <span className="tt-bold">Workers</span>
          <span className="tt-dim">{workers.length} total</span>
        </div>
        <div className="tt-scroll">
          <table className="tt-table">
            <thead>
              <tr>
                <th className="tt-col-ptr" />
                <th>WORKER</th>
                <th>STATUS</th>
                <th>QUEUES</th>
                <th className="tt-num">ACT</th>
                <th className="tt-num">DONE</th>
                <th className="tt-num">FAIL</th>
                <th className="tt-num">OK%</th>
                <th className="tt-num">SEEN</th>
              </tr>
            </thead>
            <tbody>
              {workers.length === 0 ? (
                <tr>
                  <td colSpan={9} className="tt-dim">
                    No matching workers.
                  </td>
                </tr>
              ) : (
                workers.map((w, idx) => {
                  const sel = idx === state.selectedIndex;
                  const active = now - w.lastSeen < 30_000;
                  const total = w.processedJobs + w.failedJobs;
                  const okRate =
                    total > 0 ? `${((w.processedJobs / total) * 100).toFixed(1)}%` : '100%';
                  return (
                    <tr
                      key={w.id}
                      className={sel ? 'tt-selected' : undefined}
                      onClick={() => onSelectIndex(idx)}
                    >
                      <td className="tt-accent tt-bold">{sel ? '▸' : ''}</td>
                      <td className={sel ? 'tt-accent tt-bold' : undefined}>{w.name}</td>
                      <td className={active ? 'tt-green' : 'tt-dim'}>
                        {active ? 'ACTIVE' : 'STALE'}
                      </td>
                      <td>{w.queues.join(', ') || '—'}</td>
                      <td className="tt-num">{w.activeJobs}</td>
                      <td className="tt-num">{fmtCount(w.processedJobs)}</td>
                      <td className={`tt-num ${w.failedJobs > 0 ? 'tt-red' : 'tt-dim'}`}>
                        {fmtCount(w.failedJobs)}
                      </td>
                      <td className="tt-num tt-green">{okRate}</td>
                      <td className="tt-num tt-dim">{fmtRelAge(w.lastSeen, now)}</td>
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

  if (state.view === 'crons') {
    const crons = visibleCrons(state);
    return (
      <div className="tt-pane">
        <div className="tt-pane-head">
          <span className="tt-bold">Cron Schedules</span>
          <span className="tt-dim">{crons.length} total · X delete</span>
        </div>
        <div className="tt-scroll">
          <table className="tt-table">
            <thead>
              <tr>
                <th className="tt-col-ptr" />
                <th>CRON</th>
                <th>QUEUE</th>
                <th>SCHEDULE</th>
                <th className="tt-num">NEXT RUN</th>
                <th className="tt-num">RUNS</th>
              </tr>
            </thead>
            <tbody>
              {crons.length === 0 ? (
                <tr>
                  <td colSpan={6} className="tt-dim">
                    No cron schedules configured.
                  </td>
                </tr>
              ) : (
                crons.map((c, idx) => {
                  const sel = idx === state.selectedIndex;
                  const sched = c.schedule ?? (c.repeatEvery ? `every ${c.repeatEvery}ms` : '—');
                  return (
                    <tr
                      key={c.name}
                      className={sel ? 'tt-selected' : undefined}
                      onClick={() => onSelectIndex(idx)}
                    >
                      <td className="tt-accent tt-bold">{sel ? '▸' : ''}</td>
                      <td className={sel ? 'tt-accent tt-bold' : undefined}>{c.name}</td>
                      <td>{c.queue}</td>
                      <td className="tt-cyan">{sched}</td>
                      <td className="tt-num">{fmtCountdown(c.nextRun, now)}</td>
                      <td className="tt-num">{fmtCount(c.executions)}</td>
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

  if (state.view === 'webhooks') {
    const hooks = visibleWebhooks(state);
    return (
      <div className="tt-pane">
        <div className="tt-pane-head">
          <span className="tt-bold">Webhooks</span>
          <span className="tt-dim">{hooks.length} total · e toggle · X remove</span>
        </div>
        <div className="tt-scroll">
          <table className="tt-table">
            <thead>
              <tr>
                <th className="tt-col-ptr" />
                <th>ID</th>
                <th>STATE</th>
                <th>QUEUE</th>
                <th>URL</th>
                <th className="tt-num">OK</th>
                <th className="tt-num">FAIL</th>
              </tr>
            </thead>
            <tbody>
              {hooks.length === 0 ? (
                <tr>
                  <td colSpan={7} className="tt-dim">
                    No webhooks configured.
                  </td>
                </tr>
              ) : (
                hooks.map((w, idx) => {
                  const sel = idx === state.selectedIndex;
                  return (
                    <tr
                      key={w.id}
                      className={sel ? 'tt-selected' : undefined}
                      onClick={() => onSelectIndex(idx)}
                    >
                      <td className="tt-accent tt-bold">{sel ? '▸' : ''}</td>
                      <td className={sel ? 'tt-accent tt-bold' : undefined}>{w.id}</td>
                      <td className={w.enabled ? 'tt-green' : 'tt-yellow'}>
                        {w.enabled ? 'ON' : 'OFF'}
                      </td>
                      <td>{w.queue ?? '*'}</td>
                      <td className="tt-url">{w.url}</td>
                      <td className="tt-num tt-green">{fmtCount(w.successCount)}</td>
                      <td className={`tt-num ${w.failureCount > 0 ? 'tt-red' : 'tt-dim'}`}>
                        {fmtCount(w.failureCount)}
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

  const events = visibleActivity(state);
  const windowSize = 12;
  const clampedSel = Math.max(0, Math.min(state.selectedIndex, Math.max(0, events.length - 1)));
  let start = Math.max(0, clampedSel - Math.floor(windowSize / 2));
  if (start + windowSize > events.length) start = Math.max(0, events.length - windowSize);
  const visibleRows = events.slice(start, start + windowSize);
  return (
    <div className="tt-pane">
      <div className="tt-pane-head">
        <span className="tt-bold">Live Activity Feed</span>
        <span className="tt-dim">{events.length} events · M compact memory</span>
      </div>
      <div className="tt-activity-list">
        {visibleRows.length === 0 ? (
          <div className="tt-empty">No matching activity events.</div>
        ) : (
          visibleRows.map((ev, idx) => {
            const absIdx = start + idx;
            const sel = absIdx === state.selectedIndex;
            const badgeCls =
              ev.level === 'error'
                ? 'tt-red tt-bold'
                : ev.level === 'warn'
                  ? 'tt-yellow tt-bold'
                  : ev.level === 'ok'
                    ? 'tt-green'
                    : 'tt-cyan';
            return (
              <div
                key={`${ev.at}-${absIdx}`}
                className={`tt-activity-row ${sel ? 'tt-selected' : ''}`}
                onClick={() => onSelectIndex(absIdx)}
              >
                <span className="tt-accent tt-bold">{sel ? '▸' : ' '}</span>
                <span className="tt-dim">{fmtClock(ev.at)}</span>
                <span className={badgeCls}>{ev.level.toUpperCase().padEnd(4, ' ')}</span>
                <span>{ev.message}</span>
              </div>
            );
          })
        )}
      </div>
    </div>
  );
}
