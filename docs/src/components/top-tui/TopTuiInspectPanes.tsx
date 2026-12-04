/** Help overlay, DLQ Triage, Queue Inspect, and Job+Logs Inspect panes for the browser simulator. */

import { inspectJobRows, visibleDlqClusters } from '../../../../src/cli/top/selectors';
import type { KeyEvent, TopState } from '../../../../src/cli/top/types';
import { StackedMixBar } from './TopTuiMeters';
import { fmtClock, fmtCount, fmtRelAge } from './topTuiTheme';

interface InspectProps {
  readonly state: TopState;
  readonly onSelectIndex: (index: number) => void;
  readonly onSelectJobIndex: (index: number) => void;
  readonly onKey: (key: KeyEvent) => void;
}

const HELP_BINDINGS: readonly [string, string][] = [
  ['1..8 / Tab', 'Switch: Queues, Workers, Crons, DLQ, Hooks, Activity, Workflows, Nodes'],
  ['↑↓ / j k', 'Move selection (g / G jump top / bottom)'],
  ['Enter / Esc', 'Drill down (Queue/Job/Workflow) or focus node / go back'],
  ['[ / ] / a (Nodes)', 'Cycle focused cluster node / return to ALL NODES aggregate'],
  [':  /  s / S', 'k9s command palette (:nodes, :node <id|all>) / live filter / sort or signal'],
  ['t / v / + - / Space', 'Cycle theme / split preview / speed / freeze polling'],
  ['p / l / c / n / D', 'Pause/resume, rate limit, concurrency, push job, drain [y/N]'],
  ['d (then R / A / P)', 'DLQ clusters -> canary retry / retry all / purge [y/N]'],
  ['x / m / X (in Job)', 'Cancel [y/N] / promote delayed / discard to DLQ [y/N]'],
  ['e / X (Hooks/Crons)', 'Toggle webhook enabled / delete cron or webhook [y/N]'],
  ['M / r', 'Compact memory [y/N] / refresh now'],
];

export function TopTuiInspectPane({ state, onSelectIndex, onSelectJobIndex, onKey }: InspectProps) {
  const now = state.snapshot?.timestamp ?? Date.now();

  if (state.showHelp) {
    return (
      <div className="tt-pane">
        <div className="tt-pane-head">
          <span className="tt-magenta tt-bold">Keybindings &amp; Commands</span>
          <button type="button" className="tt-inline-btn" onClick={() => onKey({ name: 'escape' })}>
            Esc or ? to close
          </button>
        </div>
        <div className="tt-help-grid">
          {HELP_BINDINGS.map(([k, desc]) => (
            <div key={k} className="tt-help-row">
              <span className="tt-accent tt-bold">{k}</span>
              <span className="tt-dim">{desc}</span>
            </div>
          ))}
        </div>
      </div>
    );
  }

  if (state.inspectJobId) {
    const data = state.inspectJobData;
    return (
      <div className="tt-pane">
        <div className="tt-pane-head">
          <span className="tt-magenta tt-bold">Inspect Job: {state.inspectJobId}</span>
          <span className="tt-dim">x cancel · m promote · X discard · Esc back</span>
        </div>
        {!data || data.id !== state.inspectJobId ? (
          <div className="tt-empty">Loading job details and logs…</div>
        ) : (
          <div className="tt-detail-body">
            <div className="tt-meta-strip">
              <span>
                <em className="tt-dim">Queue:</em>{' '}
                <strong className="tt-accent">{data.queue}</strong>
              </span>
              <span>
                <em className="tt-dim">Name:</em> {data.name}
              </span>
              <span>
                <em className="tt-dim">State:</em> <strong>{data.state}</strong>
              </span>
              <span>
                <em className="tt-dim">Attempts:</em> {data.attempts}/{data.maxAttempts}
              </span>
              <span>
                <em className="tt-dim">Progress:</em> {data.progress}%
              </span>
              <span>
                <em className="tt-dim">Age:</em> {fmtRelAge(data.createdAt, now)}
              </span>
            </div>
            <div className="tt-detail-cols">
              <div>
                <div className="tt-cyan tt-bold tt-subhead">Payload (redacted preview)</div>
                <pre className="tt-payload">{data.dataPreview}</pre>
              </div>
              <div>
                <div className="tt-yellow tt-bold tt-subhead">Job Logs ({data.logs.length})</div>
                <div className="tt-logs">
                  {data.logs.length === 0 ? (
                    <div className="tt-dim">No logs recorded for this job.</div>
                  ) : (
                    data.logs.map((log, idx) => (
                      <div key={idx} className="tt-log-line">
                        <span className="tt-dim">{fmtClock(log.timestamp)}</span>
                        <span
                          className={
                            log.level === 'error'
                              ? 'tt-red tt-bold'
                              : log.level === 'warn'
                                ? 'tt-yellow'
                                : 'tt-cyan'
                          }
                        >
                          {log.level.toUpperCase()}
                        </span>
                        <span>{log.message}</span>
                      </div>
                    ))
                  )}
                </div>
              </div>
            </div>
          </div>
        )}
      </div>
    );
  }

  if (state.inspectQueue) {
    const data = state.inspectData;
    const jobs = inspectJobRows(state);
    return (
      <div className="tt-pane">
        <div className="tt-pane-head">
          <span className="tt-accent tt-bold">Inspect Queue: {state.inspectQueue}</span>
          <span className="tt-dim">Enter job detail · l/c/n/p/d/D · Esc back</span>
        </div>
        {!data || data.name !== state.inspectQueue ? (
          <div className="tt-empty">Loading queue detail…</div>
        ) : (
          <div className="tt-detail-body">
            <div className="tt-meta-strip">
              <span>
                <em className="tt-dim">State:</em>{' '}
                <strong className={data.paused ? 'tt-yellow' : 'tt-green'}>
                  {data.paused ? 'PAUSED' : 'RUNNING'}
                </strong>
              </span>
              <span>
                <em className="tt-dim">Rate:</em>{' '}
                <span className="tt-cyan">
                  {data.limits?.rateLimit ? `${data.limits.rateLimit}/s` : 'unlimited'}
                </span>
              </span>
              <span>
                <em className="tt-dim">Concurrency:</em>{' '}
                <span className="tt-cyan">
                  {data.limits?.concurrencyLimit
                    ? `${data.limits.activeCount}/${data.limits.concurrencyLimit}`
                    : 'unlimited'}
                </span>
              </span>
              <span className="tt-mix-inline">
                <em className="tt-dim">Mix:</em>{' '}
                <StackedMixBar
                  waiting={data.counts.waiting + data.counts.prioritized + data.counts.paused}
                  active={data.counts.active}
                  delayed={data.counts.delayed}
                  dlq={data.counts.failed}
                />
              </span>
            </div>
            <div className="tt-scroll">
              <table className="tt-table">
                <thead>
                  <tr>
                    <th className="tt-col-ptr" />
                    <th>JOB ID</th>
                    <th>STATE</th>
                    <th className="tt-num">PRIO</th>
                    <th className="tt-num">ATT</th>
                    <th className="tt-num">PROG</th>
                    <th className="tt-num">AGE</th>
                  </tr>
                </thead>
                <tbody>
                  {jobs.length === 0 ? (
                    <tr>
                      <td colSpan={7} className="tt-dim">
                        No preview jobs in this queue.
                      </td>
                    </tr>
                  ) : (
                    jobs.map((j, idx) => {
                      const sel = idx === state.inspectJobIndex;
                      const stateCls =
                        j.stateLabel === 'active'
                          ? 'tt-green'
                          : j.stateLabel === 'dlq'
                            ? 'tt-red'
                            : j.stateLabel === 'delayed' || j.stateLabel === 'paused'
                              ? 'tt-yellow'
                              : 'tt-cyan';
                      return (
                        <tr
                          key={j.id}
                          className={sel ? 'tt-selected' : undefined}
                          onClick={() => onSelectJobIndex(idx)}
                          onDoubleClick={() => {
                            onSelectJobIndex(idx);
                            onKey({ name: 'enter' });
                          }}
                        >
                          <td className="tt-accent tt-bold">{sel ? '▸' : ''}</td>
                          <td className={sel ? 'tt-accent tt-bold' : undefined}>{j.id}</td>
                          <td className={stateCls}>{j.stateLabel}</td>
                          <td className="tt-num">{j.priority}</td>
                          <td className="tt-num">{j.attempts}</td>
                          <td className="tt-num">{j.progress}%</td>
                          <td className="tt-num tt-dim">{fmtRelAge(j.createdAt, now)}</td>
                        </tr>
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </div>
    );
  }

  const queue = state.dlqQueue ?? state.selectedQueueName;
  const triage = state.dlqTriage;
  const clusters = visibleDlqClusters(state);
  return (
    <div className="tt-pane">
      <div className="tt-pane-head">
        <span className="tt-red tt-bold">DLQ Triage: {queue ?? '—'}</span>
        <span className="tt-dim">
          {clusters.length} cluster{clusters.length === 1 ? '' : 's'} · Enter sample · R/A/P
        </span>
      </div>
      {!queue ? (
        <div className="tt-empty">
          Select a queue first, then press &apos;d&apos; for DLQ triage.
        </div>
      ) : !triage || triage.queue !== queue ? (
        <div className="tt-empty">Loading DLQ entries for &quot;{queue}&quot;…</div>
      ) : triage.totalInDlq === 0 ? (
        <div className="tt-empty tt-green tt-bold">✓ DLQ is empty for &quot;{queue}&quot;.</div>
      ) : (
        <div className="tt-dlq-body">
          <div className="tt-dlq-summary">
            <span>
              <em className="tt-dim">Analyzed</em>{' '}
              <strong>
                {triage.analyzed}/{fmtCount(triage.totalInDlq)}
              </strong>{' '}
              entries
            </span>
            <span className="tt-dim">
              {Object.entries(triage.byReason)
                .filter(([, n]) => n > 0)
                .map(([k, v]) => `${k}=${fmtCount(v)}`)
                .join(' · ')}
            </span>
          </div>
          <div className="tt-dlq-list">
            {clusters.map((c, idx) => {
              const sel = idx === state.selectedIndex;
              return (
                <div
                  key={c.fingerprint}
                  className={`tt-dlq-row ${sel ? 'tt-selected' : ''}`}
                  onClick={() => onSelectIndex(idx)}
                  onDoubleClick={() => {
                    onSelectIndex(idx);
                    onKey({ name: 'enter' });
                  }}
                >
                  <div className="tt-dlq-main">
                    <span className="tt-accent tt-bold">{sel ? '▸' : ' '}</span>
                    <span className="tt-red tt-bold">
                      #{idx + 1} {c.count} ({(c.share * 100).toFixed(1)}%)
                    </span>
                    <span className="tt-yellow">[{c.primaryReason}]</span>
                    <span className={sel ? 'tt-bold' : undefined}>{c.normalizedError}</span>
                  </div>
                  <div className="tt-dlq-sub tt-dim">
                    attempts: {c.attemptPattern} · samples: {c.sampleJobIds.slice(0, 3).join(', ')}
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}
