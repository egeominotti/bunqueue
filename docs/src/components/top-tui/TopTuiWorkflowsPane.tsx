/** `[7] Workflows` execution table and step-timeline inspector for the browser `bunqueue top` simulator. */

import { visibleWorkflows } from '../../../../src/cli/top/selectors';
import type {
  KeyEvent,
  TopState,
  WorkflowExecutionRow,
  WorkflowStateName,
} from '../../../../src/cli/top/types';
import { fmtCountdown, fmtRelAge } from './topTuiTheme';

function fmtDur(ms: number): string {
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const sec = Math.floor(ms / 1000);
  if (sec < 60) return `${(ms / 1000).toFixed(1)}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m${String(sec % 60).padStart(2, '0')}s`;
  return `${Math.floor(min / 60)}h${String(min % 60).padStart(2, '0')}m`;
}

interface WorkflowsPaneProps {
  readonly state: TopState;
  readonly onSelectIndex: (index: number) => void;
  readonly onKey: (key: KeyEvent) => void;
}

function stateClass(state: WorkflowStateName | string): string {
  if (state === 'running') return 'tt-green tt-bold';
  if (state === 'waiting') return 'tt-cyan';
  if (state === 'completed') return 'tt-dim';
  if (state === 'cancelled') return 'tt-yellow';
  if (state === 'compensating') return 'tt-yellow tt-bold';
  return 'tt-red tt-bold';
}

function waitSummary(row: WorkflowExecutionRow, now: number): string {
  if (row.waitEvent) return `gate:${row.waitEvent}`;
  if (row.sleepWakeAt !== null) return `sleep:${fmtCountdown(row.sleepWakeAt, now)}`;
  if (row.needsRollback) return 'rollback-owed';
  return '-';
}

export function TopTuiWorkflowsPane({ state, onSelectIndex, onKey }: WorkflowsPaneProps) {
  const now = state.snapshot?.timestamp ?? Date.now();

  if (state.inspectWorkflowId) {
    const data = state.inspectWorkflowData;
    return (
      <div className="tt-pane">
        <div className="tt-pane-head">
          <span className="tt-accent tt-bold">Workflow: {state.inspectWorkflowId}</span>
          <span className="tt-dim">s send signal · Esc back</span>
        </div>
        {!data || data.execution.id !== state.inspectWorkflowId ? (
          <div className="tt-empty">Loading workflow execution…</div>
        ) : (
          <div className="tt-detail-body">
            <div className="tt-meta-strip">
              <span>
                <em className="tt-dim">Name:</em> <strong>{data.execution.workflowName}</strong>
              </span>
              <span>
                <em className="tt-dim">State:</em>{' '}
                <strong className={stateClass(data.execution.state)}>{data.execution.state}</strong>
              </span>
              <span>
                <em className="tt-dim">Node:</em> #{data.execution.currentNodeIndex}
              </span>
              <span>
                <em className="tt-dim">Wait:</em>{' '}
                <span className="tt-cyan">{waitSummary(data.execution, now)}</span>
              </span>
              <span>
                <em className="tt-dim">Hash:</em> {data.definitionHash ?? '-'}
              </span>
              <span>
                <em className="tt-dim">Age:</em> {fmtRelAge(data.execution.createdAt, now)}
              </span>
            </div>
            {data.errorPreview && (
              <div className="tt-red tt-bold" style={{ fontSize: '0.78rem' }}>
                Error: {data.errorPreview}
              </div>
            )}
            <div className="tt-detail-cols">
              <div>
                <div className="tt-accent tt-bold tt-subhead">Steps ({data.steps.length})</div>
                <div className="tt-scroll">
                  <table className="tt-table">
                    <thead>
                      <tr>
                        <th>STATUS</th>
                        <th>STEP</th>
                        <th className="tt-num">ATT</th>
                        <th className="tt-num">DUR</th>
                        <th>OUTPUT / ERROR</th>
                      </tr>
                    </thead>
                    <tbody>
                      {data.steps.map((step) => (
                        <tr key={step.name}>
                          <td className={stateClass(step.status)}>{step.status}</td>
                          <td className="tt-bold">{step.name}</td>
                          <td className="tt-num tt-dim">{step.attempts}</td>
                          <td className="tt-num tt-dim">
                            {step.durationMs !== null ? fmtDur(step.durationMs) : '-'}
                          </td>
                          <td
                            className={step.errorPreview ? 'tt-red' : 'tt-dim'}
                            style={{
                              maxWidth: '175px',
                              overflow: 'hidden',
                              textOverflow: 'ellipsis',
                            }}
                            title={step.errorPreview ?? step.resultPreview ?? undefined}
                          >
                            {step.errorPreview ?? step.resultPreview ?? '-'}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
              <div>
                <div className="tt-cyan tt-bold tt-subhead">
                  Signals ({data.signals.length}) &amp; Input
                </div>
                <div className="tt-logs">
                  {data.signals.length === 0 ? (
                    <div className="tt-dim">
                      No signals delivered yet. Press &apos;s&apos; to wake a waitFor gate.
                    </div>
                  ) : (
                    data.signals.map((sig, idx) => (
                      <div key={`${sig.event}-${idx}`} className="tt-log-line">
                        <span className="tt-cyan tt-bold">{sig.event}</span>
                        {sig.receivedAt !== null && (
                          <span className="tt-dim">{fmtRelAge(sig.receivedAt, now)}</span>
                        )}
                        <span>{sig.payloadPreview}</span>
                      </div>
                    ))
                  )}
                </div>
                <pre className="tt-payload">{data.inputPreview}</pre>
              </div>
            </div>
          </div>
        )}
      </div>
    );
  }

  const wf = state.workflows;
  const rows = visibleWorkflows(state);
  return (
    <div className="tt-pane">
      <div className="tt-pane-head">
        <span className="tt-bold">Workflows</span>
        <span className="tt-dim">
          {wf
            ? `${rows.length}/${wf.summary.total} · Enter inspect · s send signal`
            : 'Loading workflows…'}
        </span>
      </div>
      {!wf ? (
        <div className="tt-empty">Loading workflow executions…</div>
      ) : (
        <div className="tt-detail-body">
          <div className="tt-meta-strip">
            <span className="tt-dim">{wf.targetLabel}</span>
            <span className="tt-green">run:{wf.summary.running}</span>
            <span className="tt-cyan">wait:{wf.summary.waiting}</span>
            <span className="tt-dim">done:{wf.summary.completed}</span>
            <span className={wf.summary.failed > 0 ? 'tt-red' : 'tt-dim'}>
              fail:{wf.summary.failed}
            </span>
            <span className={wf.summary.stuck > 0 ? 'tt-red tt-bold' : 'tt-dim'}>
              stuck:{wf.summary.stuck}
              {wf.summary.stuck > 0 ? ' !' : ''}
            </span>
          </div>
          <div className="tt-scroll">
            <table className="tt-table">
              <thead>
                <tr>
                  <th className="tt-col-ptr" />
                  <th>EXECUTION</th>
                  <th>WORKFLOW</th>
                  <th>STATE</th>
                  <th className="tt-num">STEPS</th>
                  <th>WAIT / GATE</th>
                  <th className="tt-num">AGE</th>
                  <th className="tt-num">DUR</th>
                </tr>
              </thead>
              <tbody>
                {rows.length === 0 ? (
                  <tr>
                    <td colSpan={8} className="tt-dim">
                      No workflow executions match filter.
                    </td>
                  </tr>
                ) : (
                  rows.map((row, idx) => {
                    const sel = idx === state.selectedIndex;
                    const dur = Math.max(0, (row.completedAt ?? now) - row.createdAt);
                    return (
                      <tr
                        key={row.id}
                        className={sel ? 'tt-selected' : undefined}
                        onClick={() => onSelectIndex(idx)}
                        onDoubleClick={() => {
                          onSelectIndex(idx);
                          onKey({ name: 'enter' });
                        }}
                      >
                        <td className="tt-accent tt-bold">{sel ? '▸' : ''}</td>
                        <td className={sel ? 'tt-accent tt-bold' : undefined}>{row.id}</td>
                        <td>{row.workflowName}</td>
                        <td className={stateClass(row.state)}>
                          {row.state === 'compensation-stuck' ? 'comp-stuck' : row.state}
                        </td>
                        <td className="tt-num">
                          {row.completedSteps}/{row.stepCount}
                        </td>
                        <td className="tt-dim">{waitSummary(row, now)}</td>
                        <td className="tt-num tt-dim">{fmtRelAge(row.createdAt, now)}</td>
                        <td className="tt-num">{fmtDur(dur)}</td>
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
