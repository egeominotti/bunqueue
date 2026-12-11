import { useState } from 'react';
import type { TutorialRunResult, TutorialSnapshot } from '../../lib/tutorial/types';
import PipelineLanes from './PipelineLanes';

export type OutputTab = 'console' | 'lanes' | 'stream';

interface OutputPaneProps {
  activeTab: OutputTab;
  onSelectTab: (tab: OutputTab) => void;
  snapshot: TutorialSnapshot;
  result: TutorialRunResult | null;
  isRunning: boolean;
  sandboxMode: boolean;
}

function fmt(value: unknown): string {
  if (typeof value === 'string') return value;
  try {
    const s = JSON.stringify(value);
    return s.length > 72 ? `${s.slice(0, 69)}...` : s;
  } catch {
    return String(value);
  }
}

export default function OutputPane(props: OutputPaneProps) {
  const { activeTab, onSelectTab, snapshot, result, isRunning, sandboxMode } = props;
  const [showEvents, setShowEvents] = useState(false);
  const streams = Object.entries(snapshot.streams);
  const swCount = streams.length + snapshot.workflows.length;
  const tabs: ReadonlyArray<[OutputTab, string, number]> = [
    ['console', 'Console & Check', snapshot.logs.length],
    ['lanes', 'Queue Lanes', snapshot.jobs.length],
    ['stream', 'Stream & Workflow', swCount],
  ];
  const title = result?.passed
    ? sandboxMode
      ? 'Executed cleanly'
      : 'Passed ✓'
    : result?.error
      ? 'Runtime Error'
      : 'Check Failed';

  return (
    <section className="bqt-output" aria-label="Execution output and visualizers">
      <header className="bqt-pane-head bqt-tabs-head">
        <div className="bqt-tabs" role="tablist" aria-label="Output views">
          {tabs.map(([id, label, count]) => (
            <button
              key={id}
              type="button"
              role="tab"
              aria-selected={activeTab === id}
              className={`bqt-tab ${activeTab === id ? 'is-active' : ''}`}
              onClick={() => onSelectTab(id)}
            >
              {label}
              <span className="bqt-tab-count">{count}</span>
            </button>
          ))}
        </div>
        {result && !isRunning && <span className="bqt-duration">{result.durationMs}ms</span>}
      </header>

      <div className="bqt-output-body">
        {activeTab === 'console' && (
          <div className="bqt-console-wrap">
            {isRunning ? (
              <div className="bqt-banner bqt-banner--running" role="status">
                <span className="bqt-pulse" aria-hidden="true" />
                Executing in browser sandbox...
              </div>
            ) : result ? (
              <div
                className={`bqt-banner ${result.passed ? 'bqt-banner--pass' : 'bqt-banner--fail'}`}
                role="status"
              >
                <span className="bqt-banner-title">{title}</span>
                <span className="bqt-banner-msg">{result.error ?? result.checkMessage}</span>
              </div>
            ) : (
              <div className="bqt-banner bqt-banner--idle">
                Press <strong>Run</strong> (or <code>Cmd/Ctrl+Enter</code>) to execute your code.
              </div>
            )}

            <div className="bqt-log-list" aria-label="Console output">
              {snapshot.logs.length === 0 ? (
                <div className="bqt-empty-inline">No console output yet.</div>
              ) : (
                snapshot.logs.map((entry, idx) => (
                  <div key={idx} className={`bqt-log-row bqt-log--${entry.level}`}>
                    <span className="bqt-log-time">+{entry.timeMs}ms</span>
                    <span className="bqt-log-lvl">{entry.level}</span>
                    <span className="bqt-log-msg">{entry.message}</span>
                  </div>
                ))
              )}
            </div>

            {snapshot.events.length > 0 && (
              <div className="bqt-events-box">
                <button
                  type="button"
                  className="bqt-events-toggle"
                  aria-expanded={showEvents}
                  onClick={() => setShowEvents((v) => !v)}
                >
                  {showEvents ? 'Hide' : 'Show'} Runtime Events ({snapshot.events.length})
                </button>
                {showEvents && (
                  <div className="bqt-events-list">
                    {snapshot.events.map((ev, idx) => (
                      <span key={idx} className="bqt-event-chip">
                        {ev}
                      </span>
                    ))}
                  </div>
                )}
              </div>
            )}
          </div>
        )}

        {activeTab === 'lanes' && <PipelineLanes jobs={snapshot.jobs} />}

        {activeTab === 'stream' && (
          <div className="bqt-sw-wrap">
            {swCount === 0 ? (
              <div className="bqt-empty-state">
                No active streams or workflows yet. Stream tokens with <code>job.stream()</code> or
                orchestrate sagas with <code>new Workflow()</code>.
              </div>
            ) : (
              <>
                {streams.length > 0 && (
                  <div className="bqt-sw-section">
                    <h3 className="bqt-sw-heading">Live Token Streams</h3>
                    <div className="bqt-stream-grid">
                      {streams.map(([jobId, chunks]) => (
                        <div key={jobId} className="bqt-stream-card">
                          <div className="bqt-stream-head">
                            <span className="bqt-mono">job #{jobId}</span>
                            <span className="bqt-pill bqt-pill--stream">
                              {chunks.length} {chunks.length === 1 ? 'chunk' : 'chunks'}
                            </span>
                          </div>
                          <div className="bqt-stream-text">
                            {chunks.join('')}
                            {isRunning && <span className="bqt-cursor" aria-hidden="true" />}
                          </div>
                        </div>
                      ))}
                    </div>
                  </div>
                )}

                {snapshot.workflows.length > 0 && (
                  <div className="bqt-sw-section">
                    <h3 className="bqt-sw-heading">Workflow Timelines</h3>
                    <div className="bqt-wf-list">
                      {snapshot.workflows.map((wf) => (
                        <article key={wf.id} className="bqt-wf-card">
                          <header className="bqt-wf-head">
                            <span className="bqt-wf-name">{wf.workflowName}</span>
                            <span className="bqt-mono bqt-wf-id">{wf.id}</span>
                            <span className={`bqt-wf-state bqt-wf-state--${wf.state}`}>
                              {wf.state}
                            </span>
                            {wf.rollbackStatus === 'completed' && (
                              <span className="bqt-pill bqt-pill--retry">rollback completed</span>
                            )}
                            {wf.waitingFor && (
                              <span className="bqt-pill bqt-pill--delay">
                                waiting: {wf.waitingFor}
                              </span>
                            )}
                          </header>
                          {Object.keys(wf.signals).length > 0 && (
                            <div className="bqt-wf-signals">
                              {Object.entries(wf.signals).map(([sig, val]) => (
                                <span key={sig} className="bqt-pill bqt-pill--group">
                                  signal:{sig}={fmt(val)}
                                </span>
                              ))}
                            </div>
                          )}
                          <ol className="bqt-wf-steps">
                            {wf.steps.map((step, idx) => (
                              <li
                                key={`${step.name}-${idx}`}
                                className={`bqt-wf-step bqt-wf-step--${step.status}`}
                              >
                                <span className="bqt-wf-step-name">{step.name}</span>
                                <span className="bqt-wf-step-status">{step.status}</span>
                                {step.error ? (
                                  <span className="bqt-wf-step-err">{step.error}</span>
                                ) : (
                                  step.result !== undefined && (
                                    <span className="bqt-wf-step-res">{fmt(step.result)}</span>
                                  )
                                )}
                              </li>
                            ))}
                          </ol>
                        </article>
                      ))}
                    </div>
                  </div>
                )}
              </>
            )}
          </div>
        )}
      </div>
    </section>
  );
}
