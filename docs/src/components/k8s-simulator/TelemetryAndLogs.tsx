import { useState } from 'react';
import type { ClusterSnapshot, EventSource } from '../../lib/k8s-simulator/types';

interface Props {
  snap: ClusterSnapshot;
}

const FILTERS: { id: 'all' | EventSource; label: string }[] = [
  { id: 'all', label: 'All' },
  { id: 'kube', label: 'Kube' },
  { id: 'broker', label: 'Broker' },
  { id: 'postgres', label: 'PG' },
  { id: 'fencing', label: 'Fencing' },
];

function fmtTime(ms: number): string {
  const s = Math.floor(ms / 1000);
  const mins = Math.floor(s / 60);
  const rem = s % 60;
  return `${String(mins).padStart(2, '0')}:${String(rem).padStart(2, '0')}`;
}

export default function TelemetryAndLogs({ snap }: Props) {
  const [filter, setFilter] = useState<'all' | EventSource>('all');
  const { counters, history, events } = snap;
  const filtered = filter === 'all' ? events : events.filter((e) => e.source === filter);

  const maxRate = Math.max(40, ...history.map((h) => h.completedPerSec));
  const points = history
    .map((h, i) => {
      const x = history.length > 1 ? (i / (history.length - 1)) * 320 : 320;
      const y = 68 - (h.completedPerSec / maxRate) * 58;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(' ');

  const currentRate = history.length ? history[history.length - 1].completedPerSec : 0;

  return (
    <>
      <section className="ksim-panel">
        <div className="ksim-panel-head">
          <h2 className="ksim-panel-title">Conservation &amp; Invariant Proof</h2>
          <span className="ksim-panel-meta">
            Enqueued ({counters.enqueued}) = Waiting + Active + Completed + DLQ
          </span>
        </div>

        <div className="ksim-ledger">
          <div className="ksim-stat">
            <span className="ksim-stat-label">Waiting</span>
            <span className="ksim-stat-val">{counters.waiting}</span>
          </div>
          <div className="ksim-stat">
            <span className="ksim-stat-label">Active leases</span>
            <span className="ksim-stat-val">{counters.active}</span>
          </div>
          <div className="ksim-stat is-ok">
            <span className="ksim-stat-label">Completed</span>
            <span className="ksim-stat-val">{counters.completed.toLocaleString()}</span>
          </div>
          <div className="ksim-stat is-ok">
            <span className="ksim-stat-label">Lost / Dupes</span>
            <span className="ksim-stat-val">
              {counters.lostJobs} / {counters.duplicateCompletions}
            </span>
          </div>
          <div className={`ksim-stat ${counters.fencedAcks > 0 ? 'is-warn' : ''}`}>
            <span className="ksim-stat-label">Fenced ACKs</span>
            <span className="ksim-stat-val">{counters.fencedAcks}</span>
          </div>
          <div className="ksim-stat">
            <span className="ksim-stat-label">Handoffs</span>
            <span className="ksim-stat-val">{counters.leaseHandoffs}</span>
          </div>
          <div className="ksim-stat">
            <span className="ksim-stat-label">p99 pickup</span>
            <span className="ksim-stat-val">{counters.p99PickupMs} ms</span>
          </div>
        </div>
      </section>

      <div className="ksim-row-2">
        <section className="ksim-panel">
          <div className="ksim-panel-head">
            <h2 className="ksim-panel-title">Throughput</h2>
            <span className="ksim-panel-meta">
              {currentRate} jobs/s · DLQ {counters.dlq}
            </span>
          </div>
          <svg
            className="ksim-spark"
            viewBox="0 0 320 76"
            role="img"
            aria-label="Completed jobs per second"
          >
            <line x1="0" y1="68" x2="320" y2="68" stroke="var(--docs-line)" strokeWidth="1" />
            {points && (
              <polyline
                fill="none"
                stroke="var(--bqd-tone-emerald, #10b981)"
                strokeWidth="2"
                strokeLinejoin="round"
                points={points}
              />
            )}
          </svg>
        </section>

        <section className="ksim-panel">
          <div className="ksim-panel-head">
            <h2 className="ksim-panel-title">Cluster Events</h2>
            <div className="ksim-actions">
              {FILTERS.map((f) => (
                <button
                  key={f.id}
                  type="button"
                  className={`ksim-btn ksim-btn-xs ${filter === f.id ? 'is-active' : ''}`}
                  aria-pressed={filter === f.id}
                  onClick={() => setFilter(f.id)}
                >
                  {f.label}
                </button>
              ))}
            </div>
          </div>

          <ul className="ksim-log-list" role="log" aria-label="Cluster events">
            {filtered.slice(0, 28).map((ev) => (
              <li key={ev.id} className={`ksim-log-item is-${ev.severity}`}>
                <span className="ksim-log-t">{fmtTime(ev.simTimeMs)}</span>
                <span className="ksim-log-src">[{ev.source}]</span>
                <span>{ev.text}</span>
              </li>
            ))}
          </ul>
        </section>
      </div>
    </>
  );
}
