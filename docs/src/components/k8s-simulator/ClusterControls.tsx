import type { K8sClusterEngine } from '../../lib/k8s-simulator/engine';
import type { ClusterSnapshot } from '../../lib/k8s-simulator/types';

interface Props {
  snap: ClusterSnapshot;
  engine: K8sClusterEngine;
}

export default function ClusterControls({ snap, engine }: Props) {
  const { config, postgres } = snap;
  const connPct = Math.round((postgres.activeConnections / postgres.maxConnections) * 100);

  return (
    <aside className="ksim-panel" aria-label="Cluster controls">
      <div className="ksim-panel-head">
        <h2 className="ksim-panel-title">Cluster Controls</h2>
        <span className="ksim-panel-meta">PDB min={config.pdbMinAvailable}</span>
      </div>

      <div className="ksim-ctrl-group">
        <div className="ksim-field">
          <label htmlFor="ksim-replicas">
            Broker replicas <output>{config.desiredReplicas} pods</output>
          </label>
          <input
            id="ksim-replicas"
            type="range"
            min={1}
            max={6}
            value={config.desiredReplicas}
            onChange={(e) => engine.setConfig({ desiredReplicas: Number(e.target.value) })}
          />
        </div>

        <div className="ksim-field">
          <label htmlFor="ksim-produce">
            Producer load <output>{config.produceRate} jobs/s</output>
          </label>
          <input
            id="ksim-produce"
            type="range"
            min={0}
            max={400}
            step={10}
            value={config.produceRate}
            onChange={(e) => engine.setConfig({ produceRate: Number(e.target.value) })}
          />
        </div>

        <div className="ksim-field">
          <label htmlFor="ksim-workers">
            Worker concurrency <output>{config.workerSlots} slots</output>
          </label>
          <input
            id="ksim-workers"
            type="range"
            min={4}
            max={96}
            step={4}
            disabled={config.autoScaleWorkers}
            value={config.workerSlots}
            onChange={(e) => engine.setConfig({ workerSlots: Number(e.target.value) })}
          />
        </div>

        <div className="ksim-field">
          <label htmlFor="ksim-fail">
            Job error rate <output>{config.failRatePct}%</output>
          </label>
          <input
            id="ksim-fail"
            type="range"
            min={0}
            max={35}
            value={config.failRatePct}
            onChange={(e) => engine.setConfig({ failRatePct: Number(e.target.value) })}
          />
        </div>

        <label className="ksim-toggle">
          <span>KEDA / HPA worker autoscale</span>
          <input
            type="checkbox"
            checked={config.autoScaleWorkers}
            onChange={(e) => engine.setConfig({ autoScaleWorkers: e.target.checked })}
          />
        </label>
      </div>

      <div className="ksim-ctrl-group">
        <div className="ksim-panel-meta">
          PostgreSQL pool budget: {postgres.activeConnections}/{postgres.maxConnections} ({connPct}
          %)
        </div>
        <div className="ksim-meter" aria-hidden="true">
          <i style={{ width: `${Math.min(100, connPct)}%` }} />
        </div>
        <button type="button" className="ksim-btn" onClick={() => engine.enqueueBurst(250)}>
          +250 Job Burst (PUSHB)
        </button>
      </div>

      <div className="ksim-ctrl-group">
        <span className="ksim-panel-meta">Deployments &amp; Chaos</span>
        <div className="ksim-ops-grid">
          <button
            type="button"
            className={`ksim-btn ${snap.rolloutActive ? 'is-active' : ''}`}
            disabled={snap.rolloutActive}
            onClick={() => engine.triggerRollingUpdate()}
          >
            Rolling Update
          </button>
          <button
            type="button"
            className="ksim-btn is-warn"
            disabled={postgres.status !== 'Online'}
            onClick={() => engine.triggerRecreateUpgrade()}
          >
            Schema Recreate
          </button>
          <button
            type="button"
            className="ksim-btn is-danger"
            disabled={postgres.status !== 'Online'}
            onClick={() => engine.restartPostgres()}
          >
            Restart PG
          </button>
          <button
            type="button"
            className={`ksim-btn ${config.chaosMode ? 'is-active' : ''}`}
            aria-pressed={config.chaosMode}
            onClick={() => engine.setConfig({ chaosMode: !config.chaosMode })}
          >
            Chaos {config.chaosMode ? 'ON' : 'OFF'}
          </button>
        </div>
      </div>
    </aside>
  );
}
