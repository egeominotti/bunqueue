import { useEffect, useState } from 'react';
import { K8sClusterEngine } from '../../lib/k8s-simulator/engine';
import { K8S_SCENARIOS } from '../../lib/k8s-simulator/scenarios';
import ClusterControls from './ClusterControls';
import ClusterTopology from './ClusterTopology';
import PodMatrix from './PodMatrix';
import TelemetryAndLogs from './TelemetryAndLogs';
import '../../styles/docs-diagrams.css';
import '../../styles/k8s-iso.css';
import './k8s-sim.css';
import './k8s-sim-panels.css';

const POLL_MS = 140;
const SPEEDS = [0.5, 1, 2, 4] as const;

function formatClock(ms: number): string {
  const s = Math.floor(ms / 1000);
  return `t+${String(Math.floor(s / 60)).padStart(2, '0')}:${String(s % 60).padStart(2, '0')}`;
}

export default function K8sSimulator() {
  const [engine] = useState(() => new K8sClusterEngine());
  const [snap, setSnap] = useState(() => engine.snapshot());
  const [selectedPodId, setSelectedPodId] = useState<string | null>(null);

  useEffect(() => {
    engine.start();
    engine.enqueueBurst(60);
    const id = setInterval(() => setSnap(engine.snapshot()), POLL_MS);
    return () => {
      clearInterval(id);
      engine.destroy();
    };
  }, [engine]);

  const activeScenarioObj = K8S_SCENARIOS.find((s) => s.id === snap.activeScenario);

  return (
    <div className="ksim not-content">
      <div className="ksim-bar">
        <div className="ksim-bar-group">
          <button
            type="button"
            className={`ksim-btn ${!snap.config.paused ? 'is-active' : ''}`}
            aria-pressed={snap.config.paused}
            onClick={() => engine.setConfig({ paused: !snap.config.paused })}
          >
            {snap.config.paused ? 'Resume' : 'Pause'}
          </button>
          {SPEEDS.map((sp) => (
            <button
              key={sp}
              type="button"
              className={`ksim-btn ksim-btn-xs ${snap.config.speed === sp ? 'is-active' : ''}`}
              aria-pressed={snap.config.speed === sp}
              onClick={() => engine.setConfig({ speed: sp })}
            >
              {sp}×
            </button>
          ))}
          <span className="ksim-clock">{formatClock(snap.simTimeMs)}</span>
        </div>

        <div className="ksim-bar-group">
          <span className="ksim-panel-meta">
            k8s: {snap.serviceEndpoints.length}/{snap.config.desiredReplicas} Ready · PG{' '}
            {snap.postgres.status}
          </span>
          <button
            type="button"
            className="ksim-btn"
            onClick={() => {
              engine.reset();
              setSelectedPodId(null);
            }}
          >
            Reset
          </button>
        </div>
      </div>

      <div className="ksim-scenarios">
        <span className="ksim-scenarios-label">Scenarios:</span>
        {K8S_SCENARIOS.map((sc) => (
          <button
            key={sc.id}
            type="button"
            className={`ksim-btn ${snap.activeScenario === sc.id ? 'is-active' : ''}`}
            aria-pressed={snap.activeScenario === sc.id}
            title={sc.summary}
            onClick={() => {
              engine.setScenario(sc.id);
              sc.run(engine);
            }}
          >
            {sc.label}
          </button>
        ))}
        {activeScenarioObj && <span className="ksim-panel-meta">{activeScenarioObj.summary}</span>}
      </div>

      <div className="ksim-grid">
        <ClusterControls snap={snap} engine={engine} />
        <div className="ksim-main">
          <ClusterTopology
            snap={snap}
            selectedPodId={selectedPodId}
            onSelectPod={setSelectedPodId}
          />
          <PodMatrix
            snap={snap}
            engine={engine}
            selectedPodId={selectedPodId}
            onSelectPod={setSelectedPodId}
          />
          <TelemetryAndLogs snap={snap} />
        </div>
      </div>
    </div>
  );
}
