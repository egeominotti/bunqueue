import type { K8sClusterEngine } from '../../lib/k8s-simulator/engine';
import type { BrokerPod, ClusterSnapshot } from '../../lib/k8s-simulator/types';

interface Props {
  snap: ClusterSnapshot;
  engine: K8sClusterEngine;
  selectedPodId: string | null;
  onSelectPod: (id: string) => void;
}

function statusClass(pod: BrokerPod): string {
  if (pod.phase === 'Crashed' || pod.phase === 'Partitioned') return 'is-err';
  if (pod.phase === 'Draining' || !pod.ready) return 'is-warn';
  if (pod.phase === 'ContainerCreating' || pod.phase === 'Pending') return 'is-info';
  return 'is-ok';
}

export default function PodMatrix({ snap, engine, selectedPodId, onSelectPod }: Props) {
  return (
    <section className="ksim-panel">
      <div className="ksim-panel-head">
        <h2 className="ksim-panel-title">Pods &amp; Nodes</h2>
        <span className="ksim-panel-meta">
          kubectl -n bunqueue get pods -o wide · rev {snap.revision}
        </span>
      </div>

      <div className="ksim-table-scroll">
        <table className="ksim-table">
          <thead>
            <tr>
              <th>Pod</th>
              <th>Node</th>
              <th>Phase</th>
              <th>/ready</th>
              <th>Leases</th>
              <th>RSS</th>
              <th>Inject fault</th>
            </tr>
          </thead>
          <tbody>
            {snap.pods.map((pod) => (
              <tr
                key={pod.id}
                className={pod.id === selectedPodId ? 'is-selected' : undefined}
                onClick={() => onSelectPod(pod.id)}
              >
                <td className="ksim-mono">
                  <strong>{pod.id}</strong>
                </td>
                <td className="ksim-mono">{pod.nodeId}</td>
                <td>
                  <span className={`ksim-pill ${statusClass(pod)}`}>{pod.phase}</span>
                </td>
                <td>
                  <span className={`ksim-pill ${pod.readyCode === 200 ? 'is-ok' : 'is-warn'}`}>
                    {pod.readyCode}
                  </span>
                </td>
                <td className="ksim-mono">{pod.ownedLeases}</td>
                <td className="ksim-mono">{pod.rssMiB} / 512M</td>
                <td>
                  <div className="ksim-actions" onClick={(e) => e.stopPropagation()}>
                    <button
                      type="button"
                      className="ksim-btn ksim-btn-xs is-warn"
                      disabled={pod.phase !== 'Running'}
                      onClick={() => engine.drainPod(pod.id, true)}
                      title="Graceful SIGTERM drain (checks PDB)"
                    >
                      SIGTERM
                    </button>
                    <button
                      type="button"
                      className="ksim-btn ksim-btn-xs is-danger"
                      disabled={pod.phase === 'Crashed'}
                      onClick={() => engine.killPod(pod.id)}
                      title="Immediate SIGKILL crash"
                    >
                      SIGKILL
                    </button>
                    <button
                      type="button"
                      className="ksim-btn ksim-btn-xs"
                      disabled={pod.phase !== 'Running'}
                      onClick={() => engine.partitionPod(pod.id)}
                      title="Network blackhole from PostgreSQL to test stale ACK fencing"
                    >
                      Split
                    </button>
                  </div>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div className="ksim-nodes-strip">
        {snap.nodes.map((node) => (
          <button
            key={node.id}
            type="button"
            className={`ksim-btn ksim-btn-xs ${node.status === 'NotReady' ? 'is-danger' : ''}`}
            disabled={node.status === 'NotReady'}
            onClick={() => engine.powerOffNode(node.id)}
          >
            {node.id} ({node.zone}): {node.status === 'Ready' ? 'Power off' : 'NotReady'}
          </button>
        ))}
      </div>
    </section>
  );
}
