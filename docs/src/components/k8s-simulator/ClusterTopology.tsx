import { isoBox, isoCylinderBody } from '../diagrams/isoGeometry';
import type { BrokerPod, ClusterSnapshot } from '../../lib/k8s-simulator/types';

interface Props {
  snap: ClusterSnapshot;
  selectedPodId: string | null;
  onSelectPod: (id: string) => void;
}

function podTone(pod: BrokerPod): string {
  if (pod.phase === 'Crashed' || pod.phase === 'Partitioned') return 'rose';
  if (pod.phase === 'Draining' || !pod.ready) return 'amber';
  if (pod.phase === 'ContainerCreating' || pod.phase === 'Pending') return 'indigo';
  return 'teal';
}

function podLabel(pod: BrokerPod): string {
  if (pod.phase === 'Draining') return 'drain 503';
  if (pod.phase === 'Crashed') return 'SIGKILL';
  if (pod.phase === 'Partitioned') return 'split 503';
  if (pod.phase === 'ContainerCreating') return 'creating';
  return pod.ready ? '200 Ready' : '503 Wait';
}

export default function ClusterTopology({ snap, selectedPodId, onSelectPod }: Props) {
  const pods = snap.pods;
  const count = Math.max(1, pods.length);
  const spread = count <= 4 ? 156 : count === 5 ? 132 : 114;
  const startX = 380 - ((count - 1) * spread) / 2;
  const podRx = count <= 4 ? 46 : count === 5 ? 40 : 35;

  const svc = isoBox(380, 42, 82, 20, 22);
  const pgTone =
    snap.postgres.status === 'Online'
      ? 'indigo'
      : snap.postgres.status === 'Migrating'
        ? 'amber'
        : 'rose';
  const pgCyl = isoCylinderBody(380, 276, 98, 21, 40);

  const podPos = new Map<string, number>();
  pods.forEach((p, idx) => podPos.set(p.id, startX + idx * spread));

  return (
    <section className="ksim-panel">
      <div className="ksim-panel-head">
        <h2 className="ksim-panel-title">Live cluster topology</h2>
        <span className="ksim-panel-meta">
          Service/bunqueue endpoints: {snap.serviceEndpoints.length}/{snap.config.desiredReplicas} ·
          click a pod to inspect
        </span>
      </div>

      <div className="ksim-canvas-wrap">
        <svg
          className="k8s-iso-svg"
          viewBox="0 0 760 356"
          role="img"
          aria-label="Live Kubernetes cluster topology"
        >
          {/* Service/bunqueue prism */}
          <g strokeWidth="1.25">
            <polygon points={svc.top} className="iso-top-pink" />
            <polygon points={svc.left} className="iso-left-pink" />
            <polygon points={svc.right} className="iso-right-pink" />
            <text
              x="380"
              y="45"
              textAnchor="middle"
              fill="var(--bqd-ink)"
              fontSize="10.4"
              fontWeight="740"
            >
              Service/bunqueue
            </text>
            <text
              x="380"
              y="75"
              textAnchor="middle"
              fill="var(--bqd-muted)"
              fontSize="8.6"
              className="k8s-iso-mono"
            >
              TCP :6789 · HTTP :6790 · PDB min={snap.config.pdbMinAvailable}
            </text>
          </g>

          {/* Traffic paths: Service -> Pods and Pods <-> PostgreSQL */}
          {pods.map((pod, idx) => {
            const cx = startX + idx * spread;
            const isRouted = pod.ready && pod.phase === 'Running';
            const topPath = `M 380 84 C 380 108, ${cx} 102, ${cx} 138`;
            const botPath = `M ${cx} 214 C ${cx} 244, 380 236, 380 260`;
            const pgOnline = snap.postgres.status === 'Online';
            return (
              <g key={`edges-${pod.id}`}>
                {isRouted ? (
                  <>
                    <path d={topPath} className="iso-flow" stroke="var(--bqd-tone-pink)" />
                    <circle r="2.7" fill="var(--bqd-tone-pink)">
                      <animateMotion
                        dur={`${1.2 + (idx % 3) * 0.22}s`}
                        repeatCount="indefinite"
                        path={topPath}
                      />
                    </circle>
                  </>
                ) : (
                  <path
                    d={topPath}
                    fill="none"
                    stroke="var(--bqd-line-strong)"
                    strokeWidth="1.1"
                    strokeDasharray="3 5"
                    opacity="0.55"
                  />
                )}

                {pgOnline && (pod.phase === 'Running' || pod.phase === 'Draining') ? (
                  <>
                    <path d={botPath} className="iso-flow" stroke="var(--bqd-tone-indigo)" />
                    {pod.ownedLeases > 0 && (
                      <circle r="2.6" fill="var(--bqd-tone-emerald)">
                        <animateMotion dur="1.35s" repeatCount="indefinite" path={botPath} />
                      </circle>
                    )}
                  </>
                ) : (
                  <path
                    d={botPath}
                    fill="none"
                    stroke="var(--bqd-tone-rose)"
                    strokeWidth="1.2"
                    strokeDasharray="3 5"
                    opacity="0.65"
                  />
                )}
              </g>
            );
          })}

          {/* Active lease handoff arcs */}
          {snap.handoffs.slice(-4).map((arc) => {
            const x1 = podPos.get(arc.fromPodId);
            const x2 = podPos.get(arc.toPodId);
            if (x1 === undefined || x2 === undefined || x1 === x2) return null;
            const midX = (x1 + x2) / 2;
            const arcPath = `M ${x1} 152 Q ${midX} 106 ${x2} 152`;
            return (
              <g key={`handoff-${arc.id}`}>
                <path
                  d={arcPath}
                  className="iso-flow"
                  stroke="var(--bqd-tone-amber)"
                  strokeWidth="2"
                />
                <circle r="3.4" fill="var(--bqd-tone-amber)">
                  <animateMotion dur="0.9s" repeatCount="indefinite" path={arcPath} />
                </circle>
              </g>
            );
          })}

          {/* Broker pod isometric prisms */}
          {pods.map((pod, idx) => {
            const cx = startX + idx * spread;
            const tone = podTone(pod);
            const box = isoBox(cx, 158, podRx, 15, 24);
            const selected = pod.id === selectedPodId;
            return (
              <g
                key={pod.id}
                className="ksim-pod-node"
                role="button"
                tabIndex={0}
                aria-label={`${pod.id} on ${pod.nodeId}, ${pod.phase}, ready ${pod.readyCode}, ${pod.ownedLeases} active leases`}
                aria-pressed={selected}
                opacity={pod.phase === 'Crashed' ? 0.45 : 1}
                onClick={() => onSelectPod(pod.id)}
                onKeyDown={(e) => {
                  if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault();
                    onSelectPod(pod.id);
                  }
                }}
              >
                {selected && (
                  <ellipse
                    cx={cx}
                    cy={192}
                    rx={podRx + 8}
                    ry={14}
                    fill="none"
                    stroke="var(--bqd-tone-pink)"
                    strokeWidth="1.5"
                    strokeDasharray="4 3"
                  />
                )}
                <polygon points={box.top} className={`iso-top-${tone}`} strokeWidth="1.25" />
                <polygon points={box.left} className={`iso-left-${tone}`} strokeWidth="1.25" />
                <polygon points={box.right} className={`iso-right-${tone}`} strokeWidth="1.25" />
                <text
                  x={cx}
                  y="161"
                  textAnchor="middle"
                  fill="var(--bqd-ink)"
                  fontSize="9.2"
                  fontWeight="740"
                  className="k8s-iso-mono"
                >
                  {pod.id.replace('bunqueue-', 'bq-')}
                </text>
                <text
                  x={cx}
                  y="211"
                  textAnchor="middle"
                  fill={
                    tone === 'teal'
                      ? 'var(--bqd-tone-emerald)'
                      : tone === 'rose'
                        ? 'var(--bqd-tone-rose)'
                        : tone === 'amber'
                          ? 'var(--bqd-tone-amber)'
                          : 'var(--bqd-tone-indigo)'
                  }
                  fontSize="8.3"
                  fontWeight="700"
                  className="k8s-iso-mono"
                >
                  {podLabel(pod)}
                </text>
                <text
                  x={cx}
                  y="224"
                  textAnchor="middle"
                  fill="var(--bqd-muted)"
                  fontSize="8"
                  className="k8s-iso-mono"
                >
                  {pod.ownedLeases} leases · {pod.rssMiB}M · {pod.nodeId}
                </text>
              </g>
            );
          })}

          {/* PostgreSQL 19 cylinder */}
          <g strokeWidth="1.3">
            <path d={pgCyl} className={`iso-left-${pgTone}`} />
            <ellipse cx="380" cy="276" rx="98" ry="21" className={`iso-top-${pgTone}`} />
            <text
              x="380"
              y="279"
              textAnchor="middle"
              fill="var(--bqd-ink)"
              fontSize="10.8"
              fontWeight="750"
            >
              postgres-0 (PG {snap.postgres.version} · v{snap.postgres.schemaVersion})
            </text>
            <text
              x="380"
              y="346"
              textAnchor="middle"
              fill="var(--bqd-muted)"
              fontSize="8.8"
              className="k8s-iso-mono"
            >
              {snap.postgres.status === 'Online'
                ? `ONLINE · ${snap.postgres.activeConnections}/${snap.postgres.maxConnections} conns · ${snap.postgres.claimsPerSec} SKIP LOCKED/s · ${snap.postgres.notifyPerSec} NOTIFY/s`
                : snap.postgres.status === 'Migrating'
                  ? 'MIGRATING · pg_advisory_lock(bunqueue:schema) held during Recreate'
                  : 'RESTARTING · brokers polling connectionTimeout=5s for fast reconnect'}
            </text>
          </g>
        </svg>
      </div>
    </section>
  );
}
