import { createBrokerPod } from './engineState';
import type { BrokerPod, ClusterMutableState, EventSeverity, EventSource } from './types';

export interface FaultHelpers {
  emit: (source: EventSource, severity: EventSeverity, text: string) => void;
  readyPods: () => BrokerPod[];
  pickHealthyNode: () => string;
  recomputePgConns: () => void;
  getRevision: () => number;
  bumpRevision: () => number;
}

export function handoffPodLeases(s: ClusterMutableState, fromPodId: string, h: FaultHelpers): void {
  const siblings = h.readyPods().filter((p) => p.id !== fromPodId);
  if (!siblings.length) return;
  let moved = 0;
  for (const l of s.leases) {
    if (l.podId === fromPodId && !l.stale) {
      const target = siblings[moved % siblings.length];
      l.podId = target.id;
      l.brokerId = target.brokerId;
      moved++;
      s.leaseHandoffs++;
      s.handoffs.push({
        id: s.nextHandoffId++,
        fromPodId,
        toPodId: target.id,
        createdAtMs: s.simTimeMs,
      });
    }
  }
  if (moved > 0) {
    h.emit(
      'broker',
      'ok',
      `${fromPodId} handed ${moved} active lease(s) to surviving brokers (0 ACKs dropped)`
    );
  }
}

export function drainBrokerPod(
  s: ClusterMutableState,
  podId: string,
  voluntary: boolean,
  h: FaultHelpers
): void {
  const idx = s.pods.findIndex((p) => p.id === podId);
  if (idx < 0 || s.pods[idx].phase !== 'Running') return;
  const pod = s.pods[idx];
  const readyCount = h.readyPods().length;
  if (
    voluntary &&
    readyCount <= s.config.pdbMinAvailable &&
    s.config.desiredReplicas > s.config.pdbMinAvailable
  ) {
    h.emit(
      'kube',
      'warn',
      `PDB/bunqueue blocked voluntary drain of ${pod.id} (minAvailable=${s.config.pdbMinAvailable}, ready=${readyCount})`
    );
    return;
  }
  s.pods[idx] = {
    ...pod,
    phase: 'Draining',
    ready: false,
    readyCode: 503,
    phaseUntilMs: s.simTimeMs + 3400,
  };
  h.emit(
    'broker',
    'warn',
    `SIGTERM → ${pod.id}: beginDrain(), /ready 503, Service dropped endpoint`
  );
  handoffPodLeases(s, pod.id, h);
}

export function killBrokerPod(s: ClusterMutableState, podId: string, h: FaultHelpers): void {
  const idx = s.pods.findIndex((p) => p.id === podId);
  if (idx < 0 || s.pods[idx].phase === 'Crashed') return;
  const pod = s.pods[idx];
  const owned = s.leases.filter((l) => l.podId === pod.id).length;
  s.pods[idx] = {
    ...pod,
    phase: 'Crashed',
    healthz: 503,
    ready: false,
    readyCode: 503,
    rssMiB: 0,
    cpuMillicores: 0,
    poolConns: 0,
    activeClients: 0,
    restarts: pod.restarts + 1,
    phaseUntilMs: s.simTimeMs + 2200,
  };
  for (const l of s.leases) {
    if (l.podId === pod.id) l.leaseUntilMs = Math.min(l.leaseUntilMs, s.simTimeMs + 1400);
  }
  h.recomputePgConns();
  h.emit(
    'kube',
    'err',
    `SIGKILL → ${pod.id} killed instantly (${owned} active leases awaiting DB-clock recovery)`
  );
}

export function partitionBrokerPod(s: ClusterMutableState, podId: string, h: FaultHelpers): void {
  const idx = s.pods.findIndex((p) => p.id === podId);
  if (idx < 0 || s.pods[idx].phase !== 'Running') return;
  const pod = s.pods[idx];
  s.pods[idx] = {
    ...pod,
    phase: 'Partitioned',
    ready: false,
    readyCode: 503,
    poolConns: 0,
    phaseUntilMs: s.simTimeMs + 4200,
  };
  const owned = s.leases.filter((x) => x.podId === pod.id);
  for (const l of owned) {
    l.leaseUntilMs = Math.min(l.leaseUntilMs, s.simTimeMs + 1100);
    s.staleCompletions.push({
      podId: pod.id,
      jobId: l.jobId,
      generation: l.generation,
      fireAtMs: s.simTimeMs + 2300,
    });
  }
  h.recomputePgConns();
  h.emit(
    'broker',
    'warn',
    `Net partition on ${pod.id}: /ready 503 · ${owned.length} in-flight lease(s) will expire and be fenced`
  );
}

export function restartPgPrimary(s: ClusterMutableState, h: FaultHelpers): void {
  if (s.pg.status !== 'Online') return;
  s.pg = {
    ...s.pg,
    status: 'Restarting',
    activeConnections: 0,
    notifyPerSec: 0,
    claimsPerSec: 0,
    recoverAtMs: s.simTimeMs + 3200,
  };
  s.pods = s.pods.map((p) =>
    p.phase === 'Running' ? { ...p, ready: false, readyCode: 503, poolConns: 0 } : p
  );
  h.emit(
    'postgres',
    'err',
    'postgres-0 restarting: all broker pools disconnected → 0/N Ready (/ready 503)'
  );
}

export function powerOffClusterNode(s: ClusterMutableState, nodeId: string, h: FaultHelpers): void {
  const idx = s.nodes.findIndex((n) => n.id === nodeId);
  if (idx < 0 || s.nodes[idx].status === 'NotReady') return;
  s.nodes[idx] = { ...s.nodes[idx], status: 'NotReady', recoverAtMs: s.simTimeMs + 9500 };
  const victims = s.pods.filter((p) => p.nodeId === nodeId && p.phase !== 'Crashed');
  h.emit(
    'kube',
    'err',
    `Node ${nodeId} power-off: ${victims.length} pod(s) lost, rescheduling on healthy AZs`
  );
  for (const v of victims) killBrokerPod(s, v.id, h);
}

export function startRollingUpdate(s: ClusterMutableState, h: FaultHelpers): void {
  if (s.rolloutQueue.length > 0 || s.pendingDrainPodId !== null || s.pg.status !== 'Online') return;
  const rev = h.bumpRevision();
  s.rolloutQueue = s.pods.filter((p) => p.phase === 'Running').map((p) => p.id);
  h.emit(
    'kube',
    'info',
    `RollingUpdate rev=${rev} started (maxUnavailable=0, surge +1 then drain, PDB minAvailable=${s.config.pdbMinAvailable})`
  );
}

export function startRecreateUpgrade(s: ClusterMutableState, h: FaultHelpers): void {
  if (s.pg.status !== 'Online') return;
  const rev = h.bumpRevision();
  s.rolloutQueue = [];
  s.pendingDrainPodId = null;
  s.pg = {
    ...s.pg,
    status: 'Migrating',
    advisoryLockHolder: 'schema-init',
    recoverAtMs: s.simTimeMs + 2800,
  };
  for (const p of s.pods) if (p.phase === 'Running') drainBrokerPod(s, p.id, false, h);
  h.emit(
    'postgres',
    'warn',
    `Recreate upgrade rev=${rev}: acquiring pg_advisory_lock(bunqueue:schema)`
  );
}

export function reconcileClusterReplicas(s: ClusterMutableState, h: FaultHelpers): void {
  const active = s.pods.filter((p) => p.phase !== 'Draining' && p.phase !== 'Crashed');
  if (active.length < s.config.desiredReplicas && s.pg.status !== 'Migrating') {
    for (let i = active.length; i < s.config.desiredReplicas; i++) {
      const pod = createBrokerPod(s, h.getRevision(), h.pickHealthyNode(), false);
      s.pods.push(pod);
      h.emit('kube', 'info', `Scheduled ${pod.id} on ${pod.nodeId} (brokerId=${pod.brokerId})`);
    }
  } else if (active.length > s.config.desiredReplicas && s.pendingDrainPodId === null) {
    for (const p of active.slice(s.config.desiredReplicas)) drainBrokerPod(s, p.id, false, h);
  }
  h.recomputePgConns();
}
