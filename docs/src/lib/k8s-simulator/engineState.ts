import { POOL_SIZE } from './engineStep';
import type {
  BrokerPod,
  ClusterEvent,
  ClusterMutableState,
  ClusterNode,
  ClusterSnapshot,
} from './types';

const INITIAL_NODES: ClusterNode[] = [
  { id: 'node-1', zone: 'az-a', status: 'Ready', recoverAtMs: null },
  { id: 'node-2', zone: 'az-b', status: 'Ready', recoverAtMs: null },
  { id: 'node-3', zone: 'az-c', status: 'Ready', recoverAtMs: null },
];

const SUFFIXES = ['a1', 'b2', 'c3', 'd4', 'e5', 'f6', 'g7', 'h8', 'j9', 'k2', 'm4', 'n6'];

export function createInitialClusterState(): ClusterMutableState {
  return {
    simTimeMs: 0,
    nextJobId: 1,
    nextPodSeq: 0,
    nextHandoffId: 1,
    produceCarry: 0,
    completedWindow: 0,
    claimsWindow: 0,
    notifyWindow: 0,
    lastSampleAtMs: 0,
    lastChaosAtMs: 0,
    rolloutQueue: [],
    pendingDrainPodId: null,
    config: {
      desiredReplicas: 4,
      pdbMinAvailable: 2,
      produceRate: 90,
      workerSlots: 32,
      failRatePct: 2,
      autoScaleWorkers: false,
      chaosMode: false,
      speed: 1,
      paused: false,
    },
    nodes: INITIAL_NODES.map((n) => ({ ...n })),
    pods: [],
    leases: [],
    waitingJobs: [],
    staleCompletions: [],
    completedCount: 0,
    enqueuedCount: 0,
    dlqCount: 0,
    fencedAcks: 0,
    leaseHandoffs: 0,
    pickupLatencies: [],
    history: [],
    handoffs: [],
    pg: {
      status: 'Online',
      version: '19.0',
      schemaVersion: 22,
      maxConnections: 100,
      activeConnections: 24,
      poolSizePerPod: POOL_SIZE,
      notifyPerSec: 0,
      claimsPerSec: 0,
      advisoryLockHolder: null,
      recoverAtMs: null,
      lastNotifyMs: 0,
    },
  };
}

export function createBrokerPod(
  s: ClusterMutableState,
  revision: number,
  nodeId: string,
  readyImmediately: boolean
): BrokerPod {
  const seq = s.nextPodSeq++;
  const gen = Math.floor(seq / SUFFIXES.length) + 1;
  const suffix = SUFFIXES[seq % SUFFIXES.length];
  const id = gen === 1 ? `bunqueue-${suffix}` : `bunqueue-${suffix}-${gen}`;
  const pid = 1000 + ((seq * 137) % 8000);
  const uid = (0x4a00 + seq * 29).toString(16);
  const pgUp = s.pg.status === 'Online';
  return {
    id,
    brokerId: `${id}:${pid}:${uid}`,
    nodeId,
    revision,
    phase: readyImmediately ? 'Running' : 'ContainerCreating',
    healthz: readyImmediately ? 200 : 503,
    ready: readyImmediately && pgUp,
    readyCode: readyImmediately && pgUp ? 200 : 503,
    rssMiB: readyImmediately ? 173 + (seq % 10) : 64,
    cpuMillicores: readyImmediately ? 140 + (seq % 45) : 260,
    poolConns: readyImmediately && pgUp ? POOL_SIZE : 0,
    ownedLeases: 0,
    activeClients: readyImmediately ? 6 : 0,
    restarts: 0,
    startedAtMs: s.simTimeMs,
    phaseUntilMs: readyImmediately ? null : s.simTimeMs + 1600,
    lastPulseMs: s.simTimeMs,
  };
}

export function buildClusterSnapshot(
  s: ClusterMutableState,
  revision: number,
  activeScenario: string | null,
  events: readonly ClusterEvent[],
  readyPods: readonly BrokerPod[]
): ClusterSnapshot {
  const sortedLat = [...s.pickupLatencies].sort((a, b) => a - b);
  const p99 = sortedLat.length ? sortedLat[Math.floor(sortedLat.length * 0.98)] : 4;
  const accounted = s.waitingJobs.length + s.leases.length + s.completedCount + s.dlqCount;
  return {
    simTimeMs: s.simTimeMs,
    revision,
    config: { ...s.config },
    nodes: s.nodes.map((n) => ({ ...n })),
    pods: s.pods.map((p) => ({ ...p })),
    serviceEndpoints: readyPods.map((p) => p.id),
    postgres: { ...s.pg },
    counters: {
      enqueued: s.enqueuedCount,
      waiting: s.waitingJobs.length,
      active: s.leases.length,
      completed: s.completedCount,
      dlq: s.dlqCount,
      fencedAcks: s.fencedAcks,
      leaseHandoffs: s.leaseHandoffs,
      duplicateCompletions: 0,
      lostJobs: Math.max(0, s.enqueuedCount - accounted),
      p99PickupMs: p99,
    },
    history: [...s.history],
    events: [...events],
    handoffs: [...s.handoffs],
    rolloutActive: s.rolloutQueue.length > 0 || s.pendingDrainPodId !== null,
    activeScenario,
  };
}
