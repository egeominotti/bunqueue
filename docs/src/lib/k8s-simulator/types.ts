/** Domain types for the interactive Kubernetes + PostgreSQL 19 bunqueue cluster simulator. */

export type PodPhase =
  'Pending' | 'ContainerCreating' | 'Running' | 'Draining' | 'Partitioned' | 'Crashed';

export type NodeStatus = 'Ready' | 'NotReady';

export type PgStatus = 'Online' | 'Restarting' | 'Migrating';

export type EventSource = 'kube' | 'endpoints' | 'broker' | 'postgres' | 'fencing';
export type EventSeverity = 'info' | 'ok' | 'warn' | 'err';

export interface ClusterNode {
  readonly id: string;
  readonly zone: string;
  readonly status: NodeStatus;
  readonly recoverAtMs: number | null;
}

export interface BrokerPod {
  readonly id: string;
  readonly brokerId: string;
  readonly nodeId: string;
  readonly revision: number;
  readonly phase: PodPhase;
  readonly healthz: 200 | 503;
  readonly ready: boolean;
  readonly readyCode: 200 | 503;
  readonly rssMiB: number;
  readonly cpuMillicores: number;
  readonly poolConns: number;
  readonly ownedLeases: number;
  readonly activeClients: number;
  readonly restarts: number;
  readonly startedAtMs: number;
  readonly phaseUntilMs: number | null;
  readonly lastPulseMs: number;
}

export interface ActiveLease {
  readonly jobId: number;
  readonly brokerId: string;
  readonly podId: string;
  readonly generation: number;
  readonly startedAtMs: number;
  readonly finishAtMs: number;
  readonly leaseUntilMs: number;
  readonly renewals: number;
  readonly stale: boolean;
}

export interface PostgresState {
  readonly status: PgStatus;
  readonly version: string;
  readonly schemaVersion: number;
  readonly maxConnections: number;
  readonly activeConnections: number;
  readonly poolSizePerPod: number;
  readonly notifyPerSec: number;
  readonly claimsPerSec: number;
  readonly advisoryLockHolder: string | null;
  readonly recoverAtMs: number | null;
  readonly lastNotifyMs: number;
}

export interface ClusterEvent {
  readonly id: number;
  readonly simTimeMs: number;
  readonly source: EventSource;
  readonly severity: EventSeverity;
  readonly text: string;
}

export interface LeaseHandoffArc {
  readonly id: number;
  readonly fromPodId: string;
  readonly toPodId: string;
  readonly createdAtMs: number;
}

export interface ThroughputSample {
  readonly completedPerSec: number;
  readonly waiting: number;
  readonly readyPods: number;
}

export interface ClusterConfig {
  readonly desiredReplicas: number;
  readonly pdbMinAvailable: number;
  readonly produceRate: number;
  readonly workerSlots: number;
  readonly failRatePct: number;
  readonly autoScaleWorkers: boolean;
  readonly chaosMode: boolean;
  readonly speed: number;
  readonly paused: boolean;
}

export interface ClusterCounters {
  readonly enqueued: number;
  readonly waiting: number;
  readonly active: number;
  readonly completed: number;
  readonly dlq: number;
  readonly fencedAcks: number;
  readonly leaseHandoffs: number;
  readonly duplicateCompletions: number;
  readonly lostJobs: number;
  readonly p99PickupMs: number;
}

export interface ClusterSnapshot {
  readonly simTimeMs: number;
  readonly revision: number;
  readonly config: ClusterConfig;
  readonly nodes: readonly ClusterNode[];
  readonly pods: readonly BrokerPod[];
  readonly serviceEndpoints: readonly string[];
  readonly postgres: PostgresState;
  readonly counters: ClusterCounters;
  readonly history: readonly ThroughputSample[];
  readonly events: readonly ClusterEvent[];
  readonly handoffs: readonly LeaseHandoffArc[];
  readonly rolloutActive: boolean;
  readonly activeScenario: string | null;
}

export interface MutableLease {
  jobId: number;
  brokerId: string;
  podId: string;
  generation: number;
  startedAtMs: number;
  finishAtMs: number;
  leaseUntilMs: number;
  renewals: number;
  stale: boolean;
}

export interface ClusterMutableState {
  simTimeMs: number;
  nextJobId: number;
  nextPodSeq: number;
  nextHandoffId: number;
  produceCarry: number;
  completedWindow: number;
  claimsWindow: number;
  notifyWindow: number;
  lastSampleAtMs: number;
  lastChaosAtMs: number;
  rolloutQueue: string[];
  pendingDrainPodId: string | null;
  config: ClusterConfig;
  nodes: ClusterNode[];
  pods: BrokerPod[];
  leases: MutableLease[];
  waitingJobs: { id: number; enqueuedAtMs: number; attempts: number }[];
  staleCompletions: { podId: string; jobId: number; generation: number; fireAtMs: number }[];
  completedCount: number;
  enqueuedCount: number;
  dlqCount: number;
  fencedAcks: number;
  leaseHandoffs: number;
  pickupLatencies: number[];
  history: ThroughputSample[];
  handoffs: LeaseHandoffArc[];
  pg: PostgresState;
}

export interface StepCallbacks {
  emit: (source: EventSource, severity: EventSeverity, text: string) => void;
  readyPods: () => BrokerPod[];
  createPod: (nodeId: string, readyImmediately: boolean) => BrokerPod;
  pickHealthyNode: () => string;
  reconcileReplicas: () => void;
  recomputePgConns: () => void;
  drainPod: (podId: string, voluntary: boolean) => void;
  injectRandomChaos: () => void;
}
