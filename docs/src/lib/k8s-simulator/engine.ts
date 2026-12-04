import {
  drainBrokerPod,
  killBrokerPod,
  partitionBrokerPod,
  powerOffClusterNode,
  reconcileClusterReplicas,
  restartPgPrimary,
  startRecreateUpgrade,
  startRollingUpdate,
  type FaultHelpers,
} from './engineFaults';
import { buildClusterSnapshot, createBrokerPod, createInitialClusterState } from './engineState';
import { advanceClusterTick } from './engineStep';
import type {
  BrokerPod,
  ClusterConfig,
  ClusterEvent,
  ClusterMutableState,
  ClusterSnapshot,
  EventSeverity,
  EventSource,
} from './types';

const TICK_MS = 100;
const MAX_EVENTS = 90;

export class K8sClusterEngine {
  private s: ClusterMutableState = createInitialClusterState();
  private timer: ReturnType<typeof setInterval> | null = null;
  private nextEventId = 1;
  private revision = 1;
  private activeScenario: string | null = 'steady';
  private events: ClusterEvent[] = [];

  constructor() {
    this.bootstrapCluster();
  }

  private faultHelpers(): FaultHelpers {
    return {
      emit: (src, sev, txt) => this.emit(src, sev, txt),
      readyPods: () => this.readyPods(),
      pickHealthyNode: () => this.pickHealthyNode(),
      recomputePgConns: () => this.recomputePgConns(),
      getRevision: () => this.revision,
      bumpRevision: () => ++this.revision,
    };
  }

  private bootstrapCluster(): void {
    this.s.pods = [];
    for (let i = 0; i < this.s.config.desiredReplicas; i++) {
      const nodeId = this.s.nodes[i % this.s.nodes.length].id;
      this.s.pods.push(createBrokerPod(this.s, this.revision, nodeId, true));
    }
    this.recomputePgConns();
    this.emit(
      'kube',
      'ok',
      `Deployment/bunqueue Ready (${this.s.pods.length}/${this.s.config.desiredReplicas}) · PostgreSQL 19.0 Schema v22`
    );
    this.emit(
      'endpoints',
      'info',
      `Service/bunqueue :6789 routing across ${this.s.pods.length} Ready endpoints`
    );
  }

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (this.s.config.paused) return;
      const steps = Math.max(1, Math.round(this.s.config.speed * 2));
      const dt = (TICK_MS * this.s.config.speed) / steps;
      for (let i = 0; i < steps; i++) this.tick(dt);
    }, TICK_MS);
  }

  destroy(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  reset(): void {
    this.s = createInitialClusterState();
    this.revision = 1;
    this.activeScenario = 'steady';
    this.events = [];
    this.bootstrapCluster();
  }

  advanceSteps(count: number, dtMs = 50): void {
    for (let i = 0; i < count; i++) this.tick(dtMs);
  }

  setConfig(patch: Partial<ClusterConfig>): void {
    const c = this.s.config;
    this.s.config = {
      ...c,
      ...patch,
      desiredReplicas: Math.max(1, Math.min(6, patch.desiredReplicas ?? c.desiredReplicas)),
      produceRate: Math.max(0, Math.min(400, patch.produceRate ?? c.produceRate)),
      workerSlots: Math.max(4, Math.min(96, patch.workerSlots ?? c.workerSlots)),
      failRatePct: Math.max(0, Math.min(35, patch.failRatePct ?? c.failRatePct)),
    };
    reconcileClusterReplicas(this.s, this.faultHelpers());
  }

  setScenario(name: string | null): void {
    this.activeScenario = name;
  }

  enqueueBurst(count: number): void {
    if (this.s.pg.status !== 'Online') {
      this.emit(
        'broker',
        'warn',
        `Burst rejected (${count} jobs): PostgreSQL ${this.s.pg.status} (/ready 503)`
      );
      return;
    }
    const readyPods = this.readyPods();
    if (!readyPods.length) {
      this.emit('endpoints', 'err', 'Burst failed: 0 Ready endpoints in Service/bunqueue');
      return;
    }
    for (let i = 0; i < count; i++) {
      this.s.waitingJobs.push({
        id: this.s.nextJobId++,
        enqueuedAtMs: this.s.simTimeMs,
        attempts: 0,
      });
      this.s.enqueuedCount++;
    }
    this.s.notifyWindow += Math.ceil(count / 10);
    this.s.pg = { ...this.s.pg, lastNotifyMs: this.s.simTimeMs };
    this.emit(
      'broker',
      'info',
      `PUSHB +${count} jobs committed to PG · LISTEN/NOTIFY woke ${readyPods.length} brokers`
    );
  }

  drainPod(podId: string, voluntary = true): void {
    drainBrokerPod(this.s, podId, voluntary, this.faultHelpers());
  }

  killPod(podId: string): void {
    killBrokerPod(this.s, podId, this.faultHelpers());
  }

  partitionPod(podId: string): void {
    partitionBrokerPod(this.s, podId, this.faultHelpers());
  }

  restartPostgres(): void {
    restartPgPrimary(this.s, this.faultHelpers());
  }

  powerOffNode(nodeId: string): void {
    powerOffClusterNode(this.s, nodeId, this.faultHelpers());
  }

  triggerRollingUpdate(): void {
    startRollingUpdate(this.s, this.faultHelpers());
  }

  triggerRecreateUpgrade(): void {
    startRecreateUpgrade(this.s, this.faultHelpers());
  }

  private readyPods(): BrokerPod[] {
    return this.s.pods.filter((p) => p.ready && p.phase === 'Running');
  }

  private pickHealthyNode(): string {
    const healthy = this.s.nodes.filter((n) => n.status === 'Ready');
    const pool = healthy.length ? healthy : this.s.nodes;
    const counts = new Map<string, number>(pool.map((n) => [n.id, 0]));
    for (const p of this.s.pods) {
      if (p.phase !== 'Crashed' && counts.has(p.nodeId)) {
        counts.set(p.nodeId, (counts.get(p.nodeId) ?? 0) + 1);
      }
    }
    return [...counts.entries()].sort((a, b) => a[1] - b[1])[0][0];
  }

  private recomputePgConns(): void {
    const activeConns =
      this.s.pg.status === 'Online'
        ? this.s.pods.reduce(
            (sum, p) => sum + (p.ready || p.phase === 'Draining' ? p.poolConns : 0),
            4
          )
        : 0;
    this.s.pg = {
      ...this.s.pg,
      activeConnections: Math.min(this.s.pg.maxConnections, activeConns),
    };
  }

  private injectRandomChaos(): void {
    const running = this.readyPods();
    const roll = Math.random();
    if (roll < 0.32 && running.length >= 2)
      this.killPod(running[Math.floor(Math.random() * running.length)].id);
    else if (roll < 0.6 && running.length > this.s.config.pdbMinAvailable)
      this.drainPod(running[Math.floor(Math.random() * running.length)].id, true);
    else if (roll < 0.8 && running.length >= 2)
      this.partitionPod(running[Math.floor(Math.random() * running.length)].id);
    else if (roll < 0.92 && this.s.pg.status === 'Online') this.restartPostgres();
    else this.enqueueBurst(250);
  }

  private tick(dtMs: number): void {
    advanceClusterTick(this.s, dtMs, {
      emit: (src, sev, txt) => this.emit(src, sev, txt),
      readyPods: () => this.readyPods(),
      createPod: (n, r) => createBrokerPod(this.s, this.revision, n, r),
      pickHealthyNode: () => this.pickHealthyNode(),
      reconcileReplicas: () => reconcileClusterReplicas(this.s, this.faultHelpers()),
      recomputePgConns: () => this.recomputePgConns(),
      drainPod: (id, v) => this.drainPod(id, v),
      injectRandomChaos: () => this.injectRandomChaos(),
    });
  }

  private emit(source: EventSource, severity: EventSeverity, text: string): void {
    this.events.unshift({
      id: this.nextEventId++,
      simTimeMs: this.s.simTimeMs,
      source,
      severity,
      text,
    });
    if (this.events.length > MAX_EVENTS) this.events.pop();
  }

  snapshot(): ClusterSnapshot {
    return buildClusterSnapshot(
      this.s,
      this.revision,
      this.activeScenario,
      this.events,
      this.readyPods()
    );
  }
}
