import type { BrokerPod, ClusterMutableState, MutableLease, StepCallbacks } from './types';

export const LEASE_TTL_MS = 4500;
export const POOL_SIZE = 5;
const MAX_HISTORY = 48;

export function advanceClusterTick(s: ClusterMutableState, dtMs: number, cb: StepCallbacks): void {
  s.simTimeMs += dtMs;

  for (let i = 0; i < s.nodes.length; i++) {
    const n = s.nodes[i];
    if (n.status === 'NotReady' && n.recoverAtMs !== null && s.simTimeMs >= n.recoverAtMs) {
      s.nodes[i] = { ...n, status: 'Ready', recoverAtMs: null };
      cb.emit('kube', 'ok', `Node ${n.id} (${n.zone}) returned Ready`);
    }
  }

  if (s.pg.status !== 'Online' && s.pg.recoverAtMs !== null && s.simTimeMs >= s.pg.recoverAtMs) {
    const wasMig = s.pg.status === 'Migrating';
    s.pg = { ...s.pg, status: 'Online', advisoryLockHolder: null, recoverAtMs: null };
    s.pods = s.pods.map((p) =>
      p.phase === 'Running' ? { ...p, ready: true, readyCode: 200, poolConns: POOL_SIZE } : p
    );
    cb.reconcileReplicas();
    cb.recomputePgConns();
    cb.emit(
      'postgres',
      'ok',
      wasMig
        ? `Schema v${s.pg.schemaVersion} lock released · cluster ready`
        : `postgres-0 Online · connectionTimeout=5s recovered ${cb.readyPods().length}/${s.config.desiredReplicas} Ready`
    );
  }

  const kept: BrokerPod[] = [];
  for (const p of s.pods) {
    if (
      p.phase === 'ContainerCreating' &&
      p.phaseUntilMs !== null &&
      s.simTimeMs >= p.phaseUntilMs
    ) {
      const pgUp = s.pg.status === 'Online';
      kept.push({
        ...p,
        phase: 'Running',
        healthz: 200,
        ready: pgUp,
        readyCode: pgUp ? 200 : 503,
        rssMiB: 174 + (s.nextPodSeq % 8),
        cpuMillicores: 155,
        poolConns: pgUp ? POOL_SIZE : 0,
        activeClients: pgUp ? 6 : 0,
        phaseUntilMs: null,
      });
      cb.emit('endpoints', 'ok', `${p.id} passed /ready 200 OK → added to Service/bunqueue`);
    } else if (p.phase === 'Draining' && p.phaseUntilMs !== null && s.simTimeMs >= p.phaseUntilMs) {
      cb.emit('kube', 'info', `${p.id} drained cleanly in 3.4s (0 owned leases left)`);
    } else if (p.phase === 'Crashed' && p.phaseUntilMs !== null && s.simTimeMs >= p.phaseUntilMs) {
      cb.emit('kube', 'info', `Deployment replaced crashed ${p.id} with fresh container identity`);
    } else if (
      p.phase === 'Partitioned' &&
      p.phaseUntilMs !== null &&
      s.simTimeMs >= p.phaseUntilMs
    ) {
      const pgUp = s.pg.status === 'Online';
      kept.push({
        ...p,
        phase: 'Running',
        ready: pgUp,
        readyCode: pgUp ? 200 : 503,
        poolConns: pgUp ? POOL_SIZE : 0,
        phaseUntilMs: null,
      });
      cb.emit('broker', 'ok', `${p.id} network healed → rejoined PostgreSQL pool (/ready 200)`);
    } else {
      kept.push(p);
    }
  }
  s.pods = kept;
  cb.reconcileReplicas();

  const hasCreating = s.pods.some((p) => p.phase === 'ContainerCreating');
  const hasDraining = s.pods.some((p) => p.phase === 'Draining');
  if (s.pendingDrainPodId !== null && !hasCreating) {
    const oldId = s.pendingDrainPodId;
    s.pendingDrainPodId = null;
    cb.drainPod(oldId, false);
  } else if (
    s.rolloutQueue.length > 0 &&
    s.pendingDrainPodId === null &&
    !hasCreating &&
    !hasDraining
  ) {
    const nextId = s.rolloutQueue.shift();
    if (nextId) {
      s.pods.push(cb.createPod(cb.pickHealthyNode(), false));
      s.pendingDrainPodId = nextId;
    }
  }

  const readyPods = cb.readyPods();
  if (s.pg.status === 'Online' && readyPods.length > 0 && s.config.produceRate > 0) {
    s.produceCarry += (s.config.produceRate * dtMs) / 1000;
    const toPush = Math.floor(s.produceCarry);
    if (toPush > 0) {
      s.produceCarry -= toPush;
      for (let i = 0; i < toPush; i++) {
        s.waitingJobs.push({ id: s.nextJobId++, enqueuedAtMs: s.simTimeMs, attempts: 0 });
        s.enqueuedCount++;
      }
      s.notifyWindow += 1;
      s.pg = { ...s.pg, lastNotifyMs: s.simTimeMs };
    }
  }

  if (s.pg.status === 'Online' && readyPods.length > 0) {
    const active: MutableLease[] = [];
    for (const l of s.leases) {
      const owner = s.pods.find((p) => p.id === l.podId);
      const ownerHealthy = owner && owner.phase === 'Running' && owner.ready;
      if (!ownerHealthy && s.simTimeMs >= l.leaseUntilMs) {
        s.waitingJobs.unshift({ id: l.jobId, enqueuedAtMs: l.startedAtMs, attempts: l.generation });
        s.leaseHandoffs++;
        const sweeper = readyPods[s.leaseHandoffs % readyPods.length];
        s.handoffs.push({
          id: s.nextHandoffId++,
          fromPodId: l.podId,
          toPodId: sweeper.id,
          createdAtMs: s.simTimeMs,
        });
        cb.emit(
          'fencing',
          'warn',
          `RecoverySweeper on ${sweeper.id} reclaimed expired job #${l.jobId} (gen ${l.generation}→${l.generation + 1})`
        );
      } else {
        if (ownerHealthy && s.simTimeMs + 1500 >= l.leaseUntilMs) {
          l.leaseUntilMs = s.simTimeMs + LEASE_TTL_MS;
          l.renewals += 1;
        }
        active.push(l);
      }
    }
    s.leases = active;
  }

  const remainingStale: ClusterMutableState['staleCompletions'] = [];
  for (const sc of s.staleCompletions) {
    if (s.simTimeMs >= sc.fireAtMs && s.pg.status === 'Online') {
      s.fencedAcks++;
      cb.emit(
        'fencing',
        'ok',
        `FENCED stale ACK from ${sc.podId} for job #${sc.jobId} (stale gen=${sc.generation} rejected · 0 dupes)`
      );
    } else {
      remainingStale.push(sc);
    }
  }
  s.staleCompletions = remainingStale;

  if (s.pg.status === 'Online') {
    const stillRunning: MutableLease[] = [];
    for (const l of s.leases) {
      const owner = s.pods.find((p) => p.id === l.podId);
      if (
        owner &&
        (owner.phase === 'Running' || owner.phase === 'Draining') &&
        s.simTimeMs >= l.finishAtMs
      ) {
        const failed = Math.random() * 100 < s.config.failRatePct;
        if (failed && l.generation < 3) {
          s.waitingJobs.push({ id: l.jobId, enqueuedAtMs: s.simTimeMs, attempts: l.generation });
        } else if (failed) {
          s.dlqCount++;
        } else {
          s.completedCount++;
          s.completedWindow++;
        }
      } else {
        stillRunning.push(l);
      }
    }
    s.leases = stillRunning;
  }

  const effectiveSlots = s.config.autoScaleWorkers
    ? Math.min(96, Math.max(16, Math.ceil(s.waitingJobs.length / 4) + 16))
    : s.config.workerSlots;
  if (s.pg.status === 'Online' && readyPods.length > 0 && s.waitingJobs.length > 0) {
    const freeSlots = Math.max(0, effectiveSlots - s.leases.length);
    const claimCap = Math.min(freeSlots, readyPods.length * 8, s.waitingJobs.length);
    for (let i = 0; i < claimCap; i++) {
      const job = s.waitingJobs.shift()!;
      const pod = readyPods[(s.claimsWindow + i) % readyPods.length];
      const duration = 220 + ((job.id * 53) % 240);
      s.leases.push({
        jobId: job.id,
        brokerId: pod.brokerId,
        podId: pod.id,
        generation: job.attempts + 1,
        startedAtMs: s.simTimeMs,
        finishAtMs: s.simTimeMs + duration,
        leaseUntilMs: s.simTimeMs + LEASE_TTL_MS,
        renewals: 0,
        stale: false,
      });
      s.pickupLatencies.push(Math.max(1, Math.round(s.simTimeMs - job.enqueuedAtMs)));
      if (s.pickupLatencies.length > 120) s.pickupLatencies.shift();
      s.claimsWindow++;
    }
  }

  const leaseByPod = new Map<string, number>();
  for (const l of s.leases) leaseByPod.set(l.podId, (leaseByPod.get(l.podId) ?? 0) + 1);
  s.pods = s.pods.map((p) => {
    const owned = leaseByPod.get(p.id) ?? 0;
    if (p.phase !== 'Running' && p.phase !== 'Draining') return { ...p, ownedLeases: owned };
    const targetRss =
      171 + Math.min(12, Math.round(owned * 0.6) + (s.waitingJobs.length > 200 ? 4 : 0));
    const cpu = Math.min(920, 95 + owned * 28 + (s.pg.status === 'Online' ? 25 : 5));
    return {
      ...p,
      ownedLeases: owned,
      rssMiB: targetRss,
      cpuMillicores: cpu,
      lastPulseMs: owned > 0 ? s.simTimeMs : p.lastPulseMs,
    };
  });

  s.handoffs = s.handoffs.filter((a) => s.simTimeMs - a.createdAtMs < 1800);

  if (s.simTimeMs - s.lastSampleAtMs >= 1000) {
    s.pg = { ...s.pg, notifyPerSec: s.notifyWindow, claimsPerSec: s.claimsWindow };
    s.history.push({
      completedPerSec: s.completedWindow,
      waiting: s.waitingJobs.length,
      readyPods: readyPods.length,
    });
    if (s.history.length > MAX_HISTORY) s.history.shift();
    s.completedWindow = 0;
    s.claimsWindow = 0;
    s.notifyWindow = 0;
    s.lastSampleAtMs = s.simTimeMs;
  }

  if (s.config.chaosMode && s.simTimeMs - s.lastChaosAtMs >= 4800) {
    s.lastChaosAtMs = s.simTimeMs;
    cb.injectRandomChaos();
  }

  cb.recomputePgConns();
}
