/**
 * Deterministic Simulation Testing (DST) engine for bunqueue Active-Active HA & Failover.
 * Virtualizes DB clock, skewed broker clocks, unreliable network (partitions, packet delay/
 * reorder/duplication, crash-after-commit), PostgreSQL MVCC row locks (FOR KEY SHARE /
 * FOR NO KEY UPDATE / FOR UPDATE), graceful drain, SIGKILL, PG restarts, FIFO groups & dedup.
 */

export type DstJobState = 'waiting' | 'active' | 'completed' | 'failed';

export interface DstBroker {
  readonly id: string;
  alive: boolean;
  session: number;
  heartbeatAtMs: number;
  draining: boolean;
  partitioned: boolean;
  keyShareHolders: number;
  clockSkewMs: number;
}

export interface DstJob {
  readonly id: string;
  readonly groupId: string | null;
  readonly groupSeq: number;
  readonly dedupKey: string | null;
  state: DstJobState;
  attempts: number;
  readonly maxAttempts: number;
  leaseToken: number | null;
  leaseBroker: string | null;
  leaseSession: number | null;
  leaseUntilMs: number | null;
  leaseRenewals: number;
  completedCommits: number;
}

export interface DelayedWireOp {
  readonly kind: 'complete' | 'renew';
  readonly deliverAtMs: number;
  readonly brokerId: string;
  readonly jobId: string;
  readonly token: number;
}

export interface DstStats {
  enqueuedUnique: number;
  dedupRejected: number;
  claims: number;
  renewals: number;
  handoffs: number;
  completed: number;
  failedDlq: number;
  fencedAcks: number;
  reclaimedLeases: number;
  heartbeatsUnderKeyShare: number;
  crashAfterCommitEvents: number;
  pgRestarts: number;
  partitions: number;
  sigkills: number;
}

export const DST_LEASE_TTL_MS = 3000;
export const DST_STALE_BROKER_MS = 9000;

export class DeterministicHaCluster {
  dbTimeMs = 10_000;
  pgOnline = true;
  nextSession = 1;
  nextToken = 1;
  nextJobSeq = 1;
  readonly brokers = new Map<string, DstBroker>();
  readonly jobs = new Map<string, DstJob>();
  readonly groupNextSeq = new Map<string, number>();
  readonly wireQueue: DelayedWireOp[] = [];
  readonly stats: DstStats = {
    enqueuedUnique: 0,
    dedupRejected: 0,
    claims: 0,
    renewals: 0,
    handoffs: 0,
    completed: 0,
    failedDlq: 0,
    fencedAcks: 0,
    reclaimedLeases: 0,
    heartbeatsUnderKeyShare: 0,
    crashAfterCommitEvents: 0,
    pgRestarts: 0,
    partitions: 0,
    sigkills: 0,
  };

  constructor(brokerCount = 4) {
    for (let i = 1; i <= brokerCount; i++) {
      const id = `b${i}`;
      this.brokers.set(id, {
        id,
        alive: true,
        session: this.nextSession++,
        heartbeatAtMs: this.dbTimeMs,
        draining: false,
        partitioned: false,
        keyShareHolders: 0,
        clockSkewMs: 0,
      });
    }
  }

  private canTalkToDb(b: DstBroker): boolean {
    return this.pgOnline && b.alive && !b.partitioned;
  }

  advanceClock(deltaMs: number): void {
    this.dbTimeMs += Math.max(1, deltaMs);
  }

  injectClockSkew(brokerId: string, skewMs: number): void {
    const b = this.brokers.get(brokerId);
    if (b) b.clockSkewMs = skewMs;
  }

  pushJob(
    brokerId: string,
    groupId: string | null,
    dedupKey: string | null,
    maxAttempts = 3
  ): boolean {
    const b = this.brokers.get(brokerId);
    if (!b || !this.canTalkToDb(b)) return false;
    if (dedupKey !== null) {
      for (const j of this.jobs.values()) {
        if (j.dedupKey === dedupKey && (j.state === 'waiting' || j.state === 'active')) {
          this.stats.dedupRejected++;
          return false;
        }
      }
    }
    const id = `j${this.nextJobSeq++}`;
    let groupSeq = 0;
    if (groupId !== null) {
      groupSeq = this.groupNextSeq.get(groupId) ?? 0;
      this.groupNextSeq.set(groupId, groupSeq + 1);
    }
    this.jobs.set(id, {
      id,
      groupId,
      groupSeq,
      dedupKey,
      state: 'waiting',
      attempts: 0,
      maxAttempts,
      leaseToken: null,
      leaseBroker: null,
      leaseSession: null,
      leaseUntilMs: null,
      leaseRenewals: 0,
      completedCommits: 0,
    });
    this.stats.enqueuedUnique++;
    return true;
  }

  acquireKeyShare(brokerId: string): boolean {
    const b = this.brokers.get(brokerId);
    if (!b || !this.canTalkToDb(b)) return false;
    b.keyShareHolders++;
    return true;
  }

  releaseKeyShare(brokerId: string): void {
    const b = this.brokers.get(brokerId);
    if (b && b.keyShareHolders > 0) b.keyShareHolders--;
  }

  /** Models Fix #1: FOR NO KEY UPDATE heartbeat succeeds even while FOR KEY SHARE is held! */
  heartbeat(brokerId: string): boolean {
    const b = this.brokers.get(brokerId);
    if (!b || !this.canTalkToDb(b) || b.draining) return false;
    if (b.keyShareHolders > 0) this.stats.heartbeatsUnderKeyShare++;
    b.heartbeatAtMs = this.dbTimeMs;
    return true;
  }

  claim(
    brokerId: string,
    ackDelayMs: number,
    duplicatePacket: boolean,
    crashAfterCommit: boolean
  ): boolean {
    const b = this.brokers.get(brokerId);
    if (!b || !this.canTalkToDb(b) || b.draining) return false;

    const activeGroups = new Set<string>();
    for (const j of this.jobs.values()) {
      if (j.state === 'active' && j.groupId !== null) activeGroups.add(j.groupId);
    }

    let picked: DstJob | null = null;
    for (const j of this.jobs.values()) {
      if (j.state !== 'waiting') continue;
      if (j.groupId !== null && activeGroups.has(j.groupId)) continue;
      if (
        !picked ||
        (j.groupId !== null && picked.groupId === j.groupId && j.groupSeq < picked.groupSeq)
      ) {
        picked = j;
        if (j.groupId === null) break;
      }
    }
    if (!picked) return false;

    const token = this.nextToken++;
    picked.state = 'active';
    picked.leaseToken = token;
    picked.leaseBroker = b.id;
    picked.leaseSession = b.session;
    picked.leaseUntilMs = this.dbTimeMs + DST_LEASE_TTL_MS;
    picked.leaseRenewals = 0;
    this.stats.claims++;

    if (crashAfterCommit) {
      // Simulates DB committed the claim, but TCP socket died before worker saw the job:
      // no wire ACK will arrive, lease MUST be recovered by RecoverySweeper!
      this.stats.crashAfterCommitEvents++;
      return true;
    }

    // Queue a delayed renewal and/or completion on the unreliable network
    if (ackDelayMs > DST_LEASE_TTL_MS / 2) {
      this.wireQueue.push({
        kind: 'renew',
        deliverAtMs: this.dbTimeMs + Math.floor(DST_LEASE_TTL_MS / 2),
        brokerId: b.id,
        jobId: picked.id,
        token,
      });
    }
    this.wireQueue.push({
      kind: 'complete',
      deliverAtMs: this.dbTimeMs + ackDelayMs,
      brokerId: b.id,
      jobId: picked.id,
      token,
    });
    if (duplicatePacket) {
      // Adversarial duplicate/reordered ACK arriving later (tests stale-token fencing!)
      this.wireQueue.push({
        kind: 'complete',
        deliverAtMs: this.dbTimeMs + ackDelayMs + DST_LEASE_TTL_MS + 500,
        brokerId: b.id,
        jobId: picked.id,
        token,
      });
    }
    return true;
  }

  deliverWireOps(routingBrokerId: string, maxDeliver = 8): void {
    if (!this.pgOnline) return;
    const targetBroker = this.brokers.get(routingBrokerId);
    let delivered = 0;
    for (let i = 0; i < this.wireQueue.length && delivered < maxDeliver;) {
      const op = this.wireQueue[i];
      if (op.deliverAtMs > this.dbTimeMs) {
        i++;
        continue;
      }
      this.wireQueue.splice(i, 1);
      delivered++;
      const execBroker =
        targetBroker && this.canTalkToDb(targetBroker)
          ? targetBroker
          : this.brokers.get(op.brokerId);
      if (!execBroker || !this.canTalkToDb(execBroker)) continue;

      const job = this.jobs.get(op.jobId);
      if (!job) continue;

      if (op.kind === 'renew') {
        if (
          job.state === 'active' &&
          job.leaseToken === op.token &&
          (job.leaseUntilMs ?? 0) > this.dbTimeMs
        ) {
          job.leaseUntilMs = this.dbTimeMs + DST_LEASE_TTL_MS;
          job.leaseRenewals++;
          if (!execBroker.draining) {
            if (job.leaseBroker !== execBroker.id) this.stats.handoffs++;
            job.leaseBroker = execBroker.id;
            job.leaseSession = execBroker.session;
          }
          this.stats.renewals++;
        }
      } else {
        // Authoritative PostgreSQL DB-clock + token fencing check (completionOutcome.ts)
        if (
          job.state === 'active' &&
          job.leaseToken === op.token &&
          (job.leaseUntilMs ?? 0) > this.dbTimeMs
        ) {
          job.state = 'completed';
          job.leaseToken = null;
          job.leaseBroker = null;
          job.leaseSession = null;
          job.leaseUntilMs = null;
          job.completedCommits++;
          this.stats.completed++;
        } else {
          this.stats.fencedAcks++;
        }
      }
    }
  }

  startDrain(brokerId: string): void {
    const b = this.brokers.get(brokerId);
    if (b && b.alive) b.draining = true;
  }

  finishDrain(brokerId: string): boolean {
    const b = this.brokers.get(brokerId);
    if (!b || !this.canTalkToDb(b) || !b.draining || b.keyShareHolders > 0) return false;
    for (const j of this.jobs.values()) {
      if (
        j.state === 'active' &&
        j.leaseBroker === b.id &&
        j.leaseSession === b.session &&
        (j.leaseRenewals === 0 || (j.leaseUntilMs ?? 0) <= this.dbTimeMs)
      ) {
        j.state = 'waiting';
        j.leaseToken = null;
        j.leaseBroker = null;
        j.leaseSession = null;
        j.leaseUntilMs = null;
      }
    }
    b.alive = false;
    b.draining = false;
    return true;
  }

  sigkillBroker(brokerId: string): void {
    const b = this.brokers.get(brokerId);
    if (!b || !b.alive) return;
    b.keyShareHolders = 0; // Broken TCP sockets drop FOR KEY SHARE locks in PG
    b.draining = false;
    b.partitioned = true; // Stopped heartbeating until restarted or purged
    this.stats.sigkills++;
  }

  partitionBroker(brokerId: string): void {
    const b = this.brokers.get(brokerId);
    if (!b || !b.alive || b.partitioned) return;
    b.partitioned = true;
    b.keyShareHolders = 0;
    this.stats.partitions++;
  }

  healOrRestartBroker(brokerId: string): void {
    const b = this.brokers.get(brokerId);
    if (!b || !this.pgOnline) return;
    b.partitioned = false;
    if (!b.alive) {
      if (b.keyShareHolders > 0) return; // FOR UPDATE mutual exclusion
      b.alive = true;
      b.session = this.nextSession++;
      b.heartbeatAtMs = this.dbTimeMs;
      b.draining = false;
    }
  }

  purgeStaleBrokers(purgerId: string): void {
    const purger = this.brokers.get(purgerId);
    if (!purger || !this.canTalkToDb(purger)) return;
    for (const target of this.brokers.values()) {
      if (target.id === purger.id || !target.alive || target.keyShareHolders > 0) continue;
      if (target.heartbeatAtMs + DST_STALE_BROKER_MS <= this.dbTimeMs) {
        target.alive = false;
        target.draining = false;
      }
    }
  }

  setPostgresOnline(online: boolean): void {
    if (this.pgOnline && !online) {
      this.stats.pgRestarts++;
      for (const b of this.brokers.values()) b.keyShareHolders = 0;
    }
    this.pgOnline = online;
  }

  recoverExpiredLeases(sweeperId: string): number {
    const s = this.brokers.get(sweeperId);
    if (!s || !this.canTalkToDb(s)) return 0;
    let recovered = 0;
    for (const j of this.jobs.values()) {
      if (j.state === 'active' && (j.leaseUntilMs ?? 0) <= this.dbTimeMs) {
        j.attempts++;
        j.leaseToken = null;
        j.leaseBroker = null;
        j.leaseSession = null;
        j.leaseUntilMs = null;
        j.state = j.attempts >= j.maxAttempts ? 'failed' : 'waiting';
        if (j.state === 'failed') this.stats.failedDlq++;
        recovered++;
        this.stats.reclaimedLeases++;
      }
    }
    return recovered;
  }

  assertInvariants(): void {
    let waiting = 0;
    let active = 0;
    let completed = 0;
    let failed = 0;
    const activeTokens = new Set<number>();
    const activeGroups = new Set<string>();
    const liveDedupKeys = new Set<string>();

    for (const j of this.jobs.values()) {
      if (j.completedCommits > 1) {
        throw new Error(
          `INVARIANT VIOLATION NoDoubleCompletion: job ${j.id} committed ${j.completedCommits} times`
        );
      }
      if (j.state === 'completed' && j.completedCommits !== 1) {
        throw new Error(
          `INVARIANT VIOLATION: completed job ${j.id} has commits=${j.completedCommits}`
        );
      }
      if (j.state !== 'completed' && j.completedCommits !== 0) {
        throw new Error(
          `INVARIANT VIOLATION: non-completed job ${j.id} has commits=${j.completedCommits}`
        );
      }
      if (j.state === 'active') {
        active++;
        if (j.leaseToken === null) throw new Error(`Active job ${j.id} missing leaseToken`);
        if (activeTokens.has(j.leaseToken))
          throw new Error(`Duplicate active leaseToken ${j.leaseToken}`);
        activeTokens.add(j.leaseToken);
        if (j.groupId !== null) {
          if (activeGroups.has(j.groupId)) {
            throw new Error(
              `INVARIANT VIOLATION FifoGroupMutualExclusion: 2 active jobs in group ${j.groupId}`
            );
          }
          activeGroups.add(j.groupId);
        }
      } else {
        if (j.leaseToken !== null) throw new Error(`Non-active job ${j.id} still holds leaseToken`);
        if (j.state === 'waiting') waiting++;
        else if (j.state === 'completed') completed++;
        else failed++;
      }
      if ((j.state === 'waiting' || j.state === 'active') && j.dedupKey !== null) {
        if (liveDedupKeys.has(j.dedupKey)) {
          throw new Error(
            `INVARIANT VIOLATION DedupUniqueness: duplicate live dedupKey ${j.dedupKey}`
          );
        }
        liveDedupKeys.add(j.dedupKey);
      }
    }

    if (waiting + active + completed + failed !== this.stats.enqueuedUnique) {
      throw new Error(
        `INVARIANT VIOLATION ExactConservation: ${waiting}+${active}+${completed}+${failed} != ${this.stats.enqueuedUnique}`
      );
    }
    if (completed !== this.stats.completed || failed !== this.stats.failedDlq) {
      throw new Error(
        `Counter drift: completed=${completed}/${this.stats.completed} failed=${failed}/${this.stats.failedDlq}`
      );
    }
    for (const b of this.brokers.values()) {
      if (!b.alive && b.keyShareHolders !== 0) {
        throw new Error(`INVARIANT VIOLATION NoKeyShareOnDeadBroker: ${b.id}`);
      }
    }
  }

  /** Heal all faults and drain to terminal settlement (verifies liveness!) */
  healAndDrainAll(): void {
    this.setPostgresOnline(true);
    for (const b of this.brokers.values()) {
      b.draining = false;
      this.healOrRestartBroker(b.id);
    }
    for (let iter = 0; iter < 500; iter++) {
      this.advanceClock(1000);
      this.recoverExpiredLeases('b1');
      this.deliverWireOps('b1', 50);
      let remaining = 0;
      for (const j of this.jobs.values()) {
        if (j.state === 'waiting' || j.state === 'active') remaining++;
      }
      if (remaining === 0) break;
      for (const b of this.brokers.values()) {
        while (this.claim(b.id, 500, false, false)) {
          /* claim ready jobs */
        }
      }
      this.advanceClock(600);
      this.deliverWireOps('b2', 100);
      this.assertInvariants();
    }
    this.assertInvariants();
    for (const j of this.jobs.values()) {
      if (j.state !== 'completed' && j.state !== 'failed') {
        throw new Error(`LIVENESS VIOLATION: job ${j.id} stuck in state=${j.state} after heal`);
      }
    }
  }
}
