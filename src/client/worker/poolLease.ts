import type { ConcurrencyPool } from '../concurrencyPool';
import {
  allocateLeaseId,
  computeFairShareTarget,
  getContenderCount,
  notifyDeferredPeers,
  registerContender,
  unregisterContender,
} from './poolFairShare';

export { SandboxedPoolLease } from './sandboxedPoolLease';

export type PoolRelease = () => void;

/** Release every remaining one-shot lease in `leases` and empty the array. */
export function releasePoolLeases(leases: PoolRelease[]): void {
  while (leases.length > 0) leases.pop()?.();
}

/** Release and clear a single delivery/slot pool lease (idempotent). */
export function releaseHeldPoolLease(holder: { poolRelease?: PoolRelease | null }): void {
  const release = holder.poolRelease;
  if (!release) return;
  holder.poolRelease = null;
  release();
}

/** Pair pulled deliveries 1:1 with acquired scalar pool leases, releasing leftovers. */
export function bindScalarPoolLeases<D extends { poolRelease?: PoolRelease | null }>(
  deliveries: D[],
  leases: PoolRelease[]
): { bound: D[]; excess: D[] } {
  const bound: D[] = [];
  const excess: D[] = [];
  for (const delivery of deliveries) {
    const lease = leases.pop();
    if (lease) {
      delivery.poolRelease = lease;
      bound.push(delivery);
    } else {
      excess.push(delivery);
    }
  }
  releasePoolLeases(leases);
  return { bound, excess };
}

export interface PullLeasePlan {
  readonly pullCount: number;
  readonly scalarLeases: PoolRelease[] | null;
  freshBatchLease: PoolRelease | null;
}

/** Acquire pre-pull lease(s) for scalar or native-batch pulls, `'deferred'`, or `null` if full. */
export function acquirePullLeasePlan(
  poolLease: WorkerPoolLease | null,
  isBatch: boolean,
  batchSize: number,
  workerCap?: number
): PullLeasePlan | 'deferred' | null {
  if (!poolLease) return { pullCount: batchSize, scalarLeases: null, freshBatchLease: null };
  if (isBatch) {
    const acquired = poolLease.acquireBatchForPull();
    return acquired
      ? { pullCount: batchSize, scalarLeases: null, freshBatchLease: acquired.lease }
      : null;
  }
  const scalar = poolLease.acquireScalarForPull(batchSize, workerCap);
  if (scalar === null) return null;
  if (!Array.isArray(scalar)) return 'deferred';
  return { pullCount: scalar.length, scalarLeases: scalar, freshBatchLease: null };
}

/**
 * Per-Worker coordinator for `ConcurrencyPool` pre-pull slot acquisition.
 *
 * Maintains at most one queued `pool.acquire()` waiter per worker, hands off a
 * granted lease synchronously into the pull/batch loop, and guarantees zero
 * leaked leases across empty pulls, pull errors, pause, close, and scale-down.
 */
export class WorkerPoolLease {
  readonly leaseId = allocateLeaseId();
  private reservedLease: PoolRelease | null = null;
  private batchLease: PoolRelease | null = null;
  private waitAbort: AbortController | null = null;
  private readonly liveLeases = new Set<PoolRelease>();
  private workerCap: number;
  private readonly onPeerIdle?: () => void;
  private deferred = false;

  constructor(
    private readonly pool: ConcurrencyPool,
    workerCap = Number.POSITIVE_INFINITY,
    onPeerIdle?: () => void
  ) {
    this.workerCap = workerCap;
    this.onPeerIdle = onPeerIdle;
  }

  getWorkerCap(): number {
    return this.workerCap;
  }

  setWorkerCap(cap: number): void {
    const prev = this.workerCap;
    this.workerCap = cap;
    if (cap < prev) notifyDeferredPeers(this.pool, this);
  }

  wakeIfDeferred(): void {
    if (!this.deferred) return;
    this.deferred = false;
    this.onPeerIdle?.();
  }

  markContending(): void {
    registerContender(this.pool, this);
  }

  markIdle(): void {
    this.deferred = false;
    unregisterContender(this.pool, this);
  }

  private track(raw: PoolRelease): PoolRelease {
    const tracked: PoolRelease = () => {
      this.liveLeases.delete(tracked);
      raw();
    };
    this.liveLeases.add(tracked);
    return tracked;
  }

  private tryAcquireTracked(): PoolRelease | null {
    const raw = this.pool.tryAcquire();
    return raw ? this.track(raw) : null;
  }

  isWaiting(): boolean {
    return this.waitAbort !== null;
  }

  hasBatchLease(): boolean {
    return this.batchLease !== null;
  }

  releaseReserved(): void {
    const release = this.reservedLease;
    if (!release) return;
    this.reservedLease = null;
    release();
  }

  holdBatchLease(release: PoolRelease): void {
    if (this.batchLease && this.batchLease !== release) this.batchLease();
    this.batchLease = release;
  }

  releaseBatchLease(): void {
    const release = this.batchLease;
    if (!release) return;
    this.batchLease = null;
    release();
  }

  /** Acquire `1..maxCount` leases without blocking for a scalar broker pull, honoring fair share. */
  acquireScalarForPull(
    maxCount: number,
    workerCap = this.workerCap
  ): PoolRelease[] | { readonly kind: 'deferred' } | null {
    this.workerCap = workerCap;
    this.markContending();
    const contenders = getContenderCount(this.pool);
    const activeHeld = this.liveLeases.size - (this.reservedLease ? 1 : 0);
    let target = maxCount;
    if (contenders > 1) {
      const fairShare = computeFairShareTarget(this.pool, this, maxCount, workerCap);
      if (this.reservedLease === null && activeHeld > 0 && activeHeld >= fairShare) {
        this.deferred = true;
        return { kind: 'deferred' };
      }
      target = Math.max(1, Math.min(maxCount, Math.max(1, fairShare - activeHeld)));
    }
    this.deferred = false;
    const leases: PoolRelease[] = [];
    if (this.reservedLease) {
      leases.push(this.reservedLease);
      this.reservedLease = null;
    }
    while (leases.length < target) {
      const lease = this.tryAcquireTracked();
      if (!lease) break;
      leases.push(lease);
    }
    return leases.length > 0 ? leases : null;
  }

  /** Acquire 1 lease (or reuse an already-held pending batch lease) for a native batch pull. */
  acquireBatchForPull(): { lease: PoolRelease | null; reused: boolean } | null {
    if (this.batchLease !== null) {
      this.releaseReserved();
      return { lease: null, reused: true };
    }
    let lease: PoolRelease | null = null;
    if (this.reservedLease) {
      lease = this.reservedLease;
      this.reservedLease = null;
    } else {
      lease = this.tryAcquireTracked();
    }
    return lease ? { lease, reused: false } : null;
  }

  /** Take the held batch lease, or acquire one for a split leftover native batch. */
  takeOrAcquireBatchLease(): PoolRelease | null {
    if (this.batchLease) {
      const release = this.batchLease;
      this.batchLease = null;
      return release;
    }
    if (this.reservedLease) {
      const release = this.reservedLease;
      this.reservedLease = null;
      return release;
    }
    return this.tryAcquireTracked();
  }

  /** Register at most one FIFO waiter; immediately releases if worker stops before continuation. */
  ensureWaiter(canUseSlot: () => boolean, onGranted: () => void, onDeferred?: () => void): void {
    if (this.waitAbort !== null) return;
    if (this.reservedLease !== null) {
      if (canUseSlot()) onGranted();
      else {
        this.releaseReserved();
        this.markIdle();
        onDeferred?.();
      }
      return;
    }
    this.markContending();
    const ac = new AbortController();
    this.waitAbort = ac;
    void this.pool.acquire(ac.signal).then(
      (rawRelease) => {
        if (this.waitAbort === ac) this.waitAbort = null;
        if (ac.signal.aborted || !canUseSlot()) {
          rawRelease();
          if (!ac.signal.aborted) {
            this.markIdle();
            onDeferred?.();
          }
          return;
        }
        if (this.reservedLease !== null) {
          rawRelease();
          return;
        }
        this.reservedLease = this.track(rawRelease);
        onGranted();
      },
      () => {
        if (this.waitAbort === ac) this.waitAbort = null;
      }
    );
  }

  /** Cancel an active waiter and release any unconsumed reserved lease. */
  cancelWaitAndReleaseReserved(): void {
    const ac = this.waitAbort;
    this.waitAbort = null;
    ac?.abort();
    this.releaseReserved();
    this.markIdle();
  }

  /** Cancel active wait and release both reserved and pending batch leases. */
  cancelAndReleaseHeld(): void {
    const ac = this.waitAbort;
    this.waitAbort = null;
    ac?.abort();
    this.releaseReserved();
    this.releaseBatchLease();
    this.markIdle();
  }

  /** Unconditionally release every live lease acquired by this worker (used on close). */
  releaseAllLive(): void {
    const ac = this.waitAbort;
    this.waitAbort = null;
    ac?.abort();
    this.reservedLease = null;
    this.batchLease = null;
    for (const release of [...this.liveLeases]) release();
    this.liveLeases.clear();
    this.markIdle();
  }
}
