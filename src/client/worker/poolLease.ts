import type { ConcurrencyPool } from '../concurrencyPool';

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

/** Acquire pre-pull lease(s) for either scalar or native-batch pulls, or null if pool is full. */
export function acquirePullLeasePlan(
  poolLease: WorkerPoolLease | null,
  isBatch: boolean,
  batchSize: number
): PullLeasePlan | null {
  if (!poolLease) return { pullCount: batchSize, scalarLeases: null, freshBatchLease: null };
  if (isBatch) {
    const acquired = poolLease.acquireBatchForPull();
    return acquired
      ? { pullCount: batchSize, scalarLeases: null, freshBatchLease: acquired.lease }
      : null;
  }
  const scalarLeases = poolLease.acquireScalarForPull(batchSize);
  return scalarLeases
    ? { pullCount: scalarLeases.length, scalarLeases, freshBatchLease: null }
    : null;
}

/**
 * Per-Worker coordinator for `ConcurrencyPool` pre-pull slot acquisition.
 *
 * Maintains at most one queued `pool.acquire()` waiter per worker, hands off a
 * granted lease synchronously into the pull/batch loop, and guarantees zero
 * leaked leases across empty pulls, pull errors, pause, close, and scale-down.
 */
export class WorkerPoolLease {
  private reservedLease: PoolRelease | null = null;
  private batchLease: PoolRelease | null = null;
  private waitAbort: AbortController | null = null;
  private readonly liveLeases = new Set<PoolRelease>();

  constructor(private readonly pool: ConcurrencyPool) {}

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

  /** Acquire `1..maxCount` leases without blocking for a scalar broker pull. */
  acquireScalarForPull(maxCount: number): PoolRelease[] | null {
    const leases: PoolRelease[] = [];
    if (this.reservedLease) {
      leases.push(this.reservedLease);
      this.reservedLease = null;
    }
    while (leases.length < maxCount) {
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
        onDeferred?.();
      }
      return;
    }
    const ac = new AbortController();
    this.waitAbort = ac;
    void this.pool.acquire(ac.signal).then(
      (rawRelease) => {
        if (this.waitAbort === ac) this.waitAbort = null;
        if (ac.signal.aborted || !canUseSlot()) {
          rawRelease();
          if (!ac.signal.aborted) onDeferred?.();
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
  }

  /** Cancel active wait and release both reserved and pending batch leases. */
  cancelAndReleaseHeld(): void {
    this.cancelWaitAndReleaseReserved();
    this.releaseBatchLease();
  }

  /** Unconditionally release every live lease acquired by this worker (used on close). */
  releaseAllLive(): void {
    this.cancelAndReleaseHeld();
    for (const release of [...this.liveLeases]) release();
    this.liveLeases.clear();
  }
}

/** Per-SandboxedWorker coordinator for async pre-pull `ConcurrencyPool` acquisition. */
export class SandboxedPoolLease {
  private waitAbort: AbortController | null = null;

  constructor(private readonly pool: ConcurrencyPool) {}

  abortWait(): void {
    const ac = this.waitAbort;
    this.waitAbort = null;
    ac?.abort();
  }

  async acquireForPull(
    maxCount: number,
    canContinue: () => boolean,
    getIdleCount: () => number
  ): Promise<PoolRelease[] | null> {
    let first = this.pool.tryAcquire();
    if (!first) {
      const ac = new AbortController();
      this.waitAbort = ac;
      try {
        first = await this.pool.acquire(ac.signal);
      } catch {
        return null;
      } finally {
        if (this.waitAbort === ac) this.waitAbort = null;
      }
      if (ac.signal.aborted || !canContinue()) {
        first();
        return null;
      }
    }
    const idleNow = getIdleCount();
    if (!canContinue() || idleNow <= 0) {
      first();
      return null;
    }
    const target = Math.min(maxCount, idleNow);
    const leases: PoolRelease[] = [first];
    while (leases.length < target) {
      const extra = this.pool.tryAcquire();
      if (!extra) break;
      leases.push(extra);
    }
    return leases;
  }
}
