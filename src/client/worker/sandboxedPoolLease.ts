import type { ConcurrencyPool } from '../concurrencyPool';
import type { PoolRelease } from './poolLease';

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
