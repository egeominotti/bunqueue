import type { ConcurrencyPool } from '../concurrencyPool';

export interface FairShareContender {
  readonly leaseId: number;
  getWorkerCap(): number;
  wakeIfDeferred(): void;
}

const poolContenders = new WeakMap<ConcurrencyPool, Set<FairShareContender>>();
let nextLeaseId = 1;

/** Allocate a monotonic deterministic tie-breaker id for a `WorkerPoolLease`. */
export function allocateLeaseId(): number {
  return nextLeaseId++;
}

/** Register a worker lease as actively contending on `pool`. */
export function registerContender(pool: ConcurrencyPool, contender: FairShareContender): void {
  let set = poolContenders.get(pool);
  if (!set) {
    set = new Set();
    poolContenders.set(pool, set);
  }
  set.add(contender);
}

/** Remove a worker lease from `pool`'s active contenders and wake any deferred peers. */
export function unregisterContender(pool: ConcurrencyPool, contender: FairShareContender): void {
  const set = poolContenders.get(pool);
  if (!set || !set.delete(contender)) return;
  if (set.size === 0) {
    poolContenders.delete(pool);
    return;
  }
  notifyDeferredPeers(pool, contender);
}

/** Wake contending peers currently deferred on fair share (e.g. after a peer idles or scales down). */
export function notifyDeferredPeers(pool: ConcurrencyPool, exclude?: FairShareContender): void {
  const set = poolContenders.get(pool);
  if (!set) return;
  for (const peer of [...set]) {
    if (peer !== exclude) peer.wakeIfDeferred();
  }
}

/** Return the current count of actively contending leases sharing `pool`. */
export function getContenderCount(pool: ConcurrencyPool): number {
  return poolContenders.get(pool)?.size ?? 0;
}

function normalizeCap(cap: number, poolMax: number): number {
  if (!Number.isFinite(cap) || cap >= poolMax) return poolMax;
  return Math.max(1, Math.floor(cap));
}

/**
 * Water-filling max-min fair share of `pool.max` across all contending workers' caps.
 * Single busy worker gets `maxCount`; multiple contending workers split `pool.max`
 * ascending by `workerCap` with deterministic `leaseId` tie-breaking.
 */
export function computeFairShareTarget(
  pool: ConcurrencyPool,
  self: FairShareContender,
  maxCount: number,
  workerCap: number
): number {
  const set = poolContenders.get(pool);
  if (!set || set.size <= 1) return maxCount;

  const poolMax = pool.max;
  const peers: Array<{ peer: FairShareContender; cap: number }> = [];
  for (const peer of set) {
    const rawCap = peer === self ? workerCap : peer.getWorkerCap();
    peers.push({ peer, cap: normalizeCap(rawCap, poolMax) });
  }
  peers.sort((a, b) => a.cap - b.cap || a.peer.leaseId - b.peer.leaseId);

  let rem = poolMax;
  let remN = peers.length;
  for (let i = 0; i < peers.length; i++) {
    const floorShare = Math.floor(rem / remN);
    if (peers[i].cap <= floorShare) {
      if (peers[i].peer === self) return peers[i].cap;
      rem -= peers[i].cap;
      remN--;
      continue;
    }
    const extra = rem - floorShare * remN;
    for (let j = i; j < peers.length; j++) {
      if (peers[j].peer === self) {
        return j - i < extra ? floorShare + 1 : floorShare;
      }
    }
    break;
  }
  return maxCount;
}
