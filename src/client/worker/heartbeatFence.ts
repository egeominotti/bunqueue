import type { HeartbeatEntry, HeartbeatOutcome } from './workerHeartbeat';

export interface FencedDelivery {
  readonly generation: number;
  readonly token: string | null;
  lockLost?: boolean;
}

/** Snapshot renewable deliveries, excluding any delivery already marked lock-lost. */
export function snapshotRenewableDeliveries(
  currentDeliveries: ReadonlyMap<string, FencedDelivery>,
  ids: Iterable<string>,
  useLocks: boolean
): HeartbeatEntry[] {
  const entries: HeartbeatEntry[] = [];
  for (const id of ids) {
    const delivery = currentDeliveries.get(id);
    if (!delivery || delivery.lockLost) continue;
    entries.push({
      id,
      generation: delivery.generation,
      token: useLocks ? (delivery.token ?? undefined) : undefined,
    });
  }
  return entries;
}

/**
 * Apply definitive broker renewal/rejection outcomes fenced by delivery generation.
 * Marks each lost delivery at most once and ignores deliveries completed or superseded locally.
 */
export function settleHeartbeatOutcome(
  currentDeliveries: ReadonlyMap<string, FencedDelivery>,
  entries: readonly HeartbeatEntry[],
  staleIds: ReadonlySet<string>
): HeartbeatOutcome {
  const renewed: string[] = [];
  const failed: string[] = [];
  for (const entry of entries) {
    const current = currentDeliveries.get(entry.id);
    if (!current || current.generation !== entry.generation || current.lockLost) continue;
    if (staleIds.has(entry.id)) {
      current.lockLost = true;
      failed.push(entry.id);
    } else {
      renewed.push(entry.id);
    }
  }
  return { renewed, failed };
}

export const MAX_HEARTBEAT_BATCH_ITEMS = 10_000;

const DEFINITIVE_LEASE_REJECTION_RE =
  /(job not found|not active|invalid token|invalid lock|lock expired|lock not found)/i;

/** True only when a broker `{ ok: false }` heartbeat error is a definitive job/lease rejection. */
export function isDefinitiveLeaseRejection(error: unknown): boolean {
  return typeof error === 'string' && DEFINITIVE_LEASE_REJECTION_RE.test(error);
}

/** Partition deliveries into batches with unique job IDs and bounded by `maxBatch`. */
export function partitionUniqueBatches<T>(
  items: readonly T[],
  getId: (item: T) => string,
  maxBatch = MAX_HEARTBEAT_BATCH_ITEMS
): T[][] {
  const batches: T[][] = [];
  let current: T[] = [];
  let seen = new Set<string>();
  for (const item of items) {
    const id = getId(item);
    if (current.length >= maxBatch || seen.has(id)) {
      batches.push(current);
      current = [];
      seen = new Set<string>();
    }
    current.push(item);
    seen.add(id);
  }
  if (current.length > 0) batches.push(current);
  return batches;
}
