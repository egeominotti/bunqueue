/** Delivery-fenced JobHeartbeatB stale parsing and older-broker fallback for legacy Worker. */

import type { Response } from './connection-types.js';
import { CommandError } from './errors.js';
import type { ActiveDelivery } from './worker-types.js';

export type RawHeartbeatCall = (
  command: Record<string, unknown> & { cmd: string }
) => Promise<Response>;

/** Parse `stale` job IDs from a `JobHeartbeatB` response, or `null` when an older broker omitted it. */
export function parseBatchStaleIds(response: Response, ids: readonly string[]): Set<string> | null {
  const payload =
    response.data && typeof response.data === 'object'
      ? (response.data as Record<string, unknown>)
      : (response as Record<string, unknown>);
  if (Array.isArray(payload.stale)) {
    return new Set(payload.stale.map(String));
  }
  const count = typeof payload.count === 'number' ? payload.count : undefined;
  if (count !== undefined && count < ids.length) {
    return null;
  }
  return new Set();
}

const DEFINITIVE_LEASE_REJECTION_RE =
  /(job not found|not active|invalid token|invalid lock|lock expired|lock not found)/i;

function isDefinitiveLeaseRejection(err: unknown): boolean {
  return err instanceof CommandError && DEFINITIVE_LEASE_REJECTION_RE.test(err.message);
}

/** Partition deliveries so each batch has strictly unique job IDs. */
function partitionUniqueDeliveries(deliveries: readonly ActiveDelivery[]): ActiveDelivery[][] {
  const batches: ActiveDelivery[][] = [];
  let current: ActiveDelivery[] = [];
  let seen = new Set<string>();
  for (const delivery of deliveries) {
    if (seen.has(delivery.id)) {
      batches.push(current);
      current = [];
      seen = new Set<string>();
    }
    current.push(delivery);
    seen.add(delivery.id);
  }
  if (current.length > 0) batches.push(current);
  return batches;
}

/** Renew one chunk of active deliveries and settle delivery-fenced stale/renewed IDs. */
export async function renewDeliveryChunk(
  deliveries: readonly ActiveDelivery[],
  activeDeliveries: ReadonlySet<ActiveDelivery>,
  call: RawHeartbeatCall,
  isStopped: () => boolean,
  onError: (err: unknown) => void,
  onLockRenewalFailed?: (jobIds: string[]) => void,
  onLocksRenewed?: (jobIds: string[]) => void
): Promise<void> {
  if (deliveries.length === 0 || isStopped()) return;
  for (const batch of partitionUniqueDeliveries(deliveries)) {
    if (isStopped()) return;
    await renewUniqueBatch(
      batch,
      activeDeliveries,
      call,
      isStopped,
      onError,
      onLockRenewalFailed,
      onLocksRenewed
    );
  }
}

async function renewUniqueBatch(
  deliveries: readonly ActiveDelivery[],
  activeDeliveries: ReadonlySet<ActiveDelivery>,
  call: RawHeartbeatCall,
  isStopped: () => boolean,
  onError: (err: unknown) => void,
  onLockRenewalFailed?: (jobIds: string[]) => void,
  onLocksRenewed?: (jobIds: string[]) => void
): Promise<void> {
  const ids = deliveries.map((d) => d.id);
  const tokens = deliveries.map((d) => d.token);
  let staleIds: Set<string>;
  try {
    const response = await call({ cmd: 'JobHeartbeatB', ids, tokens });
    const parsed = parseBatchStaleIds(response, ids);
    if (parsed !== null) {
      staleIds = parsed;
    } else {
      staleIds = new Set<string>();
      for (const delivery of deliveries) {
        if (isStopped()) return;
        try {
          await call({ cmd: 'JobHeartbeat', id: delivery.id, token: delivery.token });
        } catch (probeErr) {
          if (isDefinitiveLeaseRejection(probeErr)) {
            staleIds.add(delivery.id);
          } else {
            onError(probeErr);
            return;
          }
        }
      }
    }
  } catch (err) {
    if (!isStopped()) onError(err);
    return;
  }

  const failed: string[] = [];
  const renewed: string[] = [];
  for (const delivery of deliveries) {
    if (!activeDeliveries.has(delivery) || delivery.handledExternally || delivery.lockLost) {
      continue;
    }
    if (staleIds.has(delivery.id)) {
      delivery.lockLost = true;
      failed.push(delivery.id);
    } else {
      renewed.push(delivery.id);
    }
  }
  if (failed.length > 0) onLockRenewalFailed?.(failed);
  if (renewed.length > 0) onLocksRenewed?.(renewed);
}
