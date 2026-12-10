import type { JobId } from '../../domain/types/job';
import type { PostgresDeliveredStoreEvent } from '../../infrastructure/persistence/postgres';
import { LRUMap } from '../../shared/lruMap';

export const MAX_DIRECT_INVALIDATION_EPOCHS = 4096;

interface PendingDirectEntry {
  readonly queue: string;
  readonly eventId: number;
}

export interface DirectOpHandle {
  readonly delivered: number[];
}

export interface ClaimOpHandle {
  readonly byJob: Map<JobId, number[]>;
}

export function eventHasAuthoritativePayload(event: PostgresDeliveredStoreEvent): boolean {
  if (event.type === 'pulled' && event.state === 'active') {
    return event.job !== null && event.token !== undefined && event.leaseUntil !== undefined;
  }
  return (
    (event.job !== null && event.state !== null) ||
    (event.removed === true && event.type === 'completed' && Object.hasOwn(event, 'result'))
  );
}

export function canApplyPostgresEventDirectly(
  event: PostgresDeliveredStoreEvent,
  directStatus: 'own' | 'pending-newer' | 'remote',
  hasInFlightDirect: boolean,
  hasPendingRefresh: boolean,
  hasActiveToken: boolean,
  hasQueueRefreshInFlight = false
): 'skip' | 'apply' | 'refresh' {
  const hasPayload = eventHasAuthoritativePayload(event);
  if (hasInFlightDirect) return hasPayload ? 'skip' : 'refresh';
  if (hasPendingRefresh) return 'refresh';
  if (directStatus !== 'remote') return 'skip';
  if (hasQueueRefreshInFlight) return 'refresh';
  return !hasActiveToken && hasPayload ? 'apply' : 'refresh';
}

/**
 * TLA+-verified coordination between locally installed direct writes (push/claim/ack)
 * and commit-ordered PostgreSQL journal events, avoiding redundant per-event SQL reloads.
 */
export class PostgresDirectEvents {
  private readonly pending = new Map<JobId, PendingDirectEntry>();
  private readonly invalidationEpochs: LRUMap<string, number>;
  private readonly inFlightDirect = new Map<JobId, Set<DirectOpHandle>>();
  private readonly inFlightClaims = new Set<ClaimOpHandle>();
  private nextEpoch = 0;
  private evictedFloorEpoch = 0;

  constructor(maxInvalidationEpochs = MAX_DIRECT_INVALIDATION_EPOCHS) {
    this.invalidationEpochs = new LRUMap<string, number>(maxInvalidationEpochs, () => {
      this.evictedFloorEpoch = ++this.nextEpoch;
    });
  }

  epoch(queue: string): number {
    return this.invalidationEpochs.get(queue) ?? this.evictedFloorEpoch;
  }

  hasInFlightDirect(id: JobId): boolean {
    const handles = this.inFlightDirect.get(id);
    return handles !== undefined && handles.size > 0;
  }

  beginDirectOp(id: JobId): DirectOpHandle {
    const handle: DirectOpHandle = { delivered: [] };
    let handles = this.inFlightDirect.get(id);
    if (!handles) {
      handles = new Set<DirectOpHandle>();
      this.inFlightDirect.set(id, handles);
    }
    handles.add(handle);
    return handle;
  }

  endDirectOp(id: JobId, handle: DirectOpHandle): readonly number[] {
    const handles = this.inFlightDirect.get(id);
    if (handles) {
      handles.delete(handle);
      if (handles.size === 0) this.inFlightDirect.delete(id);
    }
    return handle.delivered;
  }

  beginClaimOp(): ClaimOpHandle {
    const handle: ClaimOpHandle = { byJob: new Map() };
    this.inFlightClaims.add(handle);
    return handle;
  }

  endClaimOp(handle: ClaimOpHandle): ReadonlyMap<JobId, number[]> {
    this.inFlightClaims.delete(handle);
    return handle.byJob;
  }

  /**
   * Settle a committed direct write after inspecting events delivered while awaiting PG.
   * Returns `true` when zero SQL reload is needed (either event not yet delivered, or
   * own event was the last delivered event for `id` with no newer remote event behind it).
   */
  settleDirectWrite(
    id: JobId,
    queue: string,
    eventId: number | undefined,
    startEpoch: number,
    delivered: readonly number[],
    allowEarlierEvents: boolean
  ): boolean {
    if (eventId === undefined || this.epoch(queue) !== startEpoch) {
      this.pending.delete(id);
      return false;
    }
    const ownDelivered = delivered.includes(eventId);
    if (!ownDelivered) {
      if (!allowEarlierEvents && delivered.length > 0) {
        this.pending.delete(id);
        return false;
      }
      this.pending.set(id, { queue, eventId });
      return true;
    }
    this.pending.delete(id);
    return delivered[delivered.length - 1] === eventId;
  }

  onInvalidation(queue: string): void {
    this.invalidationEpochs.set(queue, ++this.nextEpoch);
    for (const [id, entry] of this.pending) {
      if (entry.queue === queue) this.pending.delete(id);
    }
  }

  onQueueRefreshed(queue: string, keep: (id: JobId) => boolean): void {
    for (const [id, entry] of this.pending) {
      if (entry.queue === queue && !keep(id)) this.pending.delete(id);
    }
  }

  onEventDelivered(event: PostgresDeliveredStoreEvent): 'own' | 'pending-newer' | 'remote' {
    const directHandles = this.inFlightDirect.get(event.jobId);
    if (directHandles) {
      for (const handle of directHandles) handle.delivered.push(event.id);
    }
    for (const claim of this.inFlightClaims) {
      let list = claim.byJob.get(event.jobId);
      if (!list) {
        list = [];
        claim.byJob.set(event.jobId, list);
      }
      list.push(event.id);
    }
    const entry = this.pending.get(event.jobId);
    if (!entry) return 'remote';
    if (entry.eventId === event.id) {
      this.pending.delete(event.jobId);
      return 'own';
    }
    if (entry.queue !== event.queue) {
      this.pending.delete(event.jobId);
      return 'remote';
    }
    return 'pending-newer';
  }

  clear(): void {
    this.pending.clear();
    this.invalidationEpochs.clear();
    this.inFlightDirect.clear();
    this.inFlightClaims.clear();
    this.nextEpoch = 0;
    this.evictedFloorEpoch = 0;
  }
}
