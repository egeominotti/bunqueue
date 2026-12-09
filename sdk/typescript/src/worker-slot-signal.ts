import { type ActiveDelivery, sleep } from './worker-types.js';

/** One-shot wake-up used by the pull loop while every worker slot is busy. */
export class SlotSignal {
  private waiter: (() => void) | null = null;

  wait(timeoutMs: number): Promise<void> {
    return new Promise((resolve) => {
      let settled = false;
      const finish = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (this.waiter === finish) this.waiter = null;
        resolve();
      };
      const timer = setTimeout(finish, timeoutMs);
      this.waiter = finish;
    });
  }

  notify(): void {
    this.waiter?.();
  }
}

/** One-shot worker readiness gate: settles once on registration or rejects cleanly on pre-ready close. */
export class ReadyGate {
  readonly promise: Promise<void>;
  private resolveFn: (() => void) | null = null;
  private rejectFn: ((err: Error) => void) | null = null;
  private ready = false;

  constructor() {
    this.promise = new Promise<void>((resolve, reject) => {
      this.resolveFn = resolve;
      this.rejectFn = reject;
    });
    // Suppress unhandled rejection when no caller awaits waitUntilReady().
    this.promise.catch(() => {});
  }

  get isReady(): boolean {
    return this.ready;
  }

  markReady(): boolean {
    if (this.ready) return false;
    this.ready = true;
    this.resolveFn?.();
    this.resolveFn = null;
    this.rejectFn = null;
    return true;
  }

  failIfPending(err: Error): void {
    if (this.ready) return;
    this.rejectFn?.(err);
    this.resolveFn = null;
    this.rejectFn = null;
  }
}

/** Mark matching active deliveries cancelled; returns true if any delivery matched. */
export function markJobCancelled(deliveries: Iterable<ActiveDelivery>, jobId: string): boolean {
  let matched = false;
  for (const delivery of deliveries) {
    if (delivery.id === jobId) {
      delivery.cancelled = true;
      matched = true;
    }
  }
  return matched;
}

/** Mark every active delivery cancelled and return the unique affected job IDs. */
export function markAllCancelled(deliveries: Iterable<ActiveDelivery>): Set<string> {
  const cancelledIds = new Set<string>();
  for (const delivery of deliveries) {
    delivery.cancelled = true;
    cancelledIds.add(delivery.id);
  }
  return cancelledIds;
}

/** Check whether any active delivery for `jobId` has been marked cancelled. */
export function hasCancelledDelivery(deliveries: Iterable<ActiveDelivery>, jobId: string): boolean {
  for (const delivery of deliveries) {
    if (delivery.id === jobId && delivery.cancelled) return true;
  }
  return false;
}

/** Wait until all non-self-closing deliveries settle or force-close triggers. */
export async function waitForPeerDeliveries(
  deliveries: ReadonlySet<ActiveDelivery>,
  isForceClosed: () => boolean
): Promise<void> {
  while (!isForceClosed()) {
    let hasPeer = false;
    for (const d of deliveries) {
      if (!d.selfClosing) {
        hasPeer = true;
        break;
      }
    }
    if (!hasPeer) return;
    await sleep(10);
  }
}

/** Drain active deliveries, stop heartbeats, unregister if connected, and wait for released pulls. */
export async function drainWorkerShutdown(opts: {
  readonly deliveries: ReadonlySet<ActiveDelivery>;
  readonly flushAckBatcher: (waitAll: boolean) => Promise<void>;
  readonly clearHeartbeat: () => void;
  readonly shouldUnregister: () => boolean;
  readonly unregister: () => Promise<unknown>;
  readonly hasReleasingPulls: () => boolean;
  readonly isForceClosed: () => boolean;
}): Promise<void> {
  while (!opts.isForceClosed() && opts.deliveries.size > 0) {
    await opts.flushAckBatcher(false);
    if (!opts.isForceClosed() && opts.deliveries.size > 0) await sleep(10);
  }
  if (!opts.isForceClosed()) await opts.flushAckBatcher(true);
  opts.clearHeartbeat();
  if (!opts.isForceClosed() && opts.shouldUnregister()) await opts.unregister();
  while (!opts.isForceClosed() && opts.hasReleasingPulls()) await sleep(10);
}
