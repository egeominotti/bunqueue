import type { Job } from '../types/jobs/model';

const groupFifoOrders = new WeakMap<object, bigint>();

/** Read the broker-internal admission order used by grouped FIFO lanes. */
export function getGroupFifoOrder(job: Job): bigint | null {
  return groupFifoOrders.get(job) ?? null;
}

/** Stamp a stable order without mutating the Job's JSC object shape or exposing it over the protocol. */
export function setGroupFifoOrder(job: Job, order: bigint): void {
  groupFifoOrders.set(job, order);
}

/** Preserve the hidden order when an immutable job replacement is created. */
export function copyGroupFifoOrder(source: Job, target: Job): void {
  const order = groupFifoOrders.get(source);
  if (order !== undefined) groupFifoOrders.set(target, order);
}

/** Restore a validated decimal order from SQLite extended options. */
export function restoreGroupFifoOrder(job: Job, stored: string | null): void {
  if (stored === null || !/^[1-9]\d*$/.test(stored)) return;
  groupFifoOrders.set(job, BigInt(stored));
}
