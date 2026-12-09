import type { SafeTimer } from '../../shared/timers';

const COMPACT_MIN_HEAD = 1024;
const COMPACT_MIN_DEAD = 32;
const NOOP = () => {};

export interface Waiter {
  resolve: () => void;
  timer: SafeTimer | undefined;
  cancelled: boolean;
  signal?: AbortSignal;
  onAbort?: () => void;
}

export interface WaiterLane {
  entries: Waiter[];
  head: number;
  active: number;
}

export function advanceWaiterHead(lane: WaiterLane): void {
  while (lane.head < lane.entries.length && lane.entries[lane.head]?.cancelled) {
    lane.head++;
  }
}

export function releaseWaiterEntry(waiter: Waiter): void {
  waiter.cancelled = true;
  waiter.timer?.clear();
  waiter.timer = undefined;
  if (waiter.signal && waiter.onAbort) {
    waiter.signal.removeEventListener('abort', waiter.onAbort);
  }
  waiter.signal = undefined;
  waiter.onAbort = undefined;
  waiter.resolve = NOOP;
}

export function compactWaiterLane(lane: WaiterLane): void {
  if (lane.active === 0) {
    lane.entries = [];
    lane.head = 0;
    return;
  }
  if (lane.head >= COMPACT_MIN_HEAD && lane.head * 2 >= lane.entries.length) {
    lane.entries = lane.entries.slice(lane.head);
    lane.head = 0;
  }
  if (lane.entries.length - lane.head > Math.max(COMPACT_MIN_DEAD, lane.active * 2)) {
    const live: Waiter[] = [];
    for (let i = lane.head; i < lane.entries.length; i++) {
      const entry = lane.entries[i];
      if (entry && !entry.cancelled) live.push(entry);
    }
    lane.entries = live;
    lane.head = 0;
  }
}

export function wakeWaiterLane(lane: WaiterLane, limit: number): number {
  let woken = 0;
  while (woken < limit && lane.active > 0) {
    const waiter = lane.entries[lane.head++];
    if (!waiter || waiter.cancelled) continue;
    const resolve = waiter.resolve;
    releaseWaiterEntry(waiter);
    lane.active--;
    woken++;
    resolve();
  }
  return woken;
}

export function drainWaiterLane(lane: WaiterLane): number {
  let drained = 0;
  for (let i = lane.head; i < lane.entries.length; i++) {
    const waiter = lane.entries[i];
    if (!waiter || waiter.cancelled) continue;
    const resolve = waiter.resolve;
    releaseWaiterEntry(waiter);
    lane.active--;
    drained++;
    resolve();
  }
  lane.entries = [];
  lane.head = 0;
  return drained;
}
