import { GroupStatus, type GroupRateLimitOverride } from '../types/group';

export interface RateWindow {
  max: number;
  duration: number;
  startedAt: number;
  count: number;
}

export interface GroupConcurrencyEntry {
  readonly limit: number;
  readonly expiresAt: number | null;
}

export interface GroupLimitStatus {
  eligible: boolean;
  retryAt: number | null;
}

export interface GroupStatusSnapshot {
  readonly paused: boolean;
  readonly manualRateLimitUntil: number | undefined;
  readonly window: RateWindow | undefined;
  readonly rateOverride: GroupRateLimitOverride | undefined;
  readonly concurrencyOverride: GroupConcurrencyEntry | undefined;
  readonly lastWorkerConcurrency: number | undefined;
  readonly activeCount: number;
  readonly now: number;
}

/** True when a manual rate limit or an active exhausted rate window blocks the group. */
export function isGroupRateLimitedSnapshot(snapshot: GroupStatusSnapshot): boolean {
  if (snapshot.manualRateLimitUntil !== undefined && snapshot.now < snapshot.manualRateLimitUntil) {
    return true;
  }
  const win = snapshot.window;
  if (win && snapshot.now < win.startedAt + win.duration && win.count >= win.max) {
    return true;
  }
  return false;
}

/** True when the group holds any live control/override/rate state (excluding lastWorkerConcurrency). */
export function hasLiveGroupControlState(snapshot: GroupStatusSnapshot): boolean {
  if (snapshot.paused) return true;
  if (snapshot.manualRateLimitUntil !== undefined && snapshot.now < snapshot.manualRateLimitUntil) {
    return true;
  }
  if (snapshot.window && snapshot.now < snapshot.window.startedAt + snapshot.window.duration) {
    return true;
  }
  if (snapshot.rateOverride !== undefined) return true;
  if (snapshot.concurrencyOverride !== undefined) return true;
  return false;
}

/** Classify group runtime status using strict precedence: paused > limited > maxed > waiting. */
export function classifyGroupStatusSnapshot(snapshot: GroupStatusSnapshot): GroupStatus {
  if (snapshot.paused) return GroupStatus.Paused;
  if (isGroupRateLimitedSnapshot(snapshot)) return GroupStatus.Limited;
  const effectiveConcurrency =
    snapshot.concurrencyOverride?.limit ?? snapshot.lastWorkerConcurrency ?? null;
  if (effectiveConcurrency !== null && snapshot.activeCount >= effectiveConcurrency) {
    return GroupStatus.Maxed;
  }
  return GroupStatus.Waiting;
}

export function collectGroupIdsByQueue(
  queue: string,
  maps: ReadonlyArray<ReadonlyMap<string, unknown>>,
  paused: ReadonlySet<string>
): string[] {
  const prefix = `${queue}\0`;
  const ids = new Set<string>();
  for (const collection of maps) {
    for (const groupKey of collection.keys()) {
      if (groupKey.startsWith(prefix)) ids.add(groupKey.slice(prefix.length));
    }
  }
  for (const groupKey of paused) {
    if (groupKey.startsWith(prefix)) ids.add(groupKey.slice(prefix.length));
  }
  return Array.from(ids);
}

export function collectQueueNamesFromGroupMaps(
  maps: ReadonlyArray<ReadonlyMap<string, unknown>>,
  paused: ReadonlySet<string>
): string[] {
  const queues = new Set<string>();
  for (const collection of maps) {
    for (const groupKey of collection.keys()) queues.add(groupKey.slice(0, groupKey.indexOf('\0')));
  }
  for (const groupKey of paused) queues.add(groupKey.slice(0, groupKey.indexOf('\0')));
  return Array.from(queues);
}

export function clearGroupMapsForQueue(
  queue: string,
  maps: ReadonlyArray<Map<string, unknown>>,
  paused: Set<string>
): void {
  const prefix = `${queue}\0`;
  for (const map of maps) {
    for (const groupKey of map.keys()) {
      if (groupKey.startsWith(prefix)) map.delete(groupKey);
    }
  }
  for (const groupKey of paused) {
    if (groupKey.startsWith(prefix)) paused.delete(groupKey);
  }
}

export function pruneExpiredGroupEntries(
  windows: Map<string, RateWindow>,
  manualRateLimits: Map<string, number>,
  concurrencyOverrides: Map<string, GroupConcurrencyEntry>,
  now: number
): void {
  for (const [groupKey, window] of windows) {
    if (now >= window.startedAt + window.duration) windows.delete(groupKey);
  }
  for (const [groupKey, until] of manualRateLimits) {
    if (now >= until) manualRateLimits.delete(groupKey);
  }
  for (const [groupKey, entry] of concurrencyOverrides) {
    if (entry.expiresAt !== null && now >= entry.expiresAt) concurrencyOverrides.delete(groupKey);
  }
}

export function buildGroupStatusSnapshot(
  groupKey: string,
  activeCount: number,
  now: number,
  maps: {
    paused: ReadonlySet<string>;
    manualRateLimits: Map<string, number>;
    windows: Map<string, RateWindow>;
    rateOverrides: ReadonlyMap<string, GroupRateLimitOverride>;
    concurrencyOverride: GroupConcurrencyEntry | undefined;
    lastWorkerConcurrency: ReadonlyMap<string, number>;
  }
): GroupStatusSnapshot {
  const manualUntil = maps.manualRateLimits.get(groupKey);
  if (manualUntil !== undefined && now >= manualUntil) maps.manualRateLimits.delete(groupKey);
  const win = maps.windows.get(groupKey);
  if (win && now >= win.startedAt + win.duration) maps.windows.delete(groupKey);
  return {
    paused: maps.paused.has(groupKey),
    manualRateLimitUntil: maps.manualRateLimits.get(groupKey),
    window: maps.windows.get(groupKey),
    rateOverride: maps.rateOverrides.get(groupKey),
    concurrencyOverride: maps.concurrencyOverride,
    lastWorkerConcurrency: maps.lastWorkerConcurrency.get(groupKey),
    activeCount,
    now,
  };
}

export function resolveActiveWindow(
  windows: Map<string, RateWindow>,
  groupKey: string,
  max: number,
  duration: number,
  now: number
): RateWindow | null {
  const window = windows.get(groupKey);
  if (!window) return null;
  if (
    now >= window.startedAt + window.duration ||
    window.max !== max ||
    window.duration !== duration
  ) {
    windows.delete(groupKey);
    return null;
  }
  return window;
}
