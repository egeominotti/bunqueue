import {
  assertPositiveSafeInteger,
  type GroupPullOptions,
  type GroupRateLimitOverride,
  type GroupStatus,
} from '../types/group';
import {
  buildGroupStatusSnapshot,
  classifyGroupStatusSnapshot,
  clearGroupMapsForQueue,
  collectGroupIdsByQueue,
  collectQueueNamesFromGroupMaps,
  hasLiveGroupControlState,
  pruneExpiredGroupEntries,
  resolveActiveWindow,
  type GroupConcurrencyEntry,
  type GroupLimitStatus,
  type GroupStatusSnapshot,
  type RateWindow,
} from './groupLimiterStatus';

export type { GroupLimitStatus } from './groupLimiterStatus';

function key(queue: string, groupId: string): string {
  return `${queue}\0${groupId}`;
}

/** Stored group overrides and broker-authoritative runtime rate windows. */
export class GroupLimiterManager {
  private readonly rateOverrides = new Map<string, GroupRateLimitOverride>();
  private readonly concurrencyOverrides = new Map<string, GroupConcurrencyEntry>();
  private readonly lastWorkerConcurrency = new Map<string, number>();
  private readonly windows = new Map<string, RateWindow>();
  private readonly manualRateLimits = new Map<string, number>();
  private readonly paused = new Set<string>();

  status(
    queue: string,
    groupId: string,
    defaults: GroupPullOptions | undefined,
    active: number,
    now = Date.now(),
    cost = 1
  ): GroupLimitStatus {
    const groupKey = key(queue, groupId);
    if (defaults?.concurrency !== undefined) {
      this.lastWorkerConcurrency.set(groupKey, defaults.concurrency);
    }
    if (this.paused.has(groupKey)) return { eligible: false, retryAt: null };
    const manualUntil = this.manualRateLimits.get(groupKey);
    if (manualUntil !== undefined) {
      if (now < manualUntil) return { eligible: false, retryAt: manualUntil };
      this.manualRateLimits.delete(groupKey);
    }
    if (defaults?.concurrency !== undefined) {
      const override = this.activeConcurrencyOverride(groupKey, now);
      const concurrency = override?.limit ?? defaults.concurrency;
      if (active >= concurrency) {
        const retryAt =
          override && override.expiresAt !== null && active < defaults.concurrency
            ? override.expiresAt
            : null;
        return { eligible: false, retryAt };
      }
    }

    if (!defaults?.limit) return { eligible: true, retryAt: null };
    const limit = this.rateOverrides.get(groupKey) ?? defaults.limit;
    if (limit.max <= 0) return { eligible: false, retryAt: null };
    const window = resolveActiveWindow(this.windows, groupKey, limit.max, limit.duration, now);
    const needed = cost > 1 ? cost : 1;
    const used = window?.count ?? 0;
    const fits = needed <= limit.max ? used + needed <= limit.max : used === 0;
    if (!fits && window) {
      return { eligible: false, retryAt: window.startedAt + window.duration };
    }
    return { eligible: true, retryAt: null };
  }

  acquire(
    queue: string,
    groupId: string,
    defaults: GroupPullOptions | undefined,
    active: number,
    now = Date.now(),
    cost = 1
  ): boolean {
    const status = this.status(queue, groupId, defaults, active, now, cost);
    if (!status.eligible) return false;
    if (!defaults?.limit) return true;

    const groupKey = key(queue, groupId);
    const limit = this.rateOverrides.get(groupKey) ?? defaults.limit;
    let window = resolveActiveWindow(this.windows, groupKey, limit.max, limit.duration, now);
    if (!window) {
      window = { max: limit.max, duration: limit.duration, startedAt: now, count: 0 };
      this.windows.set(groupKey, window);
    }
    window.count += cost > 1 ? cost : 1;
    return true;
  }

  setRateLimit(queue: string, groupId: string, max: number, duration: number): void {
    assertPositiveSafeInteger(max, 'max');
    assertPositiveSafeInteger(duration, 'duration');
    const groupKey = key(queue, groupId);
    this.rateOverrides.set(groupKey, { max, duration });
    this.windows.delete(groupKey);
  }

  getRateLimit(queue: string, groupId: string): GroupRateLimitOverride | null {
    return this.rateOverrides.get(key(queue, groupId)) ?? null;
  }

  removeRateLimit(queue: string, groupId: string): number {
    const groupKey = key(queue, groupId);
    this.windows.delete(groupKey);
    return this.rateOverrides.delete(groupKey) ? 1 : 0;
  }

  getRateLimitTtl(queue: string, groupId: string, maxJobs?: number, now = Date.now()): number {
    const groupKey = key(queue, groupId);
    const manualUntil = this.manualRateLimits.get(groupKey);
    if (manualUntil !== undefined) {
      if (now < manualUntil) return manualUntil - now;
      this.manualRateLimits.delete(groupKey);
    }
    const window = this.windows.get(groupKey);
    if (!window) return -2;
    if (now >= window.startedAt + window.duration) {
      this.windows.delete(groupKey);
      return -2;
    }
    if (maxJobs !== undefined && window.count < maxJobs) return 0;
    return window.startedAt + window.duration - now;
  }

  setConcurrency(
    queue: string,
    groupId: string,
    concurrency: number,
    expiresAt: number | null = null
  ): void {
    assertPositiveSafeInteger(concurrency, 'concurrency');
    if (expiresAt !== null && (!Number.isFinite(expiresAt) || expiresAt < 0)) {
      throw new Error('concurrency expiresAt must be a finite timestamp');
    }
    this.concurrencyOverrides.set(key(queue, groupId), { limit: concurrency, expiresAt });
  }

  getConcurrency(queue: string, groupId: string, now = Date.now()): number | null {
    return this.activeConcurrencyOverride(key(queue, groupId), now)?.limit ?? null;
  }

  getConcurrencyExpiresAt(queue: string, groupId: string, now = Date.now()): number | null {
    return this.activeConcurrencyOverride(key(queue, groupId), now)?.expiresAt ?? null;
  }

  expireConcurrencyIfNeeded(queue: string, groupId: string, now = Date.now()): boolean {
    const groupKey = key(queue, groupId);
    const entry = this.concurrencyOverrides.get(groupKey);
    if (entry && entry.expiresAt !== null && now >= entry.expiresAt) {
      this.concurrencyOverrides.delete(groupKey);
      return true;
    }
    return false;
  }

  removeConcurrency(queue: string, groupId: string, now = Date.now()): number {
    const groupKey = key(queue, groupId);
    const active = this.activeConcurrencyOverride(groupKey, now) !== undefined;
    this.concurrencyOverrides.delete(groupKey);
    return active ? 1 : 0;
  }

  pause(queue: string, groupId: string): boolean {
    const groupKey = key(queue, groupId);
    if (this.paused.has(groupKey)) return false;
    this.paused.add(groupKey);
    return true;
  }

  resume(queue: string, groupId: string): boolean {
    return this.paused.delete(key(queue, groupId));
  }

  isPaused(queue: string, groupId: string): boolean {
    return this.paused.has(key(queue, groupId));
  }

  rateLimit(queue: string, groupId: string, duration: number, now = Date.now()): void {
    assertPositiveSafeInteger(duration, 'duration');
    this.manualRateLimits.set(key(queue, groupId), now + duration);
  }

  classifyStatus(
    queue: string,
    groupId: string,
    activeCount: number,
    now = Date.now()
  ): GroupStatus {
    return classifyGroupStatusSnapshot(this.snapshotFor(queue, groupId, activeCount, now));
  }

  hasAnyState(queue: string, groupId: string, now = Date.now()): boolean {
    return hasLiveGroupControlState(this.snapshotFor(queue, groupId, 0, now));
  }

  clearGroup(queue: string, groupId: string): void {
    const groupKey = key(queue, groupId);
    this.rateOverrides.delete(groupKey);
    this.concurrencyOverrides.delete(groupKey);
    this.lastWorkerConcurrency.delete(groupKey);
    this.windows.delete(groupKey);
    this.manualRateLimits.delete(groupKey);
    this.paused.delete(groupKey);
  }

  getGroupIdsForQueue(queue: string): string[] {
    return collectGroupIdsByQueue(
      queue,
      [
        this.rateOverrides,
        this.concurrencyOverrides,
        this.lastWorkerConcurrency,
        this.windows,
        this.manualRateLimits,
      ],
      this.paused
    );
  }

  getQueueNames(now = Date.now()): string[] {
    this.pruneExpiredWindows(now);
    return collectQueueNamesFromGroupMaps(
      [this.rateOverrides, this.concurrencyOverrides, this.windows, this.manualRateLimits],
      this.paused
    );
  }

  clearQueue(queue: string): void {
    clearGroupMapsForQueue(
      queue,
      [
        this.rateOverrides,
        this.concurrencyOverrides,
        this.lastWorkerConcurrency,
        this.windows,
        this.manualRateLimits,
      ],
      this.paused
    );
  }

  clear(): void {
    this.rateOverrides.clear();
    this.concurrencyOverrides.clear();
    this.lastWorkerConcurrency.clear();
    this.windows.clear();
    this.manualRateLimits.clear();
    this.paused.clear();
  }

  pruneExpiredWindows(now = Date.now()): void {
    pruneExpiredGroupEntries(this.windows, this.manualRateLimits, this.concurrencyOverrides, now);
  }

  private snapshotFor(
    queue: string,
    groupId: string,
    activeCount: number,
    now: number
  ): GroupStatusSnapshot {
    const groupKey = key(queue, groupId);
    return buildGroupStatusSnapshot(groupKey, activeCount, now, {
      paused: this.paused,
      manualRateLimits: this.manualRateLimits,
      windows: this.windows,
      rateOverrides: this.rateOverrides,
      concurrencyOverride: this.activeConcurrencyOverride(groupKey, now),
      lastWorkerConcurrency: this.lastWorkerConcurrency,
    });
  }

  private activeConcurrencyOverride(
    groupKey: string,
    now: number
  ): GroupConcurrencyEntry | undefined {
    const entry = this.concurrencyOverrides.get(groupKey);
    if (!entry) return undefined;
    if (entry.expiresAt !== null && now >= entry.expiresAt) {
      this.concurrencyOverrides.delete(groupKey);
      return undefined;
    }
    return entry;
  }
}
