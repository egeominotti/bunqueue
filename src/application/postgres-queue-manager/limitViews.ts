import type { DlqConfig } from '../../domain/types/dlq';
import type { StallConfig } from '../../domain/types/stall';
import type { JobId } from '../../domain/types/job';
import type { normalizeJobInput } from '../../domain/job/options';
import {
  assertGroupPriority,
  assertOptionalGroupId,
  assertPositiveSafeInteger,
} from '../../domain/types/group';
import type {
  PostgresCompletionResult,
  PostgresQueueState,
  PostgresStoredJob,
} from '../../infrastructure/persistence/postgres';
import { validateRepeatJobInput } from '../repeatJobs';
import { replacePostgresQueueSnapshot } from './batchSnapshot';
import type { PostgresQueueSnapshot } from './snapshot';

export function normalizePostgresStallConfig(
  current: StallConfig,
  patch: Record<string, unknown>
): StallConfig {
  const next = { ...current };
  if (typeof patch.enabled === 'boolean') next.enabled = patch.enabled;
  if (Number.isFinite(patch.stallInterval)) {
    next.stallInterval = Math.max(0, Math.floor(patch.stallInterval as number));
  }
  if (Number.isFinite(patch.maxStalls)) {
    next.maxStalls = Math.max(0, Math.floor(patch.maxStalls as number));
  }
  if (Number.isFinite(patch.gracePeriod)) {
    next.gracePeriod = Math.max(0, Math.floor(patch.gracePeriod as number));
  }
  return next;
}

export function normalizePostgresDlqConfig(
  current: DlqConfig,
  patch: Record<string, unknown>
): DlqConfig {
  const next = { ...current };
  if (typeof patch.autoRetry === 'boolean') next.autoRetry = patch.autoRetry;
  if (Number.isFinite(patch.autoRetryInterval)) {
    next.autoRetryInterval = Math.max(0, Math.floor(patch.autoRetryInterval as number));
  }
  if (Number.isFinite(patch.maxAutoRetries)) {
    next.maxAutoRetries = Math.max(0, Math.floor(patch.maxAutoRetries as number));
  }
  if (patch.maxAge === null) next.maxAge = null;
  else if (Number.isFinite(patch.maxAge)) {
    next.maxAge = Math.max(0, Math.floor(patch.maxAge as number));
  }
  if (Number.isFinite(patch.maxEntries)) {
    next.maxEntries = Math.max(1, Math.floor(patch.maxEntries as number));
  }
  return next;
}

export function validatePostgresPushInput(input: ReturnType<typeof normalizeJobInput>): void {
  assertOptionalGroupId(input.groupId);
  if (input.groupId !== undefined) assertGroupPriority(input.priority);
  if (input.groupMaxSize !== undefined) {
    assertPositiveSafeInteger(input.groupMaxSize, 'group.maxSize');
  }
  validateRepeatJobInput(input);
}

function activeRateLimit(state: PostgresQueueState | null, now: number): number | null {
  if (state?.rateLimit === null || state?.rateLimit === undefined) return null;
  if (state.rateExpiresAt !== null && state.rateExpiresAt <= now) return null;
  return state.rateLimit;
}

function activeConcurrencyLimit(state: PostgresQueueState | null, now: number): number | null {
  if (state?.concurrencyLimit === null || state?.concurrencyLimit === undefined) return null;
  if (state.concurrencyExpiresAt !== null && state.concurrencyExpiresAt <= now) return null;
  return state.concurrencyLimit;
}

export function resolvePostgresQueueLimits(
  state: PostgresQueueState | null,
  now = Date.now()
): { rateLimit: number | null; concurrencyLimit: number | null } {
  return {
    rateLimit: activeRateLimit(state, now),
    concurrencyLimit: activeConcurrencyLimit(state, now),
  };
}

export function resolvePostgresQueueLimitStatus(
  state: PostgresQueueState | null,
  active: number,
  now = Date.now()
) {
  const concurrencyLimit = activeConcurrencyLimit(state, now);
  const duration = state?.rateDurationMs ?? 1000;
  const rateMax = activeRateLimit(state, now);
  const rateLimit = rateMax !== null ? { max: rateMax, duration } : null;
  const rateLimitTtl =
    rateLimit && state?.rateWindowStartedAt
      ? Math.min(duration, Math.max(0, state.rateWindowStartedAt + duration - now))
      : 0;
  return {
    rateLimit,
    rateLimitTtl,
    concurrencyLimit,
    maxed: concurrencyLimit !== null && active >= concurrencyLimit,
  };
}

export function computePostgresPullWaitMs(
  remaining: number,
  pollIntervalMs: number,
  state: PostgresQueueState | null,
  now = Date.now(),
  wakeDelayMs: number | null = null
): number {
  let wait = Math.min(remaining, pollIntervalMs);
  if (wakeDelayMs !== null && wakeDelayMs > 0) {
    wait = Math.min(wait, Math.max(1, wakeDelayMs));
  }
  const expiresAt = state?.concurrencyExpiresAt ?? null;
  if (expiresAt !== null && expiresAt > now) {
    wait = Math.min(wait, Math.max(1, expiresAt - now));
  }
  return wait;
}

interface PostgresConcurrencyWakeStore {
  scheduleQueueWake(queue: string, key: string, ttlMs: number | null): void;
  cancelQueueWake(key: string): void;
  wakeQueue(queue: string): void;
}

/** Keep a broker's local global-concurrency wake timer aligned with refreshed/booted PG state. */
export function syncPostgresGlobalConcurrencyWake(
  store: PostgresConcurrencyWakeStore,
  queue: string,
  prev: PostgresQueueState | null,
  next: PostgresQueueState | null
): void {
  const key = `pg-global:${queue}`;
  const prevLimit = prev?.concurrencyLimit ?? null;
  const nextLimit = next?.concurrencyLimit ?? null;
  const prevExpiresAt = prev?.concurrencyExpiresAt ?? null;
  const nextExpiresAt = next?.concurrencyExpiresAt ?? null;
  if (nextLimit !== null && nextExpiresAt !== null) {
    const ttlMs = next?.concurrencyTtlMs ?? nextExpiresAt - Date.now();
    if (ttlMs > 0) {
      store.scheduleQueueWake(queue, key, ttlMs);
    } else {
      store.cancelQueueWake(key);
      store.wakeQueue(queue);
    }
  } else {
    store.cancelQueueWake(key);
  }
  if (prevLimit !== nextLimit || prevExpiresAt !== nextExpiresAt) {
    store.wakeQueue(queue);
  }
}

/** Install a full queue read model (or remove an absent queue) and sync wake timers. */
export function applyPostgresQueueRefresh(input: {
  snapshot: PostgresQueueSnapshot;
  activeTokens: Map<JobId, string>;
  store: PostgresConcurrencyWakeStore & { cancelQueueWakes(queue: string): void };
  queue: string;
  exists: boolean;
  rows: readonly PostgresStoredJob[];
  state: PostgresQueueState;
  results: readonly PostgresCompletionResult[];
  keep: (id: JobId) => boolean;
  onDetachClient: (id: JobId) => void;
  onForgetToken: (id: JobId) => void;
  completedCount: number;
}): void {
  const prev = input.snapshot.queueState(input.queue);
  if (input.exists) {
    replacePostgresQueueSnapshot(
      input.snapshot,
      input.activeTokens,
      input.queue,
      input.rows,
      input.state,
      input.results,
      input.keep,
      input.onDetachClient,
      input.completedCount,
      input.onForgetToken
    );
    syncPostgresGlobalConcurrencyWake(input.store, input.queue, prev, input.state);
    return;
  }
  input.store.cancelQueueWakes(input.queue);
  for (const id of input.snapshot.removeQueue(input.queue, input.keep)) input.onForgetToken(id);
}
