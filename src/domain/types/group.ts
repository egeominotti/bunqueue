/** Runtime status of a FIFO group. */
export const GroupStatus = {
  Waiting: 'waiting',
  Limited: 'limited',
  Maxed: 'maxed',
  Paused: 'paused',
} as const;

export type GroupStatus = (typeof GroupStatus)[keyof typeof GroupStatus];

/** Options for per-group concurrency overrides. */
export interface ConcurrencyOptions {
  ttlSeconds?: number;
}

/** Metadata configuration for a FIFO group. */
export interface GroupMetaOptions {
  concurrency?: number;
  limit?: { max: number; duration: number };
}

/** Summary entry returned by `Queue.getGroups()`. */
export interface GroupStatusEntry {
  id: string;
  status: GroupStatus;
}

/** Summary entry returned by `Queue.getGroupsByStatus()`. */
export interface GroupStatusCountEntry {
  id: string;
  count: number;
}

/** Per-status pending group counts returned by `Queue.getGroupsCountByStatus()`. */
export interface GroupsCountByStatus {
  limited: number;
  maxed: number;
  paused: number;
  waiting: number;
}

/** Options accepted by `Queue.obliterate()` and `Queue.obliterateAsync()`. */
export interface ObliterateOptions {
  count?: number;
  force?: boolean;
}

const VALID_GROUP_STATUSES = new Set<string>(Object.values(GroupStatus));

export function isGroupStatus(value: unknown): value is GroupStatus {
  return typeof value === 'string' && VALID_GROUP_STATUSES.has(value);
}

export function validateGroupStatus(value: unknown): string | null {
  return isGroupStatus(value)
    ? null
    : "status must be one of 'waiting', 'limited', 'maxed', or 'paused'";
}

export function assertGroupStatus(value: unknown): asserts value is GroupStatus {
  const error = validateGroupStatus(value);
  if (error) throw new Error(error);
}

export function validatePrioritiesList(value: unknown): string | null {
  if (value === undefined) return null;
  if (!Array.isArray(value)) return 'priorities must be an array of integers';
  for (const item of value) {
    if (typeof item !== 'number' || !Number.isSafeInteger(item)) {
      return 'priorities must contain only safe integers';
    }
  }
  return null;
}

/** Resolve Redis-style inclusive `[start, end]` indices against `total` items. */
export function resolveInclusiveRange(
  total: number,
  start = 0,
  end = -1
): { offset: number; limit: number } | null {
  if (total <= 0 || !Number.isFinite(start) || !Number.isFinite(end)) return null;
  let normalizedStart = Math.trunc(start);
  let normalizedEnd = Math.trunc(end);
  if (normalizedStart < 0) normalizedStart = Math.max(0, total + normalizedStart);
  if (normalizedEnd < 0) normalizedEnd = total + normalizedEnd;
  if (normalizedStart >= total || normalizedEnd < 0 || normalizedStart > normalizedEnd) {
    return null;
  }
  const clampedEnd = Math.min(total - 1, normalizedEnd);
  return { offset: normalizedStart, limit: clampedEnd - normalizedStart + 1 };
}

/** Slice an array using Redis-style inclusive `[start, end]` bounds. */
export function sliceInclusiveRange<T>(items: readonly T[], start = 0, end = -1): T[] {
  const range = resolveInclusiveRange(items.length, start, end);
  return range ? items.slice(range.offset, range.offset + range.limit) : [];
}

export interface GroupRateLimit {
  readonly max: number;
  readonly duration: number;
}

/** Broker-side non-blocking per-group batch threshold for `groupAffinity: true` pulls. */
export interface GroupBatchPullOptions {
  readonly minSize: number;
  readonly timeoutMs: number;
}

/** Worker-side defaults enforced authoritatively by the broker. */
export interface GroupPullOptions {
  readonly concurrency?: number;
  readonly limit?: GroupRateLimit;
  /** Internal batch affinity: undefined means any group; null means ungrouped only. */
  readonly affinity?: string | null;
  /** Broker-side non-blocking per-group batch threshold (active when `affinity` is undefined). */
  readonly batch?: GroupBatchPullOptions;
}

export interface GroupRateLimitOverride extends GroupRateLimit {}

export const MAX_GROUP_PRIORITY = 2_097_151;

/** Validate the canonical string form shared by every broker and persistence backend. */
export function validateGroupId(value: unknown, required = false): string | null {
  if (value === undefined) return required ? 'groupId is required' : null;
  if (typeof value !== 'string') return 'groupId must be a string';
  if (value.length === 0) return 'groupId must be a non-empty string';
  if (value.length > 256) return 'groupId must be at most 256 characters';
  if (value.includes('\0')) return 'groupId must not contain NUL characters';
  return null;
}

export function assertGroupId(value: unknown): asserts value is string {
  const error = validateGroupId(value, true);
  if (error) throw new Error(error);
}

export function assertOptionalGroupId(value: unknown): asserts value is string | undefined {
  const error = validateGroupId(value);
  if (error) throw new Error(error);
}

export function validateGroupPriority(value: unknown): string | null {
  if (value === undefined) return null;
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return 'group.priority must be a finite number';
  }
  if (!Number.isInteger(value)) return 'group.priority must be an integer';
  if (value < 0 || value > MAX_GROUP_PRIORITY) {
    return `group.priority must be between 0 and ${MAX_GROUP_PRIORITY}`;
  }
  return null;
}

export function assertGroupPriority(value: unknown): void {
  const error = validateGroupPriority(value);
  if (error) throw new Error(error);
}

/** Normalize BullMQ-compatible numeric IDs without accepting arbitrary coercion. */
export function normalizeGroupId(value: unknown): string {
  if (typeof value !== 'string' && typeof value !== 'number') {
    throw new Error('groupId must be a string or number');
  }
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new Error('numeric groupId must be a safe integer');
  }
  const groupId = String(value);
  assertGroupId(groupId);
  return groupId;
}

export function validatePositiveSafeInteger(value: unknown, name: string): string | null {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value <= 0) {
    return `${name} must be a positive safe integer`;
  }
  return null;
}

export function assertPositiveSafeInteger(value: unknown, name: string): asserts value is number {
  const error = validatePositiveSafeInteger(value, name);
  if (error) throw new Error(error);
}

export function validateGroupPullOptions(options: unknown): string | null {
  if (options === undefined) return null;
  if (!options || typeof options !== 'object' || Array.isArray(options)) {
    return 'group must be an object';
  }
  const group = options as Record<string, unknown>;
  if (
    group.affinity !== undefined &&
    group.affinity !== null &&
    typeof group.affinity !== 'string'
  ) {
    return 'group.affinity must be a string or null';
  }
  if (group.concurrency !== undefined) {
    const error = validatePositiveSafeInteger(group.concurrency, 'group.concurrency');
    if (error) return error;
  }
  if (group.limit !== undefined) {
    if (!group.limit || typeof group.limit !== 'object' || Array.isArray(group.limit)) {
      return 'group.limit must be an object';
    }
    const limit = group.limit as Record<string, unknown>;
    const maxError = validatePositiveSafeInteger(limit.max, 'group.limit.max');
    if (maxError) return maxError;
    const durationError = validatePositiveSafeInteger(limit.duration, 'group.limit.duration');
    if (durationError) return durationError;
  }
  if (group.batch !== undefined) {
    if (!group.batch || typeof group.batch !== 'object' || Array.isArray(group.batch)) {
      return 'group.batch must be an object';
    }
    const batch = group.batch as Record<string, unknown>;
    const minSizeError = validatePositiveSafeInteger(batch.minSize, 'group.batch.minSize');
    if (minSizeError) return minSizeError;
    if (
      typeof batch.timeoutMs !== 'number' ||
      !Number.isSafeInteger(batch.timeoutMs) ||
      batch.timeoutMs < 0
    ) {
      return 'group.batch.timeoutMs must be a non-negative safe integer';
    }
  }
  return null;
}

export function assertGroupPullOptions(options: unknown): asserts options is GroupPullOptions {
  const error = validateGroupPullOptions(options);
  if (error) throw new Error(error);
}

const MAX_CONCURRENCY_TTL_MS = Number.MAX_SAFE_INTEGER - 1e13;

export function validateConcurrencyTtlSeconds(value: unknown): string | null {
  if (value === undefined) return null;
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
    return 'ttlSeconds must be a positive finite number';
  }
  const ttlMs = Math.ceil(value * 1000);
  if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0 || ttlMs > MAX_CONCURRENCY_TTL_MS) {
    return 'ttlSeconds must be a positive finite number';
  }
  return null;
}

export function validateConcurrencyOptions(options: unknown): string | null {
  if (options === undefined) return null;
  if (!options || typeof options !== 'object' || Array.isArray(options)) {
    return 'concurrency options must be an object';
  }
  return validateConcurrencyTtlSeconds((options as Record<string, unknown>).ttlSeconds);
}

export function assertConcurrencyOptions(
  options: unknown
): asserts options is ConcurrencyOptions | undefined {
  const error = validateConcurrencyOptions(options);
  if (error) throw new Error(error);
}

export function resolveConcurrencyTtlMs(options?: ConcurrencyOptions): number | null {
  assertConcurrencyOptions(options);
  return options?.ttlSeconds === undefined ? null : Math.ceil(options.ttlSeconds * 1000);
}
