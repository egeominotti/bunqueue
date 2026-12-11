/**
 * BullMQ-compatible `KeepJobs` retention policy (`removeOnComplete` / `removeOnFail`).
 *
 * - `false` (or negative count without `age`): keep all finished jobs.
 * - `true`, `0`, or `{ count: 0 }`: remove the finished job immediately.
 * - `number` (`N > 0`): keep at most the newest `N` finished jobs per queue.
 * - `{ age?, count?, limit? }`: prune finished jobs older than `age` seconds
 *   (up to `limit`, default `1000`) and/or beyond the newest `count` jobs.
 */

export interface KeepJobs {
  readonly age?: number;
  readonly count?: number;
  readonly limit?: number;
}

export type KeepJobsPolicy = boolean | number | KeepJobs;

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value) as unknown;
  return proto === Object.prototype || proto === null;
}

function normalizeZero(value: number): number {
  return value === 0 ? 0 : value;
}

/** Validate a `removeOnComplete` / `removeOnFail` option value. Returns error message or null. */
export function validateKeepJobs(value: unknown, field: string, prefix = ''): string | null {
  if (value === undefined || value === null || typeof value === 'boolean') return null;
  if (typeof value === 'number') {
    if (Number.isSafeInteger(value) && value >= -1) return null;
    return `${prefix}${field} must be a boolean, integer >= -1, or { age?, count?, limit? } object`;
  }
  if (!isPlainRecord(value)) {
    return `${prefix}${field} must be a boolean, integer >= -1, or { age?, count?, limit? } object`;
  }
  if (value.age !== undefined) {
    if (typeof value.age !== 'number' || !Number.isFinite(value.age) || value.age < 0) {
      return `${prefix}${field}.age must be a non-negative finite number of seconds`;
    }
  }
  if (value.count !== undefined) {
    if (typeof value.count !== 'number' || !Number.isSafeInteger(value.count) || value.count < -1) {
      return `${prefix}${field}.count must be an integer >= -1`;
    }
  }
  if (value.limit !== undefined) {
    if (typeof value.limit !== 'number' || !Number.isSafeInteger(value.limit) || value.limit < 1) {
      return `${prefix}${field}.limit must be an integer >= 1`;
    }
  }
  return null;
}

/** Normalize a validated `KeepJobsPolicy` without mutating caller objects. */
export function normalizeKeepJobs(value: unknown): KeepJobsPolicy {
  if (value === undefined || value === null || value === false) return false;
  if (value === true) return true;
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value) || value < 0) return false;
    return normalizeZero(value);
  }
  if (!isPlainRecord(value)) return false;
  const age =
    typeof value.age === 'number' && Number.isFinite(value.age) && value.age >= 0
      ? normalizeZero(value.age)
      : undefined;
  const count =
    typeof value.count === 'number' && Number.isSafeInteger(value.count) && value.count >= -1
      ? normalizeZero(value.count)
      : undefined;
  const limit =
    typeof value.limit === 'number' && Number.isSafeInteger(value.limit) && value.limit >= 1
      ? value.limit
      : undefined;
  return {
    ...(age !== undefined && { age }),
    ...(count !== undefined && { count }),
    ...(limit !== undefined && { limit }),
  };
}

/** Validate and normalize an optional `KeepJobsPolicy`; returns `undefined` when omitted. */
export function resolveKeepJobsOption(
  value: unknown,
  field: string,
  prefix = ''
): KeepJobsPolicy | undefined {
  const err = validateKeepJobs(value, field, prefix);
  if (err) throw new Error(err);
  if (value === undefined) return undefined;
  return normalizeKeepJobs(value);
}

/** True when a policy is explicitly active (anything other than undefined / false). */
export function hasActiveKeepJobs(policy: KeepJobsPolicy | undefined): boolean {
  return policy !== undefined && policy !== false;
}

/** Build an aligned ACKB `removeOnCompletes` array when at least one item has an active policy. */
export function collectRemoveOnCompletes(
  items: ReadonlyArray<{ readonly removeOnComplete?: KeepJobsPolicy }>
): Array<KeepJobsPolicy | null> | undefined {
  let active = false;
  for (let i = 0; i < items.length; i++) {
    if (hasActiveKeepJobs(items[i].removeOnComplete)) {
      active = true;
      break;
    }
  }
  if (!active) return undefined;
  const out = new Array<KeepJobsPolicy | null>(items.length);
  for (let i = 0; i < items.length; i++) {
    const policy = items[i].removeOnComplete;
    out[i] = hasActiveKeepJobs(policy) ? policy! : null;
  }
  return out;
}
