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

export const DEFAULT_KEEP_JOBS_LIMIT = 1000;

export type ResolvedKeepJobs =
  | { readonly mode: 'keep-all' }
  | { readonly mode: 'remove-immediately' }
  | {
      readonly mode: 'prune';
      readonly ageSeconds?: number;
      readonly count?: number;
      readonly limit: number;
    };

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

/** True when a policy is explicitly active (anything other than undefined / false). */
export function hasActiveKeepJobs(policy: KeepJobsPolicy | undefined): boolean {
  return policy !== undefined && policy !== false;
}

/** Resolve one policy into its concrete execution mode (matching BullMQ Lua semantics). */
export function resolveKeepJobs(policy: KeepJobsPolicy | undefined): ResolvedKeepJobs {
  if (policy === undefined || policy === false) return { mode: 'keep-all' };
  if (policy === true) return { mode: 'remove-immediately' };
  if (typeof policy === 'number') {
    if (policy === 0) return { mode: 'remove-immediately' };
    if (policy < 0 || !Number.isSafeInteger(policy)) return { mode: 'keep-all' };
    return { mode: 'prune', count: policy, limit: DEFAULT_KEEP_JOBS_LIMIT };
  }
  if (policy.count === 0) return { mode: 'remove-immediately' };
  const hasAge = typeof policy.age === 'number' && Number.isFinite(policy.age) && policy.age >= 0;
  const hasCount =
    typeof policy.count === 'number' && Number.isSafeInteger(policy.count) && policy.count > 0;
  if (!hasAge && !hasCount) return { mode: 'keep-all' };
  const limit =
    typeof policy.limit === 'number' && Number.isSafeInteger(policy.limit) && policy.limit >= 1
      ? policy.limit
      : DEFAULT_KEEP_JOBS_LIMIT;
  return {
    mode: 'prune',
    ...(hasAge && { ageSeconds: policy.age }),
    ...(hasCount && { count: policy.count }),
    limit,
  };
}

/**
 * Resolve effective retention from job-level and worker-level policies.
 * A non-false job policy takes precedence; otherwise the worker policy applies
 * (preserving bunqueue's existing job-false + worker-true contract).
 */
export function resolveEffectiveKeepJobs(
  jobPolicy: KeepJobsPolicy | undefined,
  workerPolicy?: KeepJobsPolicy
): ResolvedKeepJobs {
  const effective = hasActiveKeepJobs(jobPolicy) ? jobPolicy : workerPolicy;
  return resolveKeepJobs(effective);
}

/** True when the effective policy deletes the finished job immediately. */
export function isImmediateKeepJobs(
  jobPolicy: KeepJobsPolicy | undefined,
  workerPolicy?: KeepJobsPolicy
): boolean {
  return resolveEffectiveKeepJobs(jobPolicy, workerPolicy).mode === 'remove-immediately';
}
