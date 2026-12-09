/**
 * Stateless pull predicates (`minWaitMs`, `minWaiting`, and `tags`) shared across the
 * domain, TCP/HTTP handlers, embedded/SQLite/PostgreSQL queue managers, and TS client.
 */

export const MAX_PULL_FILTER_TAGS = 64;
export const MAX_PULL_FILTER_TAG_LENGTH = 256;

export interface PullFilterOptions {
  /** Only claim ready jobs whose `runAt <= now - minWaitMs` (ms, non-negative safe integer). */
  readonly minWaitMs?: number;
  /** Only claim when ready non-expired queue depth is at least `minWaiting` (non-negative safe integer). */
  readonly minWaiting?: number;
  /** Only claim jobs carrying every specified tag (`job.tags @> tags`, non-empty strings). */
  readonly tags?: readonly string[];
}

export function hasPullFilter(options?: PullFilterOptions): boolean {
  return (
    (options?.minWaitMs ?? 0) > 0 ||
    (options?.minWaiting ?? 0) > 0 ||
    (options?.tags?.length ?? 0) > 0
  );
}

export function normalizePullFilterTags(tags?: readonly string[]): string[] | undefined {
  if (!tags || tags.length === 0) return undefined;
  const deduped: string[] = [];
  for (const tag of tags) {
    if (!deduped.includes(tag)) deduped.push(tag);
  }
  return deduped.length > 0 ? deduped : undefined;
}

export function normalizePullFilter(options?: PullFilterOptions): PullFilterOptions | undefined {
  if (!options) return undefined;
  const minWaitMs = options.minWaitMs ?? 0;
  const minWaiting = options.minWaiting ?? 0;
  const tags = normalizePullFilterTags(options.tags);
  if (minWaitMs === 0 && minWaiting === 0 && !tags) return undefined;
  return {
    ...(minWaitMs > 0 ? { minWaitMs } : {}),
    ...(minWaiting > 0 ? { minWaiting } : {}),
    ...(tags ? { tags } : {}),
  };
}

export function jobMatchesPullTags(
  job: { readonly tags: readonly string[] },
  tags?: readonly string[]
): boolean {
  if (!tags || tags.length === 0) return true;
  if (job.tags.length === 0) return false;
  for (const required of tags) {
    if (!job.tags.includes(required)) return false;
  }
  return true;
}

export function validatePullFilterField(
  value: unknown,
  name: 'minWaitMs' | 'minWaiting'
): string | null {
  if (value === undefined) return null;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    return `${name} must be a non-negative safe integer`;
  }
  return null;
}

export function validatePullFilterTags(value: unknown): string | null {
  if (value === undefined) return null;
  if (!Array.isArray(value)) return 'tags must be an array of non-empty strings';
  if (value.length > MAX_PULL_FILTER_TAGS) {
    return `tags must contain at most ${MAX_PULL_FILTER_TAGS} entries`;
  }
  for (let i = 0; i < value.length; i++) {
    const tag = value[i];
    if (typeof tag !== 'string') return `tags[${i}] must be a non-empty string`;
    if (tag.length === 0 || tag.length > MAX_PULL_FILTER_TAG_LENGTH) {
      return `tags[${i}] must be 1..${MAX_PULL_FILTER_TAG_LENGTH} characters`;
    }
    if (tag.includes('\0')) return `tags[${i}] must not contain NUL characters`;
  }
  return null;
}

export function assertPullFilterField(
  value: unknown,
  name: 'minWaitMs' | 'minWaiting',
  prefix = ''
): number {
  if (value === undefined) return 0;
  if (typeof value !== 'number') {
    throw new TypeError(`${prefix}${name} must be a non-negative safe integer`);
  }
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${prefix}${name} must be a non-negative safe integer`);
  }
  return value;
}

export function assertPullFilterTags(value: unknown, prefix = ''): string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) {
    throw new TypeError(`${prefix}tags must be an array of non-empty strings`);
  }
  if (value.length > MAX_PULL_FILTER_TAGS) {
    throw new RangeError(`${prefix}tags must contain at most ${MAX_PULL_FILTER_TAGS} entries`);
  }
  for (let i = 0; i < value.length; i++) {
    const tag = value[i];
    if (typeof tag !== 'string') {
      throw new TypeError(`${prefix}tags[${i}] must be a non-empty string`);
    }
    if (tag.length === 0 || tag.length > MAX_PULL_FILTER_TAG_LENGTH) {
      throw new RangeError(
        `${prefix}tags[${i}] must be 1..${MAX_PULL_FILTER_TAG_LENGTH} characters`
      );
    }
    if (tag.includes('\0')) {
      throw new RangeError(`${prefix}tags[${i}] must not contain NUL characters`);
    }
  }
  return normalizePullFilterTags(value);
}

export function validatePullFilterOptions(options: unknown): string | null {
  if (options === undefined) return null;
  if (!options || typeof options !== 'object' || Array.isArray(options)) {
    return 'pullFilter must be an object';
  }
  const filter = options as Record<string, unknown>;
  return (
    validatePullFilterField(filter.minWaitMs, 'minWaitMs') ??
    validatePullFilterField(filter.minWaiting, 'minWaiting') ??
    validatePullFilterTags(filter.tags)
  );
}

export function assertPullFilterOptions(
  options: unknown,
  prefix = ''
): asserts options is PullFilterOptions | undefined {
  if (options === undefined) return;
  if (!options || typeof options !== 'object' || Array.isArray(options)) {
    throw new TypeError(`${prefix}pullFilter must be an object`);
  }
  const filter = options as Record<string, unknown>;
  assertPullFilterField(filter.minWaitMs, 'minWaitMs', prefix);
  assertPullFilterField(filter.minWaiting, 'minWaiting', prefix);
  assertPullFilterTags(filter.tags, prefix);
}
