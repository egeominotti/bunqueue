/**
 * Stateless pull predicates (`minWaitMs` and `minWaiting`) shared across the
 * domain, TCP/HTTP handlers, embedded/SQLite/PostgreSQL queue managers, and TS client.
 */

export interface PullFilterOptions {
  /** Only claim ready jobs whose `runAt <= now - minWaitMs` (ms, non-negative safe integer). */
  readonly minWaitMs?: number;
  /** Only claim when ready non-expired queue depth is at least `minWaiting` (non-negative safe integer). */
  readonly minWaiting?: number;
}

export function hasPullFilter(options?: PullFilterOptions): boolean {
  return (options?.minWaitMs ?? 0) > 0 || (options?.minWaiting ?? 0) > 0;
}

export function normalizePullFilter(options?: PullFilterOptions): PullFilterOptions | undefined {
  if (!options) return undefined;
  const minWaitMs = options.minWaitMs ?? 0;
  const minWaiting = options.minWaiting ?? 0;
  if (minWaitMs === 0 && minWaiting === 0) return undefined;
  return {
    ...(minWaitMs > 0 ? { minWaitMs } : {}),
    ...(minWaiting > 0 ? { minWaiting } : {}),
  };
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

export function validatePullFilterOptions(options: unknown): string | null {
  if (options === undefined) return null;
  if (!options || typeof options !== 'object' || Array.isArray(options)) {
    return 'pullFilter must be an object';
  }
  const filter = options as Record<string, unknown>;
  return (
    validatePullFilterField(filter.minWaitMs, 'minWaitMs') ??
    validatePullFilterField(filter.minWaiting, 'minWaiting')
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
}
