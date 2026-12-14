export function toFiniteNumber(value: unknown): number | undefined {
  if (value === undefined || value === null) return undefined;
  const number = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(number) ? number : undefined;
}

const FORBIDDEN_CONFIG_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

export function parseObliterateOptions(command: { force?: unknown; count?: unknown }): {
  opts?: { force?: boolean; count?: number };
  error?: string;
} {
  if (command.force !== undefined && typeof command.force !== 'boolean') {
    return { error: 'force must be a boolean' };
  }
  if (
    command.count !== undefined &&
    (typeof command.count !== 'number' || !Number.isFinite(command.count) || command.count < 0)
  ) {
    return { error: 'count must be a non-negative finite number' };
  }
  if (command.force === undefined && command.count === undefined) return {};
  return { opts: { force: command.force, count: command.count } };
}

export function sanitizeConfigNumbers<T extends Record<string, unknown>>(
  config: T,
  numericKeys: readonly string[]
): T {
  if (!config || typeof config !== 'object' || Array.isArray(config)) return {} as T;
  const numeric = new Set<string>(numericKeys);
  const output: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(config)) {
    if (FORBIDDEN_CONFIG_KEYS.has(key)) continue;
    if (!numeric.has(key)) {
      output[key] = value;
      continue;
    }
    if (value === null) {
      output[key] = null;
      continue;
    }
    const number = toFiniteNumber(value);
    if (number !== undefined) output[key] = number;
  }
  return output as T;
}
