/**
 * Shared redaction helper for the Cloud agent.
 *
 * Single recursive implementation used by events, periodic snapshots (jobs, DLQ,
 * crons, results), and remote commands so configured BUNQUEUE_CLOUD_REDACT_FIELDS
 * are stripped consistently everywhere data leaves the process.
 */

const MAX_REDACT_DEPTH = 32;

function redactRecursive(
  value: unknown,
  fieldSet: ReadonlySet<string>,
  depth: number,
  seen: WeakSet<object>
): unknown {
  if (!value || typeof value !== 'object') return value;
  if (depth >= MAX_REDACT_DEPTH || seen.has(value)) return value;
  seen.add(value);
  try {
    if (Array.isArray(value)) {
      return value.map((item) => redactRecursive(item, fieldSet, depth + 1, seen));
    }
    if (value instanceof Date || value instanceof Uint8Array || value instanceof RegExp) {
      return value;
    }
    const source = value as Record<string, unknown>;
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(source)) {
      if (fieldSet.has(key)) {
        out[key] = '[REDACTED]';
      } else {
        out[key] = redactRecursive(source[key], fieldSet, depth + 1, seen);
      }
    }
    return out;
  } finally {
    seen.delete(value);
  }
}

/** Recursively replace configured fields in objects/arrays with '[REDACTED]'. */
export function redactData(data: unknown, redactFields: readonly string[]): unknown {
  if (!data || typeof data !== 'object' || redactFields.length === 0) {
    return data;
  }
  const fieldSet = new Set(redactFields);
  return redactRecursive(data, fieldSet, 0, new WeakSet<object>());
}

/** Gate and redact a payload according to includeJobData + redactFields. */
export function filterCloudPayload(
  value: unknown,
  opts?: { readonly includeJobData?: boolean; readonly redactFields?: readonly string[] }
): unknown {
  if (opts?.includeJobData === false) return undefined;
  const fields = opts?.redactFields;
  if (!fields || fields.length === 0) return value;
  return redactData(value, fields);
}
