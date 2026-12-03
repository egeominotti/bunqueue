/** Pure payload/name decoding helpers for raw server job records. */

export type JobRaw = Record<string, unknown>;

export function readTopLevelName(raw: JobRaw): string | undefined {
  const name = raw.name;
  return name === undefined || name === null ? undefined : String(name);
}

/** Extract user payload, stripping legacy `data.name` envelopes when top-level `name` is absent. */
export function readJobData<T>(raw: JobRaw): T {
  const data = raw.data;
  if (readTopLevelName(raw) !== undefined) return data as T;
  if (data && typeof data === 'object' && !Array.isArray(data)) {
    const record = data as Record<string, unknown>;
    if (typeof record.name === 'string') {
      const { name: _legacyName, ...userData } = record;
      return userData as T;
    }
  }
  return data as T;
}

/** Extract job name with fallback to pre-name-field `data.name` envelopes. */
export function readJobName(raw: JobRaw): string | undefined {
  const modern = readTopLevelName(raw);
  if (modern !== undefined) return modern;
  const data = raw.data;
  if (data && typeof data === 'object' && !Array.isArray(data) && 'name' in data) {
    const name = (data as Record<string, unknown>).name;
    return typeof name === 'string' ? name : undefined;
  }
  return undefined;
}
