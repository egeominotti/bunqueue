/** Pure payload/name/option decoding helpers for raw server job records. */

import { normalizeKeepJobs } from './keep-jobs.js';
import type { BackoffOptions, JobOptions } from './types.js';

export type JobRaw = Record<string, unknown>;

export const readOptionalNumber = (value: unknown): number | null =>
  value === undefined || value === null ? null : Number(value);

export const readOptionalString = (value: unknown): string | null =>
  value === undefined || value === null ? null : String(value);

/** Read per-job rate-limit weight when > 1; returns undefined for default weight 1. */
export function readJobWeight(raw: JobRaw): number | undefined {
  const weight = raw.weight;
  return typeof weight === 'number' && Number.isSafeInteger(weight) && weight > 1
    ? weight
    : undefined;
}

function parseBackoffObject(value: unknown): BackoffOptions | undefined {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
  const { type, delay, maxDelay, jitter } = value as Record<string, unknown>;
  if (typeof type !== 'string' || type.length === 0) return undefined;
  return {
    type,
    ...(typeof delay === 'number' && Number.isFinite(delay) ? { delay } : {}),
    ...(typeof maxDelay === 'number' && Number.isFinite(maxDelay) ? { maxDelay } : {}),
    ...(typeof jitter === 'number' && Number.isFinite(jitter) && jitter >= 0 && jitter <= 1
      ? { jitter: jitter === 0 ? 0 : jitter }
      : {}),
  };
}

function readJobBackoff(raw: JobRaw): JobOptions['backoff'] {
  const fromConfig = parseBackoffObject(raw.backoffConfig);
  if (fromConfig !== undefined) return fromConfig;
  const rawBackoff = raw.backoff;
  if (typeof rawBackoff === 'number' && Number.isFinite(rawBackoff)) return rawBackoff;
  return parseBackoffObject(rawBackoff);
}

/** Build effective JobOptions view from a raw job record (includes `weight` when > 1). */
export function readJobOpts(raw: JobRaw): JobOptions {
  const opts: JobOptions = {};
  if (raw.priority !== undefined) opts.priority = Number(raw.priority);
  if (raw.maxAttempts !== undefined) opts.attempts = Number(raw.maxAttempts);
  const backoff = readJobBackoff(raw);
  if (backoff !== undefined) opts.backoff = backoff;
  if (raw.customId !== undefined && raw.customId !== null) opts.jobId = String(raw.customId);
  if (raw.groupId !== undefined && raw.groupId !== null) opts.groupId = String(raw.groupId);
  const weight = readJobWeight(raw);
  if (weight !== undefined) opts.weight = weight;
  if (raw.removeOnComplete !== undefined) {
    opts.removeOnComplete = normalizeKeepJobs(raw.removeOnComplete);
  }
  if (raw.removeOnFail !== undefined) {
    opts.removeOnFail = normalizeKeepJobs(raw.removeOnFail);
  }
  return opts;
}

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
