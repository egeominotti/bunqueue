/**
 * Job Parser
 * Parses job data from TCP responses
 */

import { parseJitter, parseMaxDelay } from '../../domain/job/create';
import type { BackoffConfig, Job as InternalJob } from '../../domain/types/job';
import { jobId, normalizeLegacyJobPayload } from '../../domain/types/job';
import { normalizeKeepJobs } from '../../domain/types/jobs/retention';

/**
 * Read the object-form backoff (`{ type, delay, maxDelay? }`) the server
 * serializes with every pulled job. Numeric-backoff jobs carry `null`, and a
 * missing field or anything that is not a well-formed config also yields
 * `null`, leaving the numeric `backoff` authoritative. An unusable `maxDelay` is
 * dropped, exactly as job creation does, so the default cap applies instead.
 */
function parseBackoffConfig(value: unknown): BackoffConfig | null {
  if (typeof value !== 'object' || value === null) return null;
  const { type, delay, maxDelay, jitter } = value as Record<string, unknown>;
  if (typeof type !== 'string' || type.trim().length === 0) return null;
  if (typeof delay !== 'number' || !Number.isFinite(delay)) return null;
  const cap = parseMaxDelay(maxDelay);
  const parsedJitter = parseJitter(jitter);
  return {
    type,
    delay,
    ...(cap !== undefined && { maxDelay: cap }),
    ...(parsedJitter !== undefined && { jitter: parsedJitter }),
  };
}

/**
 * Parse job from TCP response data
 */
export function parseJobFromResponse(
  jobData: Record<string, unknown>,
  queueName: string,
  now: number = Date.now()
): InternalJob {
  const payload = normalizeLegacyJobPayload({ name: jobData.name, data: jobData.data });
  return {
    id: jobId(jobData.id as string),
    queue: queueName,
    name: payload.name,
    data: payload.data,
    priority: (jobData.priority as number | undefined) ?? 0,
    createdAt: (jobData.createdAt as number | undefined) ?? now,
    runAt: (jobData.runAt as number | undefined) ?? now,
    startedAt: (jobData.startedAt as number | undefined) ?? now,
    completedAt: null,
    attempts: (jobData.attempts as number | undefined) ?? 0,
    maxAttempts: (jobData.maxAttempts as number | undefined) ?? 3,
    backoff: (jobData.backoff as number | undefined) ?? 1000,
    backoffConfig: parseBackoffConfig(jobData.backoffConfig),
    ttl: (jobData.ttl as number | undefined) ?? null,
    timeout: (jobData.timeout as number | undefined) ?? null,
    uniqueKey: (jobData.uniqueKey as string | undefined) ?? null,
    customId: (jobData.customId as string | undefined) ?? null,
    progress: (jobData.progress as number | undefined) ?? 0,
    progressMessage: (jobData.progressMessage as string | undefined) ?? null,
    dependsOn: Array.isArray(jobData.dependsOn) ? (jobData.dependsOn as string[]) : [],
    parentId: (jobData.parentId as string | undefined) ?? null,
    childrenIds: Array.isArray(jobData.childrenIds) ? (jobData.childrenIds as string[]) : [],
    childrenCompleted: (jobData.childrenCompleted as number | undefined) ?? 0,
    tags: Array.isArray(jobData.tags) ? (jobData.tags as string[]) : [],
    groupId: (jobData.groupId as string | undefined) ?? null,
    lifo: false,
    removeOnComplete: normalizeKeepJobs(jobData.removeOnComplete),
    removeOnFail: normalizeKeepJobs(jobData.removeOnFail),
    stallCount: 0,
    stallTimeout: null,
    lastHeartbeat: now,
    repeat: null,
    ...(typeof jobData.weight === 'number' &&
      Number.isSafeInteger(jobData.weight) &&
      jobData.weight > 1 && { weight: jobData.weight }),
    ...(typeof jobData.processedBy === 'string' &&
      jobData.processedBy.length > 0 && { processedBy: jobData.processedBy }),
  } as InternalJob;
}
