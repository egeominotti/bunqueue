/**
 * Queue Count Operations
 * getJobCounts, getWaitingCount, getDelayedCount, etc.
 */

import { getSharedManager } from '../../manager';
import type { TcpConnectionPool } from '../../tcpPool';
import { pausedView } from '../../../shared/pausedView';

interface CountsContext {
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
}

export interface JobCounts {
  waiting: number;
  prioritized: number;
  active: number;
  completed: number;
  failed: number;
  delayed: number;
  paused: number;
  'waiting-children': number;
}

export type JobCountType = keyof JobCounts | 'wait';

const ALL_JOB_COUNT_TYPES: ReadonlyArray<keyof JobCounts> = [
  'active',
  'completed',
  'delayed',
  'failed',
  'paused',
  'prioritized',
  'waiting',
  'waiting-children',
];

function sanitizeCountTypes(types: readonly JobCountType[]): Array<keyof JobCounts> {
  if (types.length === 0) return [...ALL_JOB_COUNT_TYPES];
  const result: Array<keyof JobCounts> = [];
  const seen = new Set<keyof JobCounts>();
  for (const raw of types) {
    const mapped: keyof JobCounts = raw === 'wait' ? 'waiting' : raw;
    if (!seen.has(mapped)) {
      seen.add(mapped);
      result.push(mapped);
    }
    if (mapped === 'waiting' && !seen.has('paused')) {
      seen.add('paused');
      result.push('paused');
    }
  }
  return result;
}

function pickJobCounts(counts: JobCounts, types: readonly JobCountType[]): Record<string, number> {
  const result: Record<string, number> = {};
  for (const type of sanitizeCountTypes(types)) {
    result[type] = counts[type] ?? 0;
  }
  return result;
}

/**
 * Get job counts.
 * Embedded mode returns synchronously. TCP mode delegates to the async path so
 * callers receive the REAL server-side counts (awaitable Promise) instead of
 * hardcoded zeros — defect: getjobcounts-tcp-zero.
 */
export function getJobCounts(ctx: CountsContext): JobCounts | Promise<JobCounts>;
export function getJobCounts(
  ctx: CountsContext,
  ...types: JobCountType[]
): Record<string, number> | Promise<Record<string, number>>;
export function getJobCounts(
  ctx: CountsContext,
  ...types: JobCountType[]
): JobCounts | Record<string, number> | Promise<JobCounts | Record<string, number>> {
  if (!ctx.embedded) {
    return types.length > 0 ? getJobCountsAsync(ctx, ...types) : getJobCountsAsync(ctx);
  }

  const manager = getSharedManager();
  // Use queue-specific counts
  const counts = manager.getQueueJobCounts(ctx.name);
  const isPaused = manager.isPaused(ctx.name);
  // When paused, ready jobs (waiting + prioritized) are reported under `paused` —
  // not in their own buckets, which would double-count (#92, BullMQ semantics).
  const pv = pausedView(counts.waiting, counts.prioritized, isPaused);
  const all: JobCounts = {
    waiting: pv.waiting,
    prioritized: pv.prioritized,
    active: counts.active,
    completed: counts.completed,
    failed: counts.failed,
    delayed: counts.delayed,
    paused: pv.paused,
    'waiting-children': counts['waiting-children'],
  };
  return types.length > 0 ? pickJobCounts(all, types) : all;
}

/** Get job counts (async, works with TCP) */
export function getJobCountsAsync(ctx: CountsContext): Promise<JobCounts>;
export function getJobCountsAsync(
  ctx: CountsContext,
  ...types: JobCountType[]
): Promise<Record<string, number>>;
export async function getJobCountsAsync(
  ctx: CountsContext,
  ...types: JobCountType[]
): Promise<JobCounts | Record<string, number>> {
  if (ctx.embedded) {
    return types.length > 0 ? getJobCounts(ctx, ...types) : getJobCounts(ctx);
  }

  // Use GetJobCounts for queue-specific counts
  const response = await ctx.tcp!.send({ cmd: 'GetJobCounts', queue: ctx.name });
  if (!response.ok) {
    const empty: JobCounts = {
      waiting: 0,
      prioritized: 0,
      active: 0,
      completed: 0,
      failed: 0,
      delayed: 0,
      paused: 0,
      'waiting-children': 0,
    };
    return types.length > 0 ? pickJobCounts(empty, types) : empty;
  }

  const counts = response.counts as
    | {
        waiting?: number;
        prioritized?: number;
        active?: number;
        completed?: number;
        failed?: number;
        delayed?: number;
        paused?: number;
        'waiting-children'?: number;
      }
    | undefined;

  const all: JobCounts = {
    waiting: counts?.waiting ?? 0,
    prioritized: counts?.prioritized ?? 0,
    active: counts?.active ?? 0,
    completed: counts?.completed ?? 0,
    failed: counts?.failed ?? 0,
    delayed: counts?.delayed ?? 0,
    paused: counts?.paused ?? 0,
    'waiting-children': counts?.['waiting-children'] ?? 0,
  };
  return types.length > 0 ? pickJobCounts(all, types) : all;
}

/** Sum job counts across the requested types (BullMQ v5 `getJobCountByTypes`). */
export async function getJobCountByTypes(
  ctx: CountsContext,
  ...types: JobCountType[]
): Promise<number> {
  const counts =
    types.length > 0 ? await getJobCountsAsync(ctx, ...types) : await getJobCountsAsync(ctx);
  return Object.values(counts).reduce((sum, count) => sum + count, 0);
}

/** Get waiting job count */
export async function getWaitingCount(ctx: CountsContext): Promise<number> {
  const counts = await getJobCountsAsync(ctx);
  return counts.waiting;
}

/** Get active job count */
export async function getActiveCount(ctx: CountsContext): Promise<number> {
  const counts = await getJobCountsAsync(ctx);
  return counts.active;
}

/** Get completed job count */
export async function getCompletedCount(ctx: CountsContext): Promise<number> {
  const counts = await getJobCountsAsync(ctx);
  return counts.completed;
}

/** Get failed job count */
export async function getFailedCount(ctx: CountsContext): Promise<number> {
  const counts = await getJobCountsAsync(ctx);
  return counts.failed;
}

/**
 * Get delayed job count.
 * Reads the same counts as getJobCounts in both modes (never a getJobs page, which
 * is capped at 100). Delayed jobs keep their own bucket while the queue is paused.
 */
export async function getDelayedCount(ctx: CountsContext): Promise<number> {
  const counts = await getJobCountsAsync(ctx);
  return counts.delayed;
}

/** Get total job count for the queue */
export function count(ctx: CountsContext): number {
  if (!ctx.embedded) return 0;
  return getSharedManager().count(ctx.name);
}

/** Get total job count (async, works with TCP) */
export async function countAsync(ctx: CountsContext): Promise<number> {
  if (ctx.embedded) return count(ctx);

  const response = await ctx.tcp!.send({ cmd: 'Count', queue: ctx.name });
  if (!response.ok) return 0;
  return (response.count ?? 0) as number;
}

/** Get counts grouped by priority */
export function getCountsPerPriority(ctx: CountsContext): Record<number, number> {
  if (!ctx.embedded) return {};
  return getSharedManager().getCountsPerPriority(ctx.name);
}

/** Get counts grouped by priority (async) */
export async function getCountsPerPriorityAsync(
  ctx: CountsContext
): Promise<Record<number, number>> {
  if (ctx.embedded) return getCountsPerPriority(ctx);

  const response = await ctx.tcp!.send({ cmd: 'GetCountsPerPriority', queue: ctx.name });
  if (!response.ok) return {};
  return (response.counts ?? {}) as Record<number, number>;
}
