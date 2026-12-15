/**
 * BullMQ v5 Compatibility Operations
 */

import type { TcpConnectionPool } from '../tcpPool';
import type { Job, JobDependencies, JobDependenciesCount, GetDependenciesOpts } from '../types';
import {
  countFlowDependencies,
  getFlowDependencies,
  paginateFlowDependencies,
} from '../flowJobDependencies';

interface CompatibilityContext<T = unknown> {
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
  getJobState: (
    id: string
  ) => Promise<'waiting' | 'delayed' | 'active' | 'completed' | 'failed' | 'unknown'>;
  removeAsync: (id: string) => Promise<void>;
  retryJob: (id: string) => Promise<void>;
  getChildrenValues: (id: string) => Promise<Record<string, unknown>>;
  updateJobData: (id: string, data: unknown) => Promise<void>;
  promoteJob: (id: string) => Promise<void>;
  changeJobDelay: (id: string, delay: number) => Promise<void>;
  changeJobPriority: (id: string, opts: { priority?: number; lifo?: boolean }) => Promise<void>;
  extendJobLock: (id: string, token: string, duration: number) => Promise<number>;
  clearJobLogs: (id: string, keepLogs?: number) => Promise<void>;
  getJobDependencies: (id: string, opts?: GetDependenciesOpts) => Promise<JobDependencies>;
  getJobDependenciesCount: (
    id: string,
    opts?: GetDependenciesOpts
  ) => Promise<JobDependenciesCount>;
  getJobCountsAsync: () => Promise<{ prioritized: number; 'waiting-children': number }>;
  getWaitingAsync: (start?: number, end?: number) => Promise<Job<T>[]>;
  getPrioritizedAsync: (start?: number, end?: number) => Promise<Job<T>[]>;
  getJobsAsync: (options: {
    state?: string | string[];
    start?: number;
    end?: number;
    asc?: boolean;
  }) => Promise<Job<T>[]>;
}

/** Get jobs in the "prioritized" state (priority > 0, BullMQ v5) */
export function getPrioritized<T>(
  ctx: CompatibilityContext<T>,
  start = 0,
  end = -1
): Promise<Job<T>[]> {
  return ctx.getPrioritizedAsync(start, end);
}

/** Get count of prioritized jobs (priority > 0) */
export async function getPrioritizedCount<T>(ctx: CompatibilityContext<T>): Promise<number> {
  return (await ctx.getJobCountsAsync()).prioritized;
}

/** Get jobs waiting for parent to complete */
export async function getWaitingChildren<T>(
  ctx: CompatibilityContext<T>,
  start = 0,
  end = -1
): Promise<Job<T>[]> {
  return ctx.getJobsAsync({
    state: 'waiting-children',
    start,
    end: end === -1 ? -1 : end + 1,
    asc: true,
  });
}

/** Get count of jobs waiting for parent */
export async function getWaitingChildrenCount<T>(ctx: CompatibilityContext<T>): Promise<number> {
  return (await ctx.getJobCountsAsync())['waiting-children'];
}

/** Get dependencies of a parent job */
export function getDependencies(
  ctx: CompatibilityContext,
  parentId: string,
  type?: 'processed' | 'unprocessed' | 'failed' | 'ignored',
  start = 0,
  end = -1
): Promise<{
  processed?: Record<string, unknown>;
  unprocessed?: string[];
  failed?: Record<string, string>;
  ignored?: Record<string, string>;
  nextProcessedCursor?: number;
  nextUnprocessedCursor?: number;
  nextFailedCursor?: number;
  nextIgnoredCursor?: number;
}> {
  return getFlowDependencies(parentId, ctx.name, ctx.embedded, ctx.tcp).then((dependencies) => {
    const unprocessed = [...dependencies.unprocessed].sort();
    const processedEntries = Object.entries(dependencies.processed).sort(([a], [b]) =>
      a.localeCompare(b)
    );
    const failedEntries = Object.entries(dependencies.failed ?? {}).sort(([a], [b]) =>
      a.localeCompare(b)
    );
    const ignoredEntries = Object.entries(dependencies.ignored ?? {}).sort(([a], [b]) =>
      a.localeCompare(b)
    );
    const stop = end < 0 ? undefined : end + 1;
    if (type === 'failed') {
      return { failed: Object.fromEntries(failedEntries.slice(start, stop)) };
    }
    if (type === 'ignored') {
      return { ignored: Object.fromEntries(ignoredEntries.slice(start, stop)) };
    }
    return {
      processed:
        type === 'unprocessed' ? {} : Object.fromEntries(processedEntries.slice(start, stop)),
      unprocessed: type === 'processed' ? [] : unprocessed.slice(start, stop),
      ...(failedEntries.length > 0 && type === undefined
        ? { failed: Object.fromEntries(failedEntries.slice(start, stop)) }
        : {}),
      ...(ignoredEntries.length > 0 && type === undefined
        ? { ignored: Object.fromEntries(ignoredEntries.slice(start, stop)) }
        : {}),
    };
  });
}

/** Get job dependencies (for Job instance method) */
export async function getJobDependencies(
  ctx: CompatibilityContext,
  id: string,
  opts?: GetDependenciesOpts
): Promise<JobDependencies> {
  const dependencies = await getFlowDependencies(id, ctx.name, ctx.embedded, ctx.tcp);
  return paginateFlowDependencies(dependencies, opts, true);
}

/** Get job dependencies count */
export async function getJobDependenciesCount(
  ctx: CompatibilityContext,
  id: string,
  opts?: GetDependenciesOpts
): Promise<JobDependenciesCount> {
  const deps = await getFlowDependencies(id, ctx.name, ctx.embedded, ctx.tcp);
  return countFlowDependencies(deps, opts);
}
