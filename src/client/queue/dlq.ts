/**
 * DLQ Operations Wrapper
 * Wraps dlqOps for Queue class usage
 */

import { assertTcpOk } from '../flowJobTypes';
import { getSharedManager } from '../manager';
import type { TcpConnectionPool } from '../tcpPool';
import type { Job, DlqConfig, DlqEntry, DlqStats, DlqFilter } from '../types';
import type { Job as InternalJob } from '../../domain/types/job';
import type { DlqEntry as InternalDlqEntry } from '../../domain/types/dlq';
import { jobId } from '../../domain/types/job';
import { createSimpleJob } from './jobProxy';
import { metadataFromJob } from './jobMetadata';
import * as dlqOps from './dlqOps';
import { toDlqEntry } from '../jobConversion';
import { createDlqJobMethods, type DlqJobContext } from './dlqJobMethods';
import { resolvePublicJobPayload } from '../jobHelpers';
import { toPublicDlqStats } from './dlqStats';
import { sendInBackground, type BackgroundReporting } from './backgroundCommand';
import { clearTcpQueueCache, tcpQueueCacheKey } from './helpers';
import { LRUMap } from '../../shared/lru';

/** The sync mutators send without awaiting; see backgroundCommand.ts for failures. */
interface DlqContext extends BackgroundReporting {
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
}

const TCP_DLQ_CONFIG_CACHE_MAX = 10_000;

/** Client-side cache for TCP mode */
const tcpDlqConfigCache = new LRUMap<string, Partial<DlqConfig>>(TCP_DLQ_CONFIG_CACHE_MAX);

/** Clear cached TCP DLQ configuration for a queue */
export function clearCachedDlqConfig(queue: string, tcp?: TcpConnectionPool | null): void {
  clearTcpQueueCache(tcpDlqConfigCache as LRUMap<string, unknown>, queue, tcp);
}

/** Set DLQ configuration */
export function setDlqConfig(ctx: DlqContext, config: Partial<DlqConfig>): void {
  if (ctx.embedded) {
    dlqOps.setDlqConfig(ctx.name, config);
  } else if (ctx.tcp) {
    const key = tcpQueueCacheKey(ctx.tcp, ctx.name);
    const current = tcpDlqConfigCache.get(key) ?? {};
    tcpDlqConfigCache.set(key, { ...current, ...config });
    sendInBackground(ctx, { cmd: 'SetDlqConfig', queue: ctx.name, config });
  }
}

/** Set DLQ configuration and resolve once the server has applied it. */
export async function setDlqConfigAsync(
  ctx: DlqContext,
  config: Partial<DlqConfig>
): Promise<void> {
  if (ctx.embedded) {
    dlqOps.setDlqConfig(ctx.name, config);
    return;
  }
  if (!ctx.tcp) return;
  assertTcpOk(await ctx.tcp.send({ cmd: 'SetDlqConfig', queue: ctx.name, config }), 'SetDlqConfig');
  const key = tcpQueueCacheKey(ctx.tcp, ctx.name);
  const current = tcpDlqConfigCache.get(key) ?? {};
  tcpDlqConfigCache.set(key, { ...current, ...config });
}

/** Get DLQ configuration */
export function getDlqConfig(ctx: DlqContext): DlqConfig {
  if (ctx.embedded) return dlqOps.getDlqConfigEmbedded(ctx.name);
  const cached = tcpDlqConfigCache.get(tcpQueueCacheKey(ctx.tcp, ctx.name));
  if (cached) return cached;
  return {};
}

/** Get DLQ configuration (async, works in TCP mode) */
export async function getDlqConfigAsync(ctx: DlqContext): Promise<DlqConfig> {
  if (ctx.embedded) return dlqOps.getDlqConfigEmbedded(ctx.name);
  if (!ctx.tcp) return {};
  const response = await ctx.tcp.send({ cmd: 'GetDlqConfig', queue: ctx.name });
  assertTcpOk(response, 'GetDlqConfig');
  return (response as { config: DlqConfig }).config;
}

/** Get DLQ entries */
export function getDlq<T>(ctx: DlqQueryContext, filter?: DlqFilter): DlqEntry<T>[] {
  if (!ctx.embedded) return [];
  const entries = getSharedManager().getDlqEntries(
    ctx.name,
    filter as unknown as import('../../domain/types/dlq').DlqFilter
  );
  const methods = createDlqJobMethods(ctx);
  return entries.map((entry) => toDlqEntry<T>(entry, methods));
}

type DlqQueryContext = DlqJobContext;

/** Read full DLQ metadata from the selected broker runtime. */
export async function getDlqAsync<T>(
  ctx: DlqQueryContext,
  filter?: DlqFilter
): Promise<DlqEntry<T>[]> {
  let entries: InternalDlqEntry[];
  if (ctx.embedded) {
    entries = getSharedManager().getDlqEntries(
      ctx.name,
      filter as unknown as import('../../domain/types/dlq').DlqFilter
    );
  } else if (ctx.tcp) {
    const response = await ctx.tcp.send({ cmd: 'Dlq', queue: ctx.name, filter });
    assertTcpOk(response, 'Dlq');
    entries = (response.entries ?? []) as InternalDlqEntry[];
  } else {
    return [];
  }
  const methods = createDlqJobMethods(ctx);
  return entries.map((entry) => toDlqEntry<T>(entry, methods));
}

/**
 * Get only the public jobs from the DLQ. Use getDlqAsync() when the full entry
 * metadata is needed; both views work over TCP through the same command.
 */
export async function getDlqJobsAsync<T>(ctx: DlqQueryContext, count?: number): Promise<Job<T>[]> {
  let raw: InternalJob[];
  if (ctx.embedded) {
    raw = getSharedManager().getDlq(ctx.name, count);
  } else if (ctx.tcp) {
    const response = await ctx.tcp.send({ cmd: 'Dlq', queue: ctx.name, count });
    assertTcpOk(response, 'Dlq');
    raw = (response.jobs ?? []) as InternalJob[];
  } else {
    return [];
  }

  return raw.map((job) => {
    const { name, data } = resolvePublicJobPayload(job);
    return createSimpleJob<T>(String(job.id), name, data as T, job.createdAt ?? Date.now(), {
      queueName: ctx.name,
      embedded: ctx.embedded,
      tcp: ctx.tcp,
      getJobState: ctx.getJobState,
      removeAsync: ctx.removeAsync,
      retryJob: ctx.retryJob,
      getChildrenValues: ctx.getChildrenValues,
      meta: metadataFromJob(job),
    });
  });
}

/** Get DLQ stats */
export function getDlqStats(ctx: DlqContext): DlqStats {
  if (!ctx.embedded) {
    return toPublicDlqStats(undefined);
  }
  return dlqOps.getDlqStatsEmbedded(ctx.name);
}

/** Read authoritative DLQ statistics from the selected broker runtime. */
export async function getDlqStatsAsync(ctx: DlqContext): Promise<DlqStats> {
  if (ctx.embedded) return dlqOps.getDlqStatsEmbedded(ctx.name);
  if (!ctx.tcp) return getDlqStats(ctx);
  const response = await ctx.tcp.send({ cmd: 'GetDlqStats', queue: ctx.name });
  assertTcpOk(response, 'GetDlqStats');
  return toPublicDlqStats((response.data as { stats?: DlqStats } | undefined)?.stats);
}

/** Retry DLQ entries */
export function retryDlq(ctx: DlqContext, id?: string): number {
  if (ctx.embedded) return dlqOps.retryDlqEmbedded(ctx.name, id);
  sendInBackground(ctx, { cmd: 'RetryDlq', queue: ctx.name, jobId: id });
  return 0;
}

/**
 * Retry DLQ entries and resolve with the retried count once the server has
 * processed it. The fire-and-forget retryDlq() always returns 0 over TCP and
 * discards the server's count.
 */
export async function retryDlqAsync(ctx: DlqContext, id?: string): Promise<number> {
  if (ctx.embedded) return dlqOps.retryDlqEmbedded(ctx.name, id);
  if (!ctx.tcp) return 0;
  const response = await ctx.tcp.send({ cmd: 'RetryDlq', queue: ctx.name, jobId: id });
  assertTcpOk(response, 'RetryDlq');
  return (response.count ?? 0) as number;
}

/** Retry DLQ entries by filter */
export function retryDlqByFilter(ctx: DlqContext, filter: DlqFilter): number {
  if (ctx.embedded) return dlqOps.retryDlqByFilterEmbedded(ctx.name, filter);
  sendInBackground(ctx, { cmd: 'RetryDlq', queue: ctx.name, filter });
  return 0;
}

/** Retry matching DLQ entries and return the applied count. */
export async function retryDlqByFilterAsync(ctx: DlqContext, filter: DlqFilter): Promise<number> {
  if (ctx.embedded) return dlqOps.retryDlqByFilterEmbedded(ctx.name, filter);
  if (!ctx.tcp) return 0;
  const response = await ctx.tcp.send({ cmd: 'RetryDlq', queue: ctx.name, filter });
  assertTcpOk(response, 'RetryDlq');
  return (response.count ?? 0) as number;
}

/** Purge DLQ */
export function purgeDlq(ctx: DlqContext): number {
  if (ctx.embedded) return dlqOps.purgeDlqEmbedded(ctx.name);
  sendInBackground(ctx, { cmd: 'PurgeDlq', queue: ctx.name });
  return 0;
}

/**
 * Purge the DLQ and resolve with the purged count once the server has
 * processed it. The fire-and-forget purgeDlq() always returns 0 over TCP;
 * purge-then-assert-empty patterns need this variant.
 */
export async function purgeDlqAsync(ctx: DlqContext): Promise<number> {
  if (ctx.embedded) return dlqOps.purgeDlqEmbedded(ctx.name);
  if (!ctx.tcp) return 0;
  const response = await ctx.tcp.send({ cmd: 'PurgeDlq', queue: ctx.name });
  assertTcpOk(response, 'PurgeDlq');
  return (response.count ?? 0) as number;
}

/** Remove one DLQ entry without re-enqueuing it. */
export async function removeDlqJobAsync(ctx: DlqContext, id: string): Promise<boolean> {
  if (ctx.embedded) return dlqOps.removeDlqJobEmbedded(ctx.name, id);
  if (!ctx.tcp) return false;
  const response = await ctx.tcp.send({ cmd: 'RemoveDlqJob', queue: ctx.name, jobId: id });
  if (!response.ok) {
    const error =
      typeof response.error === 'string' ? response.error : 'Failed to remove the DLQ job';
    throw new Error(error);
  }
  const payload = response as unknown as { data?: { removed?: boolean } };
  return payload.data?.removed === true;
}

/** Retry completed job */
export function retryCompleted(ctx: DlqContext, id?: string): number {
  if (ctx.embedded) {
    const jid = id ? jobId(id) : undefined;
    return getSharedManager().retryCompleted(ctx.name, jid);
  }
  sendInBackground(ctx, { cmd: 'RetryCompleted', queue: ctx.name, id });
  return 0;
}

/** Retry completed job (async) */
export async function retryCompletedAsync(ctx: DlqContext, id?: string): Promise<number> {
  if (ctx.embedded) return retryCompleted(ctx, id);
  if (!ctx.tcp) return 0;
  const response = await ctx.tcp.send({ cmd: 'RetryCompleted', queue: ctx.name, id });
  assertTcpOk(response, 'RetryCompleted');
  return (response.count ?? 0) as number;
}
