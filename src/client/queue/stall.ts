/**
 * Stall Detection Operations
 * setStallConfig, getStallConfig
 */

import { assertTcpOk } from '../flowJobTypes';
import type { TcpConnectionPool } from '../tcpPool';
import type { StallConfig } from '../types';
import * as dlqOps from './dlqOps';
import { sendInBackground, type BackgroundReporting } from './backgroundCommand';
import { clearTcpQueueCache, tcpQueueCacheKey } from './helpers';
import { LRUMap } from '../../shared/lru';

/** The sync setter sends without awaiting; see backgroundCommand.ts for failures. */
interface StallContext extends BackgroundReporting {
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
}

const DEFAULT_STALL_CONFIG: StallConfig = {
  enabled: true,
  stallInterval: 30000,
  maxStalls: 3,
  gracePeriod: 5000,
};

const TCP_STALL_CONFIG_CACHE_MAX = 10_000;

/** Client-side cache for TCP mode (server is the source of truth) */
const tcpConfigCache = new LRUMap<string, StallConfig>(TCP_STALL_CONFIG_CACHE_MAX);

/** Clear cached TCP stall configuration for a queue */
export function clearCachedStallConfig(queue: string, tcp?: TcpConnectionPool | null): void {
  clearTcpQueueCache(tcpConfigCache as LRUMap<string, unknown>, queue, tcp);
}

/** Set stall detection configuration */
export function setStallConfig(ctx: StallContext, config: Partial<StallConfig>): void {
  if (ctx.embedded) {
    dlqOps.setStallConfigEmbedded(ctx.name, config);
  } else if (ctx.tcp) {
    const key = tcpQueueCacheKey(ctx.tcp, ctx.name);
    const current = tcpConfigCache.get(key) ?? { ...DEFAULT_STALL_CONFIG };
    tcpConfigCache.set(key, { ...current, ...config });
    sendInBackground(ctx, { cmd: 'SetStallConfig', queue: ctx.name, config });
  }
}

/** Set stall detection configuration and resolve once the server has applied it. */
export async function setStallConfigAsync(
  ctx: StallContext,
  config: Partial<StallConfig>
): Promise<void> {
  if (ctx.embedded) {
    dlqOps.setStallConfigEmbedded(ctx.name, config);
    return;
  }
  if (!ctx.tcp) return;
  assertTcpOk(
    await ctx.tcp.send({ cmd: 'SetStallConfig', queue: ctx.name, config }),
    'SetStallConfig'
  );
  const key = tcpQueueCacheKey(ctx.tcp, ctx.name);
  const current = tcpConfigCache.get(key) ?? { ...DEFAULT_STALL_CONFIG };
  tcpConfigCache.set(key, { ...current, ...config });
}

/** Get stall detection configuration */
export function getStallConfig(ctx: StallContext): StallConfig {
  if (ctx.embedded) {
    return dlqOps.getStallConfigEmbedded(ctx.name);
  }
  return tcpConfigCache.get(tcpQueueCacheKey(ctx.tcp, ctx.name)) ?? { ...DEFAULT_STALL_CONFIG };
}

/** Get stall detection configuration (async, works in TCP mode) */
export async function getStallConfigAsync(ctx: StallContext): Promise<StallConfig> {
  if (ctx.embedded) {
    return dlqOps.getStallConfigEmbedded(ctx.name);
  }
  if (!ctx.tcp) {
    return { enabled: true, stallInterval: 30000, maxStalls: 3, gracePeriod: 5000 };
  }
  const response = await ctx.tcp.send({ cmd: 'GetStallConfig', queue: ctx.name });
  assertTcpOk(response, 'GetStallConfig');
  return (response as { config: StallConfig }).config;
}
