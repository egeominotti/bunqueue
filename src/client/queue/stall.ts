/**
 * Stall Detection Operations
 * setStallConfig, getStallConfig
 */

import type { TcpConnectionPool } from '../tcpPool';
import type { StallConfig } from '../types';
import * as dlqOps from './dlqOps';
import { sendInBackground, type BackgroundReporting } from './backgroundCommand';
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
export function clearCachedStallConfig(queue: string): void {
  tcpConfigCache.delete(queue);
}

/** Set stall detection configuration */
export function setStallConfig(ctx: StallContext, config: Partial<StallConfig>): void {
  if (ctx.embedded) {
    dlqOps.setStallConfigEmbedded(ctx.name, config);
  } else if (ctx.tcp) {
    // Cache locally so getStallConfig() returns the correct value
    const current = tcpConfigCache.get(ctx.name) ?? { ...DEFAULT_STALL_CONFIG };
    tcpConfigCache.set(ctx.name, { ...current, ...config });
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
  const current = tcpConfigCache.get(ctx.name) ?? { ...DEFAULT_STALL_CONFIG };
  tcpConfigCache.set(ctx.name, { ...current, ...config });
  await ctx.tcp.send({ cmd: 'SetStallConfig', queue: ctx.name, config });
}

/** Get stall detection configuration */
export function getStallConfig(ctx: StallContext): StallConfig {
  if (ctx.embedded) {
    return dlqOps.getStallConfigEmbedded(ctx.name);
  }
  // Return cached config if available, otherwise defaults
  return tcpConfigCache.get(ctx.name) ?? { ...DEFAULT_STALL_CONFIG };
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
  if (!response.ok) {
    return { enabled: true, stallInterval: 30000, maxStalls: 3, gracePeriod: 5000 };
  }
  return (response as { config: StallConfig }).config;
}
