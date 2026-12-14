/**
 * Rate Limit and Concurrency Operations
 */

import { assertConcurrencyOptions, type ConcurrencyOptions } from '../../domain/types/group';
import { assertTcpOk } from '../flowJobTypes';
import { getSharedManager } from '../manager';
import type { TcpConnectionPool } from '../tcpPool';
import { sendInBackground, type BackgroundReporting } from './backgroundCommand';

/** The sync setters send without awaiting; see backgroundCommand.ts for failures. */
interface RateLimitContext extends BackgroundReporting {
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
}

interface QueueLimits {
  rateLimit: { max: number; duration: number } | null;
  rateLimitTtl: number;
  concurrencyLimit: number | null;
  maxed: boolean;
}

async function getQueueLimits(ctx: RateLimitContext, maxJobs?: number): Promise<QueueLimits> {
  if (ctx.embedded) return getSharedManager().getQueueLimitStatus(ctx.name, maxJobs);
  if (!ctx.tcp) {
    return { rateLimit: null, rateLimitTtl: -2, concurrencyLimit: null, maxed: false };
  }
  const response = await ctx.tcp.send({ cmd: 'GetQueueLimits', queue: ctx.name, maxJobs });
  assertTcpOk(response, 'GetQueueLimits');
  const limits = (response.data as { limits?: QueueLimits } | undefined)?.limits;
  if (!limits) throw new Error('Invalid GetQueueLimits response: missing limits');
  return limits;
}

/** Set global concurrency limit */
export function setGlobalConcurrency(
  ctx: RateLimitContext,
  concurrency: number,
  opts?: ConcurrencyOptions
): void {
  assertConcurrencyOptions(opts);
  if (ctx.embedded) {
    getSharedManager().setConcurrency(ctx.name, concurrency, opts);
  } else {
    sendInBackground(ctx, {
      cmd: 'SetConcurrency',
      queue: ctx.name,
      limit: concurrency,
      ...(opts?.ttlSeconds !== undefined && { ttlSeconds: opts.ttlSeconds }),
    });
  }
}

/** Set global concurrency limit and resolve once the server has applied it. */
export async function setGlobalConcurrencyAsync(
  ctx: RateLimitContext,
  concurrency: number,
  opts?: ConcurrencyOptions
): Promise<void> {
  assertConcurrencyOptions(opts);
  if (ctx.embedded) getSharedManager().setConcurrency(ctx.name, concurrency, opts);
  else if (ctx.tcp) {
    assertTcpOk(
      await ctx.tcp.send({
        cmd: 'SetConcurrency',
        queue: ctx.name,
        limit: concurrency,
        ...(opts?.ttlSeconds !== undefined && { ttlSeconds: opts.ttlSeconds }),
      }),
      'SetConcurrency'
    );
  }
}

/** Remove global concurrency limit */
export function removeGlobalConcurrency(ctx: RateLimitContext): void {
  if (ctx.embedded) {
    getSharedManager().clearConcurrency(ctx.name);
  } else {
    sendInBackground(ctx, { cmd: 'ClearConcurrency', queue: ctx.name });
  }
}

/** Remove global concurrency limit and resolve once the server has applied it. */
export async function removeGlobalConcurrencyAsync(ctx: RateLimitContext): Promise<void> {
  if (ctx.embedded) getSharedManager().clearConcurrency(ctx.name);
  else if (ctx.tcp) {
    assertTcpOk(
      await ctx.tcp.send({ cmd: 'ClearConcurrency', queue: ctx.name }),
      'ClearConcurrency'
    );
  }
}

/** Get global concurrency limit */
export async function getGlobalConcurrency(ctx: RateLimitContext): Promise<number | null> {
  return (await getQueueLimits(ctx)).concurrencyLimit;
}

/**
 * Set global rate limit: `max` jobs per `duration` ms (default 1000ms).
 * The window is honored in both embedded and TCP modes.
 */
export function setGlobalRateLimit(ctx: RateLimitContext, max: number, duration?: number): void {
  if (ctx.embedded) {
    getSharedManager().setRateLimit(ctx.name, max, duration);
  } else {
    sendInBackground(ctx, { cmd: 'RateLimit', queue: ctx.name, limit: max, duration });
  }
}

/** Set global rate limit and resolve once the server has applied it. */
export async function setGlobalRateLimitAsync(
  ctx: RateLimitContext,
  max: number,
  duration?: number
): Promise<void> {
  if (ctx.embedded) getSharedManager().setRateLimit(ctx.name, max, duration);
  else if (ctx.tcp) {
    assertTcpOk(
      await ctx.tcp.send({ cmd: 'RateLimit', queue: ctx.name, limit: max, duration }),
      'RateLimit'
    );
  }
}

/** Remove global rate limit */
export function removeGlobalRateLimit(ctx: RateLimitContext): void {
  if (ctx.embedded) {
    getSharedManager().clearRateLimit(ctx.name);
  } else {
    sendInBackground(ctx, { cmd: 'RateLimitClear', queue: ctx.name });
  }
}

/** Remove global rate limit and resolve once the server has applied it. */
export async function removeGlobalRateLimitAsync(ctx: RateLimitContext): Promise<void> {
  if (ctx.embedded) getSharedManager().clearRateLimit(ctx.name);
  else if (ctx.tcp) {
    assertTcpOk(await ctx.tcp.send({ cmd: 'RateLimitClear', queue: ctx.name }), 'RateLimitClear');
  }
}

/** Get global rate limit */
export function getGlobalRateLimit(
  ctx: RateLimitContext
): Promise<{ max: number; duration: number } | null> {
  return getQueueLimits(ctx).then((limits) => limits.rateLimit);
}

/**
 * Set temporary rate limit with expiration. The expiry lives broker-side
 * (RateLimit `ttl`), so it survives client exit and works identically in
 * embedded and TCP modes — no client timer involved.
 */
export async function rateLimit(ctx: RateLimitContext, expireTimeMs: number): Promise<void> {
  if (!Number.isFinite(expireTimeMs) || expireTimeMs <= 0) {
    throw new Error(
      `rateLimit: expireTimeMs must be a positive finite number, got ${expireTimeMs}`
    );
  }
  if (ctx.embedded) {
    getSharedManager().setRateLimit(ctx.name, 1, undefined, expireTimeMs);
  } else if (ctx.tcp) {
    assertTcpOk(
      await ctx.tcp.send({ cmd: 'RateLimit', queue: ctx.name, limit: 1, ttl: expireTimeMs }),
      'RateLimit'
    );
  }
}

/** Get rate limit TTL */
export async function getRateLimitTtl(ctx: RateLimitContext, maxJobs?: number): Promise<number> {
  return (await getQueueLimits(ctx, maxJobs)).rateLimitTtl;
}

/** Check if queue is at max capacity */
export async function isMaxed(ctx: RateLimitContext): Promise<boolean> {
  return (await getQueueLimits(ctx)).maxed;
}
