/**
 * Queue Control Operations
 * pause, resume, drain, obliterate, isPaused
 */

import type { ObliterateOptions } from '../../../domain/types/group';
import { VERSION } from '../../../shared/version';
import { getSharedManager } from '../../manager';
import type { TcpConnectionPool } from '../../tcpPool';
import { assertFlowTcpOk } from '../../flowJobTypes';
import { sendInBackground, type BackgroundReporting } from '../backgroundCommand';
import { clearCachedDlqConfig } from '../dlq';
import { getGlobalConcurrency } from '../rateLimit';
import { clearCachedStallConfig } from '../stall';

export interface QueueMeta {
  paused: boolean;
  maxLenEvents?: number;
  version?: string;
  concurrency?: number | null;
}

/** The sync controls send without awaiting; see backgroundCommand.ts for failures. */
interface ControlContext extends BackgroundReporting {
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
  dataPath?: string;
}

/** Pause the queue */
export function pause(ctx: ControlContext): void {
  if (ctx.embedded) getSharedManager().pause(ctx.name);
  else sendInBackground(ctx, { cmd: 'Pause', queue: ctx.name });
}

/** Pause the queue and resolve once the server has processed it. */
export async function pauseAsync(ctx: ControlContext): Promise<void> {
  if (ctx.embedded) getSharedManager().pause(ctx.name);
  else if (ctx.tcp) {
    assertFlowTcpOk(await ctx.tcp.send({ cmd: 'Pause', queue: ctx.name }), 'Pause');
  }
}

/** Resume the queue */
export function resume(ctx: ControlContext): void {
  if (ctx.embedded) getSharedManager().resume(ctx.name);
  else sendInBackground(ctx, { cmd: 'Resume', queue: ctx.name });
}

/** Resume the queue and resolve once the server has processed it. */
export async function resumeAsync(ctx: ControlContext): Promise<void> {
  if (ctx.embedded) getSharedManager().resume(ctx.name);
  else if (ctx.tcp) {
    assertFlowTcpOk(await ctx.tcp.send({ cmd: 'Resume', queue: ctx.name }), 'Resume');
  }
}

/** Drain the queue (remove all waiting jobs) */
export function drain(ctx: ControlContext): void {
  if (ctx.embedded) getSharedManager().drain(ctx.name);
  else sendInBackground(ctx, { cmd: 'Drain', queue: ctx.name });
}

/**
 * Drain the queue and resolve with the number of removed jobs once the
 * server has processed it. Same ordering guarantee as obliterateAsync():
 * jobs added after resolution cannot be caught by a late-arriving drain.
 */
export async function drainAsync(ctx: ControlContext): Promise<number> {
  if (ctx.embedded) return getSharedManager().drain(ctx.name);
  if (!ctx.tcp) return 0;
  const response = await ctx.tcp.send({ cmd: 'Drain', queue: ctx.name });
  assertFlowTcpOk(response, 'Drain');
  return (response.count ?? 0) as number;
}

/** Obliterate the queue (remove all jobs and data) */
export function obliterate(ctx: ControlContext, opts?: ObliterateOptions): void {
  if (ctx.embedded) {
    getSharedManager(ctx.dataPath).obliterate(ctx.name, opts);
    clearCachedDlqConfig(ctx.name, ctx.tcp);
    clearCachedStallConfig(ctx.name, ctx.tcp);
    return;
  }
  clearCachedDlqConfig(ctx.name, ctx.tcp);
  clearCachedStallConfig(ctx.name, ctx.tcp);
  sendInBackground(ctx, {
    cmd: 'Obliterate',
    queue: ctx.name,
    ...(opts?.force !== undefined && { force: opts.force }),
    ...(opts?.count !== undefined && { count: opts.count }),
  });
}

/**
 * Obliterate the queue and resolve once the server has processed it.
 * The fire-and-forget obliterate() gives no ordering guarantee over a
 * multi-connection pool: a PUSH sent right after it can be processed first
 * and then wiped. Await this variant before enqueuing follow-up jobs.
 */
export async function obliterateAsync(
  ctx: ControlContext,
  opts?: ObliterateOptions
): Promise<void> {
  if (ctx.embedded) {
    getSharedManager(ctx.dataPath).obliterate(ctx.name, opts);
    clearCachedDlqConfig(ctx.name, ctx.tcp);
    clearCachedStallConfig(ctx.name, ctx.tcp);
  } else if (ctx.tcp) {
    assertFlowTcpOk(
      await ctx.tcp.send({
        cmd: 'Obliterate',
        queue: ctx.name,
        ...(opts?.force !== undefined && { force: opts.force }),
        ...(opts?.count !== undefined && { count: opts.count }),
      }),
      'Obliterate'
    );
    clearCachedDlqConfig(ctx.name, ctx.tcp);
    clearCachedStallConfig(ctx.name, ctx.tcp);
  }
}

/** Return the broker/engine version string (`bunqueue:<VERSION>`). */
export async function getVersion(ctx: ControlContext): Promise<string> {
  if (ctx.embedded || !ctx.tcp) return `bunqueue:${VERSION}`;
  const hello = await ctx.tcp.hello();
  const server =
    typeof hello.server === 'string' && hello.server.length > 0 ? hello.server : 'bunqueue';
  const version =
    typeof hello.version === 'string' && hello.version.length > 0 ? hello.version : VERSION;
  return `${server}:${version}`;
}

/** Check if queue is paused (sync, embedded only) */
export function isPaused(ctx: ControlContext): boolean {
  if (!ctx.embedded) return false;
  return getSharedManager(ctx.dataPath).isPaused(ctx.name);
}

/** Check if queue is paused (async, works with TCP) */
export async function isPausedAsync(ctx: ControlContext): Promise<boolean> {
  if (ctx.embedded) return isPaused(ctx);
  if (!ctx.tcp) return false;
  const response = await ctx.tcp.send({ cmd: 'IsPaused', queue: ctx.name });
  assertFlowTcpOk(response, 'IsPaused');
  return response.paused === true;
}

/** Return queue metadata (BullMQ v6 `Queue.getMeta`). */
export async function getMeta(ctx: ControlContext, maxLenEvents?: number): Promise<QueueMeta> {
  const [paused, version, concurrency] = await Promise.all([
    isPausedAsync(ctx),
    getVersion(ctx),
    getGlobalConcurrency(ctx),
  ]);
  return {
    paused,
    ...(maxLenEvents !== undefined && { maxLenEvents }),
    version,
    concurrency,
  };
}

/** Wait until queue is ready */
export async function waitUntilReady(ctx: ControlContext): Promise<void> {
  if (ctx.embedded) return;
  if (ctx.tcp) {
    assertFlowTcpOk(await ctx.tcp.send({ cmd: 'Ping' }), 'Ping');
  }
}
