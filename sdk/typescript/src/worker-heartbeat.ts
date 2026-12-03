/** Abortable wait and heartbeat dispatch helpers for legacy Worker. */

import type { EventEmitter } from 'node:events';
import type { AckBatcher } from './ack-batcher.js';
import { CommandTimeoutError, ConnectionClosedError } from './errors.js';
import { compact } from './frame.js';
import type { Job } from './job.js';
import { type SafeTimer, safeInterval, safeTimeout } from './timing.js';
import { type ActiveDelivery, type Processor, RECONNECT_BACKOFF_MS } from './worker-types.js';

export type WorkerSafeCall = (
  command: Record<string, unknown> & { cmd: string }
) => Promise<boolean>;

export interface HeartbeatContext {
  readonly workerId: string;
  readonly activeDeliveries: ReadonlySet<ActiveDelivery>;
  readonly isStopped: () => boolean;
  readonly getProcessed: () => number;
  readonly getFailed: () => number;
  readonly safeCall: WorkerSafeCall;
}

/** Sleep that resolves early when the worker stop signal aborts. */
export function waitOrStop(stopped: boolean, signal: AbortSignal, ms: number): Promise<void> {
  if (stopped || ms <= 0) return Promise.resolve();
  return new Promise<void>((resolve) => {
    const onStop = () => {
      timer.clear();
      resolve();
    };
    const timer = safeTimeout(() => {
      signal.removeEventListener('abort', onStop);
      resolve();
    }, ms).unref();
    signal.addEventListener('abort', onStop, { once: true });
  });
}

/** Send worker liveness heartbeat plus batched job-lease renewals for active deliveries. */
export async function sendWorkerHeartbeat(ctx: HeartbeatContext): Promise<void> {
  if (ctx.isStopped()) return;
  await ctx.safeCall({
    cmd: 'Heartbeat',
    id: ctx.workerId,
    activeJobs: ctx.activeDeliveries.size,
    processed: ctx.getProcessed(),
    failed: ctx.getFailed(),
  });
  if (ctx.isStopped() || ctx.activeDeliveries.size === 0) return;
  const ids: string[] = [];
  const tokens: string[] = [];
  for (const d of ctx.activeDeliveries) {
    if (d.token.length > 0) {
      ids.push(d.id);
      tokens.push(d.token);
    }
  }
  if (ids.length > 0) await ctx.safeCall({ cmd: 'JobHeartbeatB', ids, tokens });
}

/** Start an unref'd worker heartbeat interval with single-flight overlap protection. */
export function startWorkerHeartbeat(intervalS: number, ctx: HeartbeatContext): SafeTimer | null {
  if (intervalS === 0) return null;
  let inFlight = false;
  return safeInterval(() => {
    if (ctx.isStopped() || inFlight) return;
    inFlight = true;
    void sendWorkerHeartbeat(ctx).finally(() => {
      inFlight = false;
    });
  }, intervalS * 1000).unref();
}

/** Return pulled jobs back to waiting when the worker paused or stopped mid-pull. */
export async function releasePulledJobs(
  jobs: Record<string, unknown>[],
  tokens: string[],
  safeCall: WorkerSafeCall
): Promise<void> {
  await Promise.all(
    jobs.map((raw, i) =>
      safeCall(
        compact({ cmd: 'MoveToWait', id: String(raw.id), token: tokens[i] }) as { cmd: string }
      )
    )
  );
}

/** Mark matching active deliveries cancelled; returns true if any delivery matched. */
export function markJobCancelled(deliveries: Iterable<ActiveDelivery>, jobId: string): boolean {
  let matched = false;
  for (const delivery of deliveries) {
    if (delivery.id === jobId) {
      delivery.cancelled = true;
      matched = true;
    }
  }
  return matched;
}

/** Mark every active delivery cancelled and return the unique affected job IDs. */
export function markAllCancelled(deliveries: Iterable<ActiveDelivery>): Set<string> {
  const cancelledIds = new Set<string>();
  for (const delivery of deliveries) {
    delivery.cancelled = true;
    cancelledIds.add(delivery.id);
  }
  return cancelledIds;
}

/** Check whether any active delivery for `jobId` has been marked cancelled. */
export function hasCancelledDelivery(deliveries: Iterable<ActiveDelivery>, jobId: string): boolean {
  for (const delivery of deliveries) {
    if (delivery.id === jobId && delivery.cancelled) return true;
  }
  return false;
}

/** Build a single-job ACK command, preserving `null` results while omitting `undefined`. */
export function buildAckCommand(
  id: string,
  token: string,
  result: unknown
): Record<string, unknown> & { cmd: string } {
  return compact({
    cmd: 'ACK',
    id,
    token,
    ...(result !== undefined ? { result } : {}),
  }) as Record<string, unknown> & { cmd: string };
}

/** Build ActiveDelivery records for a pulled batch and register them into `activeDeliveries`. */
export function registerDeliveries(
  jobs: Record<string, unknown>[],
  tokens: string[],
  activeDeliveries: Set<ActiveDelivery>
): ActiveDelivery[] {
  const created: ActiveDelivery[] = [];
  for (let i = 0; i < jobs.length; i++) {
    const delivery: ActiveDelivery = {
      id: String(jobs[i].id),
      token: tokens[i] ?? '',
      cancelled: false,
      handledExternally: false,
    };
    activeDeliveries.add(delivery);
    created.push(delivery);
  }
  return created;
}

/** Emit an error on `emitter` only when listened, isolating throwing listeners. */
export function emitWorkerError(emitter: EventEmitter, err: unknown): void {
  if (emitter.listenerCount('error') === 0) return;
  const error = err instanceof Error ? err : new Error(String(err));
  try {
    emitter.emit('error', error);
  } catch {
    // Isolate throwing error listeners from background loops.
  }
}

/** Emit a non-error worker event while isolating throwing user listeners. */
export function emitWorkerEvent(emitter: EventEmitter, event: string, args: unknown[]): void {
  try {
    emitter.emit(event, ...args);
  } catch (err) {
    if (event !== 'error') emitWorkerError(emitter, err);
  }
}

/** Compute next pull-loop retry delay and updated reconnect backoff index. */
export function nextPollErrorBackoff(
  err: unknown,
  backoffIdx: number
): { delayMs: number; nextIdx: number; needsReregister: boolean } {
  const isTransport = err instanceof ConnectionClosedError || err instanceof CommandTimeoutError;
  if (!isTransport) return { delayMs: 200, nextIdx: backoffIdx, needsReregister: false };
  const idx = Math.min(backoffIdx, RECONNECT_BACKOFF_MS.length - 1);
  return {
    delayMs: RECONNECT_BACKOFF_MS[idx],
    nextIdx: backoffIdx + 1,
    needsReregister: err instanceof ConnectionClosedError,
  };
}

/** Run a user processor isolated from settlement errors, preserving `undefined`/`null` results. */
export async function invokeProcessor<T, R>(
  processor: Processor<T, R>,
  job: Job<T>
): Promise<{ failed: false; result: R } | { failed: true; error: unknown }> {
  try {
    return { failed: false, result: await processor(job) };
  } catch (error) {
    return { failed: true, error };
  }
}

/** Check whether the worker must re-register before polling on the current connection. */
export function needsWorkerRegistration(state: {
  registeredGeneration: number;
  needsReregister: boolean;
  registeredOnConnected: boolean;
  isConnected: boolean;
  generation: number;
}): boolean {
  return (
    state.registeredGeneration < 0 ||
    state.needsReregister ||
    (state.registeredOnConnected && !state.isConnected) ||
    state.generation !== state.registeredGeneration
  );
}

/** Enqueue a completed delivery on an AckBatcher and flush immediately if stopping. */
export function enqueueBatchedAck(
  batcher: AckBatcher,
  id: string,
  token: string,
  result: unknown,
  stopped: boolean,
  onSettled: (err?: unknown, applied?: boolean) => void
): void {
  batcher.add({ id, token, result, onSettled });
  if (stopped) void batcher.flush();
}
