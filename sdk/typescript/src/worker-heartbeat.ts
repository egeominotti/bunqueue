/** Abortable wait and heartbeat dispatch helpers for legacy Worker. */

import type { EventEmitter } from 'node:events';
import type { AckBatcher } from './ack-batcher.js';
import { AuthError, CommandError, CommandTimeoutError, ConnectionClosedError } from './errors.js';
import { compact } from './frame.js';
import type { Job } from './job.js';
import { hasActiveKeepJobs, type KeepJobsPolicy } from './keep-jobs.js';
import { type SafeTimer, safeInterval, safeTimeout } from './timing.js';
import { MAX_BATCH_COMMAND_ITEMS } from './validation.js';
import { type RawHeartbeatCall, renewDeliveryChunk } from './worker-lock-renewal.js';
import {
  type ActiveDelivery,
  jitteredBackoff,
  type Processor,
  reconnectDelayMs,
} from './worker-types.js';

export type WorkerSafeCall = (
  command: Record<string, unknown> & { cmd: string },
  onError?: (err: unknown) => void
) => Promise<boolean>;

export interface HeartbeatContext {
  readonly workerId: string;
  readonly activeDeliveries: ReadonlySet<ActiveDelivery>;
  readonly isStopped: () => boolean;
  readonly getProcessed: () => number;
  readonly getFailed: () => number;
  readonly safeCall: WorkerSafeCall;
  readonly call?: RawHeartbeatCall;
  readonly onError?: (err: unknown) => void;
  readonly onWorkerNotFound?: () => void;
  readonly onLockRenewalFailed?: (jobIds: string[]) => void;
  readonly onLocksRenewed?: (jobIds: string[]) => void;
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
  let activeJobs = 0;
  for (const d of ctx.activeDeliveries) {
    if (!d.handledExternally) activeJobs += 1;
  }
  await ctx.safeCall(
    {
      cmd: 'Heartbeat',
      id: ctx.workerId,
      activeJobs,
      processed: ctx.getProcessed(),
      failed: ctx.getFailed(),
    },
    (err) => {
      if (err instanceof CommandError && /worker not found/i.test(err.message)) {
        ctx.onWorkerNotFound?.();
      }
    }
  );
  if (ctx.isStopped() || ctx.activeDeliveries.size === 0) return;
  const deliveries: ActiveDelivery[] = [];
  for (const d of ctx.activeDeliveries) {
    if (!d.handledExternally && !d.lockLost && d.token.length > 0) deliveries.push(d);
  }
  if (deliveries.length === 0) return;
  for (let i = 0; i < deliveries.length; i += MAX_BATCH_COMMAND_ITEMS) {
    if (ctx.isStopped()) return;
    const chunk = deliveries.slice(i, i + MAX_BATCH_COMMAND_ITEMS);
    if (ctx.call) {
      await renewDeliveryChunk(
        chunk,
        ctx.activeDeliveries,
        ctx.call,
        ctx.isStopped,
        ctx.onError ?? (() => {}),
        ctx.onLockRenewalFailed,
        ctx.onLocksRenewed
      );
    } else {
      await ctx.safeCall({
        cmd: 'JobHeartbeatB',
        ids: chunk.map((d) => d.id),
        tokens: chunk.map((d) => d.token),
      });
    }
  }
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

/** Build a single-job ACK command, preserving `null` results while omitting `undefined`. */
export function buildAckCommand(
  id: string,
  token: string,
  result: unknown,
  removeOnComplete?: KeepJobsPolicy
): Record<string, unknown> & { cmd: string } {
  return compact({
    cmd: 'ACK',
    id,
    token,
    ...(result !== undefined ? { result } : {}),
    ...(hasActiveKeepJobs(removeOnComplete) ? { removeOnComplete } : {}),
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
  const isReconnect =
    err instanceof ConnectionClosedError ||
    err instanceof CommandTimeoutError ||
    err instanceof AuthError;
  if (!isReconnect) {
    return { delayMs: jitteredBackoff(200), nextIdx: backoffIdx, needsReregister: false };
  }
  return {
    delayMs: reconnectDelayMs(backoffIdx),
    nextIdx: backoffIdx + 1,
    needsReregister: err instanceof ConnectionClosedError || err instanceof AuthError,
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
  onSettled: (err?: unknown, applied?: boolean) => void,
  removeOnComplete?: KeepJobsPolicy
): void {
  batcher.add({ id, token, result, removeOnComplete, onSettled });
  if (stopped) void batcher.flush();
}
