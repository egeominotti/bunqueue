/**
 * WorkerHeartbeat - Heartbeat sending for TCP worker connections
 * Sends periodic heartbeats to keep locks alive and prevent stall detection
 */

import type { EventEmitter } from 'node:events';
import { safeTimeout, type SafeTimer } from '../../shared/timers';
import { isDefinitiveLeaseRejection, partitionUniqueBatches } from './heartbeatFence';
import { safeEmitWorkerError, safeEmitWorkerEvent } from './safeEmit';
import type { TcpConnection } from './types';

export interface HeartbeatEntry {
  readonly id: string;
  readonly generation: number;
  readonly token?: string;
}

export interface HeartbeatOutcome {
  readonly renewed: string[];
  readonly failed: string[];
}

export interface HeartbeatDeps {
  readonly pulledJobIds: Set<string>;
  readonly jobTokens: Map<string, string>;
  readonly tcp: TcpConnection | null;
  readonly useLocks: boolean;
  readonly emitter: EventEmitter;
  /** True for a failure that is not reported (the Worker's own close rejecting it). */
  readonly isExpectedFailure?: (error: unknown) => boolean;
  /** Snapshot renewable deliveries with per-delivery generation fencing. */
  readonly snapshotDeliveries?: (ids: Iterable<string>) => HeartbeatEntry[];
  /** Apply delivery-fenced renewal/rejection results (at-most-once lockLost marking). */
  readonly settleOutcome?: (
    entries: readonly HeartbeatEntry[],
    staleIds: ReadonlySet<string>
  ) => HeartbeatOutcome;
}

/** Recompute eligible delivery IDs on each tick, including after a pause or resume. */
export function startHeartbeat(
  deps: HeartbeatDeps,
  intervalMs: number,
  jobIds?: () => Iterable<string>
): SafeTimer {
  if (typeof intervalMs === 'number' && intervalMs <= 0) {
    throw new RangeError(`startHeartbeat interval must be greater than 0 ms (got ${intervalMs})`);
  }

  let stopped = false;
  let refed = true;
  let current: SafeTimer | null = null;

  const arm = (delayMs: number): void => {
    if (stopped) return;
    current = safeTimeout(tick, delayMs);
    if (!refed) current.unref();
  };

  const tick = (): void => {
    current = null;
    if (stopped) return;
    const startedAt = performance.now();
    void sendHeartbeatResult(deps, jobIds).then(
      (ok) => {
        if (stopped) return;
        const elapsed = Math.max(0, performance.now() - startedAt);
        const nextDelay = ok ? Math.max(0, intervalMs - elapsed) : intervalMs;
        arm(nextDelay);
      },
      () => {
        if (!stopped) arm(intervalMs);
      }
    );
  };

  arm(intervalMs);

  const handle: SafeTimer = {
    clear(): void {
      stopped = true;
      current?.clear();
      current = null;
    },
    ref(): SafeTimer {
      refed = true;
      current?.ref();
      return handle;
    },
    unref(): SafeTimer {
      refed = false;
      current?.unref();
      return handle;
    },
  };
  return handle;
}

export async function sendHeartbeat(
  deps: HeartbeatDeps,
  jobIds: Iterable<string> = deps.pulledJobIds
): Promise<void> {
  await sendHeartbeatResult(deps, jobIds);
}

function isExpectedHeartbeatFailure(deps: HeartbeatDeps, err: unknown): boolean {
  if (!deps.isExpectedFailure) return false;
  try {
    return deps.isExpectedFailure(err);
  } catch {
    return false;
  }
}

function attachHeartbeatContext(err: unknown): Error & { context: 'heartbeat' } {
  const error = err instanceof Error ? err : new Error(String(err));
  try {
    return Object.assign(error, { context: 'heartbeat' as const });
  } catch {
    const wrapped = new Error(error.message, { cause: error });
    wrapped.name = error.name;
    if (error.stack) wrapped.stack = error.stack;
    return Object.assign(wrapped, { context: 'heartbeat' as const });
  }
}

export function emitHeartbeatEvents(emitter: EventEmitter, outcome: HeartbeatOutcome): void {
  if (outcome.failed.length > 0) {
    safeEmitWorkerEvent(
      emitter,
      'lockRenewalFailed',
      'lockRenewalFailed-listener',
      outcome.failed[0],
      outcome.failed
    );
  }
  if (outcome.renewed.length > 0) {
    safeEmitWorkerEvent(emitter, 'locksRenewed', 'locksRenewed-listener', outcome.renewed[0], {
      count: outcome.renewed.length,
      jobIds: outcome.renewed,
    });
  }
}

export function runEmbeddedHeartbeatTick(
  entries: readonly HeartbeatEntry[],
  useLocks: boolean,
  renew: (id: string, token?: string) => boolean,
  settle: (entries: readonly HeartbeatEntry[], staleIds: ReadonlySet<string>) => HeartbeatOutcome,
  emitter: EventEmitter
): void {
  if (entries.length === 0) return;
  const staleIds = new Set<string>();
  for (const entry of entries) {
    if (!renew(entry.id, useLocks ? entry.token : undefined)) {
      staleIds.add(entry.id);
    }
  }
  emitHeartbeatEvents(emitter, settle(entries, staleIds));
}

function defaultSnapshot(deps: HeartbeatDeps, ids: Iterable<string>): HeartbeatEntry[] {
  const entries: HeartbeatEntry[] = [];
  for (const id of ids) {
    entries.push({
      id,
      generation: 0,
      token: deps.useLocks ? deps.jobTokens.get(id) : undefined,
    });
  }
  return entries;
}

function defaultSettle(
  deps: HeartbeatDeps,
  entries: readonly HeartbeatEntry[],
  staleIds: ReadonlySet<string>
): HeartbeatOutcome {
  const renewed: string[] = [];
  const failed: string[] = [];
  for (const entry of entries) {
    if (!deps.pulledJobIds.has(entry.id)) continue;
    if (
      deps.useLocks &&
      entry.token !== undefined &&
      deps.jobTokens.get(entry.id) !== entry.token
    ) {
      continue;
    }
    if (staleIds.has(entry.id)) failed.push(entry.id);
    else renewed.push(entry.id);
  }
  return { renewed, failed };
}

/** Extract stale job IDs from a `JobHeartbeatB` response, or `null` when an older broker omitted `stale`. */
export function parseBatchStaleIds(
  response: Record<string, unknown>,
  ids: readonly string[]
): Set<string> | null {
  const payload =
    response.data && typeof response.data === 'object'
      ? (response.data as Record<string, unknown>)
      : response;
  if (Array.isArray(payload.stale)) {
    return new Set(payload.stale.map(String));
  }
  const count = typeof payload.count === 'number' ? payload.count : undefined;
  if (count !== undefined && count < ids.length) {
    return null; // Older broker: caller probes individually.
  }
  return new Set();
}

async function probeStaleEntries(
  tcp: TcpConnection,
  entries: readonly HeartbeatEntry[],
  useLocks: boolean
): Promise<Set<string>> {
  const staleIds = new Set<string>();
  for (const entry of entries) {
    const cmd = useLocks
      ? { cmd: 'JobHeartbeat', id: entry.id, token: entry.token || undefined }
      : { cmd: 'JobHeartbeat', id: entry.id };
    const res = await tcp.send(cmd);
    if (res?.ok !== true) {
      if (isDefinitiveLeaseRejection(res?.error)) staleIds.add(entry.id);
      else throw new Error(typeof res?.error === 'string' ? res.error : 'JobHeartbeat failed');
    }
  }
  return staleIds;
}

async function sendHeartbeatResult(
  deps: HeartbeatDeps,
  jobIds?: Iterable<string> | (() => Iterable<string>)
): Promise<boolean> {
  if (deps.pulledJobIds.size === 0 || !deps.tcp) return true;

  try {
    // Always take a fresh snapshot - avoids race with job start/complete
    const resolved = typeof jobIds === 'function' ? jobIds() : (jobIds ?? deps.pulledJobIds);
    const entries = deps.snapshotDeliveries
      ? deps.snapshotDeliveries(resolved)
      : defaultSnapshot(deps, resolved);
    if (entries.length === 0) return true;

    let allOk = true;
    for (const chunk of partitionUniqueBatches(entries, (entry) => entry.id)) {
      const ids = chunk.map((entry) => entry.id);
      const tokens = deps.useLocks ? chunk.map((entry) => entry.token ?? '') : undefined;
      const response =
        chunk.length === 1
          ? await deps.tcp.send(
              deps.useLocks
                ? { cmd: 'JobHeartbeat', id: ids[0], token: tokens![0] || undefined }
                : { cmd: 'JobHeartbeat', id: ids[0] }
            )
          : await deps.tcp.send(
              deps.useLocks ? { cmd: 'JobHeartbeatB', ids, tokens } : { cmd: 'JobHeartbeatB', ids }
            );

      let staleIds: Set<string>;
      if (chunk.length === 1) {
        if (response?.ok !== true) {
          if (!isDefinitiveLeaseRejection(response?.error)) {
            throw new Error(
              typeof response?.error === 'string' ? response.error : 'JobHeartbeat failed'
            );
          }
          staleIds = new Set([ids[0]]);
          allOk = false;
        } else {
          staleIds = new Set();
        }
      } else {
        if (response?.ok !== true) {
          throw new Error(
            typeof response?.error === 'string' ? response.error : 'JobHeartbeatB failed'
          );
        }
        const parsed = parseBatchStaleIds(response ?? {}, ids);
        staleIds =
          parsed !== null ? parsed : await probeStaleEntries(deps.tcp, chunk, deps.useLocks);
      }

      const outcome = deps.settleOutcome
        ? deps.settleOutcome(chunk, staleIds)
        : defaultSettle(deps, chunk, staleIds);
      emitHeartbeatEvents(deps.emitter, outcome);
    }
    return allOk;
  } catch (err) {
    if (isExpectedHeartbeatFailure(deps, err)) return false;
    safeEmitWorkerError(deps.emitter, attachHeartbeatContext(err));
    return false;
  }
}
