/**
 * WorkerHeartbeat - Heartbeat sending for TCP worker connections
 * Sends periodic heartbeats to keep locks alive and prevent stall detection
 */

import type { EventEmitter } from 'node:events';
import { safeTimeout, type SafeTimer } from '../../shared/timers';
import { safeEmitWorkerError } from './safeEmit';
import type { TcpConnection } from './types';

export interface HeartbeatDeps {
  readonly pulledJobIds: Set<string>;
  readonly jobTokens: Map<string, string>;
  readonly tcp: TcpConnection | null;
  readonly useLocks: boolean;
  readonly emitter: EventEmitter;
  /** True for a failure that is not reported (the Worker's own close rejecting it). */
  readonly isExpectedFailure?: (error: unknown) => boolean;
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

async function sendHeartbeatResult(
  deps: HeartbeatDeps,
  jobIds?: Iterable<string> | (() => Iterable<string>)
): Promise<boolean> {
  if (deps.pulledJobIds.size === 0 || !deps.tcp) return true;

  try {
    // Always take a fresh snapshot - avoids race with job start/complete
    const resolved = typeof jobIds === 'function' ? jobIds() : (jobIds ?? deps.pulledJobIds);
    const ids = Array.from(resolved);
    if (ids.length === 0) return true;

    let response: Record<string, unknown>;
    if (deps.useLocks) {
      // With locks: include tokens for lock renewal
      const tokens = ids.map((id) => deps.jobTokens.get(id) ?? '');
      response =
        ids.length === 1
          ? await deps.tcp.send({ cmd: 'JobHeartbeat', id: ids[0], token: tokens[0] || undefined })
          : await deps.tcp.send({ cmd: 'JobHeartbeatB', ids, tokens });
    } else {
      // Without locks: simple heartbeat for stall detection only
      response =
        ids.length === 1
          ? await deps.tcp.send({ cmd: 'JobHeartbeat', id: ids[0] })
          : await deps.tcp.send({ cmd: 'JobHeartbeatB', ids });
    }
    return response?.ok !== false;
  } catch (err) {
    if (isExpectedHeartbeatFailure(deps, err)) return false;
    safeEmitWorkerError(deps.emitter, attachHeartbeatContext(err));
    return false;
  }
}
