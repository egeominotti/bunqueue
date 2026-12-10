/**
 * Interruptible wait and deadline-watchdog lease renewal helpers for PostgreSQL workflow leases.
 *
 * The local expiry watchdog (`expiryTimer`) guarantees a pod self-fences and aborts
 * `ctx.signal` the millisecond its last confirmed `lease_until` elapses, even if an
 * in-flight renewal SQL query is hung indefinitely on a silently blackholed TCP socket.
 */

import type { SQL } from 'bun';
import { clampTimerDelay } from '../../shared/timers';
import { clock, type TimerHandle } from './clock';
import { readLeaseActive, renewLeaseToken, updateExecutionFenced } from './postgresLeaseSql';
import { WorkflowLeaseLostError, type StoreCompensationClaim } from './storeBackend';
import type { Execution } from './types';

export interface RemoteLeaseWaitDeps {
  sql: SQL;
  namespace: string;
  leaseDurationMs: number;
  isClosed: () => boolean;
  timers: Set<TimerHandle>;
  pendingWaiters: Set<() => void>;
}

/** Poll until a remote pod clears or expires its lease on `executionId`, or shutdown interrupts. */
export async function waitForRemoteLeaseClear(
  deps: RemoteLeaseWaitDeps,
  executionId: string
): Promise<void> {
  const basePollMs = Math.min(100, Math.max(25, Math.floor(deps.leaseDurationMs / 10)));
  let errorBackoffMs = basePollMs;
  while (!deps.isClosed()) {
    let state: { exists: boolean; active: boolean };
    try {
      state = await readLeaseActive(deps.sql, deps.namespace, executionId);
      errorBackoffMs = basePollMs;
    } catch {
      if (deps.isClosed()) return;
      await sleepInterruptible(deps, errorBackoffMs);
      errorBackoffMs = Math.min(1_000, errorBackoffMs * 2);
      continue;
    }
    if (!state.exists || !state.active) return;
    await sleepInterruptible(deps, basePollMs);
  }
}

function sleepInterruptible(deps: RemoteLeaseWaitDeps, ms: number): Promise<void> {
  if (deps.isClosed()) return Promise.resolve();
  return new Promise<void>((resolve) => {
    let done = false;
    const finish = (): void => {
      if (done) return;
      done = true;
      deps.pendingWaiters.delete(finish);
      deps.timers.delete(timer);
      clock().clearTimeout(timer);
      resolve();
    };
    const timer = clock().setTimeout(finish, ms);
    timer.unref?.();
    deps.timers.add(timer);
    deps.pendingWaiters.add(finish);
  });
}

export interface LeaseRenewalDeps {
  sql: SQL;
  namespace: string;
  executionId: string;
  token: string;
  leaseDurationMs: number;
  initialLeaseUntil: number;
  isClosed: () => boolean;
  isReleased: () => boolean;
  timers: Set<TimerHandle>;
  onLeaseLost?: () => void;
}

/**
 * Start periodic PostgreSQL lease heartbeats paired with an independent local
 * deadline watchdog that fires `onLeaseLost` immediately when `leaseExpiresAt`
 * passes without a confirmed renewal (including during silent TCP blackholes).
 */
export function startLeaseRenewalWithWatchdog(deps: LeaseRenewalDeps): () => void {
  const intervalMs = Math.max(100, Math.floor(deps.leaseDurationMs / 3));
  let leaseExpiresAt = deps.initialLeaseUntil;
  let renewTimer: TimerHandle | null = null;
  let expiryTimer: TimerHandle | null = null;
  let stopped = false;

  const clearTimer = (handle: TimerHandle | null): null => {
    if (handle) {
      clock().clearTimeout(handle);
      deps.timers.delete(handle);
    }
    return null;
  };

  const triggerLeaseLost = (): void => {
    if (stopped || deps.isClosed() || deps.isReleased()) return;
    stopped = true;
    renewTimer = clearTimer(renewTimer);
    expiryTimer = clearTimer(expiryTimer);
    deps.onLeaseLost?.();
  };

  const armExpiryWatchdog = (): void => {
    expiryTimer = clearTimer(expiryTimer);
    if (stopped || deps.isClosed() || deps.isReleased()) return;
    const remaining = leaseExpiresAt - clock().now();
    if (remaining <= 0) {
      triggerLeaseLost();
      return;
    }
    const handle = clock().setTimeout(() => {
      deps.timers.delete(handle);
      if (expiryTimer === handle) expiryTimer = null;
      if (stopped || deps.isClosed() || deps.isReleased()) return;
      if (clock().now() >= leaseExpiresAt) {
        triggerLeaseLost();
      } else {
        // Chunked timer woke early on a >24.8-day lease; re-arm for the remainder.
        armExpiryWatchdog();
      }
    }, clampTimerDelay(remaining));
    handle.unref?.();
    expiryTimer = handle;
    deps.timers.add(handle);
  };

  const scheduleRenewal = (delayMs = intervalMs): void => {
    if (stopped || deps.isClosed() || deps.isReleased()) return;
    const handle = clock().setTimeout(() => {
      deps.timers.delete(handle);
      if (renewTimer === handle) renewTimer = null;
      if (stopped || deps.isClosed() || deps.isReleased()) return;
      const localBefore = clock().now();
      renewLeaseToken(deps.sql, deps.namespace, deps.executionId, deps.token, deps.leaseDurationMs)
        .then((renewed) => {
          if (stopped || deps.isClosed() || deps.isReleased()) return;
          if (renewed) {
            leaseExpiresAt = localBefore + deps.leaseDurationMs;
            armExpiryWatchdog();
            scheduleRenewal();
          } else {
            triggerLeaseLost();
          }
        })
        .catch(() => {
          if (stopped || deps.isClosed() || deps.isReleased()) return;
          const remaining = leaseExpiresAt - clock().now();
          if (remaining <= 0) {
            triggerLeaseLost();
          } else {
            const retryDelay = Math.max(
              50,
              Math.min(intervalMs, Math.min(500, Math.floor(remaining / 3)))
            );
            scheduleRenewal(retryDelay);
          }
        });
    }, delayMs);
    handle.unref?.();
    renewTimer = handle;
    deps.timers.add(handle);
  };

  armExpiryWatchdog();
  scheduleRenewal();

  return () => {
    stopped = true;
    renewTimer = clearTimer(renewTimer);
    expiryTimer = clearTimer(expiryTimer);
  };
}

export interface PostgresCompLeaseDeps {
  sql: SQL;
  namespace: string;
  executionId: string;
  token: string;
  startRenewal: (isReleased: () => boolean, onLeaseLost: () => void) => () => void;
  releaseToken: () => Promise<void>;
  releaseLocal: () => void;
}

/** Compensation lease handle with fenced writes and watchdog-driven abort. */
export function createPostgresCompensationLease(
  deps: PostgresCompLeaseDeps
): Extract<StoreCompensationClaim, { kind: 'acquired' }> {
  const { sql, namespace, executionId, token } = deps;
  let released = false;
  let dbLeaseCleared = false;
  let stopHeartbeat: () => void = () => undefined;
  const leaseAbort = new AbortController();
  const handleLeaseLost = (): void => {
    if (!leaseAbort.signal.aborted) leaseAbort.abort(new WorkflowLeaseLostError(executionId));
  };
  stopHeartbeat = deps.startRenewal(() => released, handleLeaseLost);

  return {
    kind: 'acquired',
    signal: leaseAbort.signal,
    update: async (exec: Execution, releaseLease = false) => {
      if (leaseAbort.signal.aborted) throw leaseAbort.signal.reason;
      if (released || dbLeaseCleared) throw new WorkflowLeaseLostError(executionId);
      try {
        await updateExecutionFenced(sql, namespace, exec, token, releaseLease);
        if (releaseLease) {
          dbLeaseCleared = true;
          stopHeartbeat();
        }
      } catch (err) {
        if (err instanceof WorkflowLeaseLostError) handleLeaseLost();
        throw err;
      }
    },
    release: async () => {
      if (released) return;
      released = true;
      stopHeartbeat();
      try {
        if (!dbLeaseCleared) await deps.releaseToken();
      } finally {
        deps.releaseLocal();
      }
    },
  };
}
