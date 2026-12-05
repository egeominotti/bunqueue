/**
 * Event-driven + store-polled completion waiter for workflow executions.
 *
 * Works across both SQLite single-process engines (instant wake via emitter)
 * and PostgreSQL multi-pod deployments (poll fallback catches completion driven
 * by another Kubernetes replica).
 */

import { clampTimerDelay } from '../../shared/timers';
import { clock, type TimerHandle } from './clock';
import type { WorkflowEmitter } from './emitter';
import { isTransientWorkflowPgError } from './postgresConfig';
import type { WorkflowStoreBackend } from './storeBackend';
import type { Execution, WaitForCompletionOptions, WorkflowEventListener } from './types';

const DEFAULT_TIMEOUT_MS = 300_000;
const DEFAULT_POLL_MS = 100;

/**
 * True when the execution has finished both forward work AND any owed saga rollback
 * (or parked in `compensation-stuck` for operator action).
 */
function isSettledForWait(exec: Execution): boolean {
  if (exec.state === 'completed' || exec.state === 'compensation-stuck') return true;
  if (exec.state === 'failed' || exec.state === 'cancelled') {
    return exec.rollbackStatus !== undefined;
  }
  return false;
}

export interface WaitCompletionDeps {
  store: WorkflowStoreBackend;
  emitter: WorkflowEmitter | null;
  assertActive: () => void;
  isActive: () => boolean;
}

export async function waitForWorkflowCompletion(
  deps: WaitCompletionDeps,
  executionId: string,
  options: WaitForCompletionOptions = {}
): Promise<Execution> {
  const timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_MS;
  if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
    throw new RangeError('waitForCompletion "timeoutMs" must be a finite number >= 0');
  }
  if (!Number.isFinite(pollIntervalMs) || pollIntervalMs <= 0) {
    throw new RangeError('waitForCompletion "pollIntervalMs" must be a finite number > 0');
  }

  deps.assertActive();

  const deadline = timeoutMs > 0 ? clock().now() + timeoutMs : null;

  return await new Promise<Execution>((resolve, reject) => {
    let done = false;
    let checking = false;
    let storeReady = false;
    let lastState: string | undefined;
    let lastTransientError: unknown = null;
    let pollTimer: TimerHandle | null = null;
    let deadlineTimer: TimerHandle | null = null;

    const cleanup = (): void => {
      if (pollTimer) {
        clock().clearTimeout(pollTimer);
        pollTimer = null;
      }
      if (deadlineTimer) {
        clock().clearTimeout(deadlineTimer);
        deadlineTimer = null;
      }
      deps.emitter?.offAny(onEvent);
    };

    const finish = (value: Execution): void => {
      if (done) return;
      done = true;
      cleanup();
      resolve(value);
    };

    const fail = (error: unknown): void => {
      if (done) return;
      done = true;
      cleanup();
      reject(error instanceof Error ? error : new Error(String(error)));
    };

    const failTimeout = (state = lastState): void => {
      if (lastTransientError !== null) {
        const detail =
          lastTransientError instanceof Error
            ? lastTransientError.message
            : String(lastTransientError);
        fail(
          new Error(
            `Timed out waiting for execution "${executionId}" after ${timeoutMs}ms (last transient store error: ${detail})`,
            { cause: lastTransientError }
          )
        );
        return;
      }
      const stateInfo = state ? ` (current state: "${state}")` : '';
      fail(
        new Error(
          `Timed out waiting for execution "${executionId}" after ${timeoutMs}ms${stateInfo}`
        )
      );
    };

    const checkStore = async (): Promise<void> => {
      if (done || checking) return;
      if (!deps.isActive()) {
        fail(new Error(`Workflow Engine closed while waiting for execution "${executionId}"`));
        return;
      }
      checking = true;
      try {
        if (!storeReady) {
          await deps.store.ensureReady();
          if (done) return;
          storeReady = true;
        }
        const current = await deps.store.get(executionId);
        if (done) return;
        lastTransientError = null;
        if (!current) {
          fail(new Error(`Execution "${executionId}" not found`));
          return;
        }
        lastState = current.state;
        if (isSettledForWait(current)) {
          finish(current);
          return;
        }
        if (deadline !== null && clock().now() >= deadline) {
          failTimeout(current.state);
          return;
        }
      } catch (error) {
        if (!done && isTransientWorkflowPgError(error)) {
          lastTransientError = error;
          if (!deps.isActive()) {
            fail(new Error(`Workflow Engine closed while waiting for execution "${executionId}"`));
            return;
          }
          if (deadline !== null && clock().now() >= deadline) {
            failTimeout();
            return;
          }
        } else {
          fail(error);
          return;
        }
      } finally {
        checking = false;
      }
      schedulePoll();
    };

    const schedulePoll = (): void => {
      if (done) return;
      if (pollTimer) clock().clearTimeout(pollTimer);
      const delay =
        deadline !== null
          ? Math.max(1, Math.min(pollIntervalMs, deadline - clock().now()))
          : pollIntervalMs;
      pollTimer = clock().setTimeout(() => {
        pollTimer = null;
        void checkStore();
      }, clampTimerDelay(delay));
      pollTimer.unref?.();
    };

    const armDeadline = (): void => {
      if (done || deadline === null) return;
      const remaining = deadline - clock().now();
      if (remaining <= 0) {
        failTimeout();
        return;
      }
      deadlineTimer = clock().setTimeout(() => {
        deadlineTimer = null;
        if (done) return;
        if (deadline - clock().now() > 0) {
          armDeadline();
          return;
        }
        failTimeout();
      }, clampTimerDelay(remaining));
      deadlineTimer.unref?.();
    };

    const onEvent: WorkflowEventListener = (event) => {
      if (done || event.executionId !== executionId) return;
      if (
        event.type === 'workflow:completed' ||
        event.type === 'workflow:failed' ||
        event.type === 'workflow:cancelled' ||
        event.type === 'compensation:completed' ||
        event.type === 'compensation:failed' ||
        event.type === 'compensation:skipped'
      ) {
        void checkStore();
      }
    };

    deps.emitter?.onAny(onEvent);
    armDeadline();
    schedulePoll();
    void checkStore();
  });
}
