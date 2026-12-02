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
  await deps.store.ensureReady();
  deps.assertActive();

  const initial = await deps.store.get(executionId);
  if (!initial) throw new Error(`Execution "${executionId}" not found`);
  if (isSettledForWait(initial)) return initial;

  const deadline = timeoutMs > 0 ? clock().now() + timeoutMs : null;

  return await new Promise<Execution>((resolve, reject) => {
    let done = false;
    let checking = false;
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

    const checkStore = async (): Promise<void> => {
      if (done || checking) return;
      if (!deps.isActive()) {
        fail(new Error(`Workflow Engine closed while waiting for execution "${executionId}"`));
        return;
      }
      checking = true;
      try {
        const current = await deps.store.get(executionId);
        if (done) return;
        if (!current) {
          fail(new Error(`Execution "${executionId}" not found`));
          return;
        }
        if (isSettledForWait(current)) {
          finish(current);
          return;
        }
        if (deadline !== null && clock().now() >= deadline) {
          fail(
            new Error(
              `Timed out waiting for execution "${executionId}" after ${timeoutMs}ms (current state: "${current.state}")`
            )
          );
          return;
        }
      } catch (error) {
        fail(error);
        return;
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
        void checkStore();
        return;
      }
      deadlineTimer = clock().setTimeout(() => {
        deadlineTimer = null;
        if (done) return;
        if (deadline - clock().now() > 0) {
          armDeadline();
          return;
        }
        void checkStore();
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
