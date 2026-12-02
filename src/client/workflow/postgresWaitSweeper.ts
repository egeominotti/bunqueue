/**
 * Distributed `waitFor` / `sleep` timeout sweeper for PostgreSQL-backed workflow engines.
 *
 * When a Kubernetes pod parks an execution at a timed `waitFor` or durable `.sleep()`
 * and is later killed, its local `setTimeout` disappears. This sweeper periodically
 * claims due waits via `FOR UPDATE SKIP LOCKED` and enqueues their re-check `wf:step`
 * job onto the shared queue so any surviving replica drives wakeup or expiry.
 */

import type { Queue } from '../queue/queue';
import { clock, type TimerHandle } from './clock';
import type { WorkflowStoreBackend } from './storeBackend';
import type { StepJobData, WorkflowSweeperHealth } from './types';

const DEFAULT_SWEEP_BATCH = 50;
const RECHECK_BACKOFF_MS = 5_000;

export interface WaitSweeperDeps {
  store: WorkflowStoreBackend;
  queue: Queue;
  workflowNames: () => string[];
  isActive: () => boolean;
  intervalMs: number;
}

export class PostgresWaitSweeper {
  private timer: TimerHandle | null = null;
  private inFlight = false;
  private started = false;
  private stopped = false;
  private lastRunAt: number | null = null;
  private lastError: string | null = null;
  private processedCount = 0;

  constructor(private readonly deps: WaitSweeperDeps) {}

  start(): void {
    if (
      this.started ||
      this.stopped ||
      this.deps.intervalMs <= 0 ||
      !this.deps.store.claimExpiredWaits
    ) {
      return;
    }
    this.started = true;
    this.scheduleNext();
  }

  stop(): void {
    this.stopped = true;
    if (this.timer) {
      clock().clearTimeout(this.timer);
      this.timer = null;
    }
  }

  getHealth(): WorkflowSweeperHealth {
    return {
      enabled: this.deps.intervalMs > 0 && Boolean(this.deps.store.claimExpiredWaits),
      lastRunAt: this.lastRunAt,
      lastError: this.lastError,
      processedCount: this.processedCount,
    };
  }

  private scheduleNext(): void {
    if (this.stopped || !this.deps.isActive()) return;
    this.timer = clock().setTimeout(() => {
      this.timer = null;
      void this.tick();
    }, this.deps.intervalMs);
    this.timer.unref?.();
  }

  private async tick(): Promise<void> {
    if (this.stopped || this.inFlight || !this.deps.isActive()) return;
    const claimExpired = this.deps.store.claimExpiredWaits;
    if (!claimExpired) return;
    const names = this.deps.workflowNames();
    if (names.length === 0) {
      this.scheduleNext();
      return;
    }

    this.inFlight = true;
    try {
      const due = await claimExpired.call(
        this.deps.store,
        names,
        RECHECK_BACKOFF_MS,
        DEFAULT_SWEEP_BATCH
      );
      this.lastRunAt = clock().now();
      this.lastError = null;
      for (const item of due) {
        if (this.stopped || !this.deps.isActive()) break;
        const payload: StepJobData = {
          executionId: item.executionId,
          workflowName: item.workflowName,
          nodeIndex: item.nodeIndex,
        };
        try {
          await this.deps.queue.add('wf:step', payload as unknown as Record<string, unknown>);
          this.processedCount++;
        } catch (err) {
          this.lastError = err instanceof Error ? err.message : String(err);
          break;
        }
      }
    } catch (err) {
      this.lastRunAt = clock().now();
      this.lastError = err instanceof Error ? err.message : String(err);
    } finally {
      this.inFlight = false;
      this.scheduleNext();
    }
  }
}
