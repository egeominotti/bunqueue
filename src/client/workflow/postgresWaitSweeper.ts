/**
 * Distributed `waitFor` timeout sweeper for PostgreSQL-backed workflow engines.
 *
 * When a Kubernetes pod parks an execution at a timed `waitFor` and is later killed,
 * its local `setTimeout` disappears. This sweeper periodically claims due waits via
 * `FOR UPDATE SKIP LOCKED` and enqueues their re-check `wf:step` job onto the shared
 * queue so any surviving replica drives timeout expiry and saga compensation.
 */

import type { Queue } from '../queue/queue';
import { clock, type TimerHandle } from './clock';
import type { WorkflowStoreBackend } from './storeBackend';
import type { StepJobData } from './types';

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
  private stopped = false;

  constructor(private readonly deps: WaitSweeperDeps) {}

  start(): void {
    if (this.stopped || this.deps.intervalMs <= 0 || !this.deps.store.claimExpiredWaits) return;
    this.scheduleNext();
  }

  stop(): void {
    this.stopped = true;
    if (this.timer) {
      clock().clearTimeout(this.timer);
      this.timer = null;
    }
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
      for (const item of due) {
        if (this.stopped || !this.deps.isActive()) break;
        const payload: StepJobData = {
          executionId: item.executionId,
          workflowName: item.workflowName,
          nodeIndex: item.nodeIndex,
        };
        try {
          await this.deps.queue.add('wf:step', payload as unknown as Record<string, unknown>);
        } catch {
          // Broker unavailable; stop this batch so sweeps do not stall sequentially
          // for due.length * commandTimeout. Remaining rows retry after RECHECK_BACKOFF_MS.
          break;
        }
      }
    } catch {
      // Transient DB unavailability retries on the next tick.
    } finally {
      this.inFlight = false;
      this.scheduleNext();
    }
  }
}
