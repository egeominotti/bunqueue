/**
 * Distributed orphan & expired-lease recovery sweeper for PostgreSQL workflow engines.
 *
 * Automatically heals executions stranded by a killed Kubernetes pod without requiring
 * manual `engine.recover()` calls:
 * - `running` rows whose lease expired (`lease_until <= now`) or that remained unleased
 *   past `orphanGraceMs` (crash between `save`/`advanceAndRelease` and `enqueue`) are
 *   claimed with `FOR UPDATE SKIP LOCKED` and re-enqueued onto the step queue;
 * - `compensating` or `failed`/`cancelled` (`needs_rollback = TRUE`) rows without an
 *   active lease are driven through `recoverCompensation` (which acquires a DB
 *   compensation lease so at most one replica unwinds each execution).
 */

import type { Queue } from '../queue/queue';
import { clock, type TimerHandle } from './clock';
import type { PostgresWorkflowStore } from './postgresStore';
import type { Execution, StepJobData, WorkflowSweeperHealth } from './types';

const RUNNING_BATCH_LIMIT = 50;
const COMP_BATCH_LIMIT = 25;

export interface RecoverySweeperDeps {
  store: PostgresWorkflowStore;
  queue: Queue;
  workflowNames: () => string[];
  isActive: () => boolean;
  recoverCompensation: (exec: Execution) => Promise<boolean>;
  intervalMs: number;
  orphanGraceMs: number;
}

export class PostgresRecoverySweeper {
  private timer: TimerHandle | null = null;
  private inFlightPromise: Promise<void> | null = null;
  private started = false;
  private stopped = false;
  private lastRunAt: number | null = null;
  private lastError: string | null = null;
  private processedCount = 0;

  constructor(private readonly deps: RecoverySweeperDeps) {}

  start(): void {
    if (this.started || this.stopped || this.deps.intervalMs <= 0) return;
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

  async drain(): Promise<void> {
    await this.inFlightPromise;
  }

  getHealth(): WorkflowSweeperHealth {
    return {
      enabled: this.deps.intervalMs > 0,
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

  private tick(): Promise<void> {
    if (this.stopped || this.inFlightPromise || !this.deps.isActive()) return Promise.resolve();
    const names = this.deps.workflowNames();
    if (names.length === 0) {
      this.scheduleNext();
      return Promise.resolve();
    }

    const run = this.runTick(names).finally(() => {
      if (this.inFlightPromise === run) this.inFlightPromise = null;
      this.scheduleNext();
    });
    this.inFlightPromise = run;
    return run;
  }

  private async runTick(names: readonly string[]): Promise<void> {
    try {
      const orphanedRunning = await this.deps.store.claimOrphanedRunning(
        names,
        this.deps.orphanGraceMs,
        RUNNING_BATCH_LIMIT
      );
      this.lastRunAt = clock().now();
      this.lastError = null;

      for (const item of orphanedRunning) {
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

      if (this.stopped || !this.deps.isActive()) return;
      const orphanedComps = await this.deps.store.listOrphanedCompensations(
        names,
        this.deps.orphanGraceMs,
        COMP_BATCH_LIMIT
      );
      for (const exec of orphanedComps) {
        if (this.stopped || !this.deps.isActive()) break;
        try {
          const ran = await this.deps.recoverCompensation(exec);
          if (ran) this.processedCount++;
        } catch (err) {
          this.lastError = err instanceof Error ? err.message : String(err);
        }
      }
    } catch (err) {
      this.lastRunAt = clock().now();
      this.lastError = err instanceof Error ? err.message : String(err);
    }
  }
}
