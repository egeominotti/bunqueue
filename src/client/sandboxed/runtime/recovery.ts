import type { Job as DomainJob } from '../../../domain/types/job';
import { safeInterval } from '../../../shared/timers';
import { isClientClosedError } from '../../tcp/errors';
import type { Job } from '../../types';
import { partitionUniqueBatches } from '../../worker/heartbeatFence';
import { emitHeartbeatEvents } from '../../worker/workerHeartbeat';
import type { WorkerProcess } from '../types';
import { SandboxedDispatch } from './dispatch';
import { buildSandboxedEventJob } from './eventJob';
import { log } from './log';
import { isSlotIdle } from './poolHelpers';

export class SandboxedRecovery<T = unknown> extends SandboxedDispatch<T> {
  /**
   * A thread died: an uncaught error, an exit, or a processor module that failed to load.
   * Handled once per thread. Its active job is failed immediately unless already settling,
   * and within the restart budget the slot spawns a fresh thread; otherwise it retires.
   */
  protected handleCrash(worker: WorkerProcess, reason: string, reportError = true): void {
    const index = this.workers.indexOf(worker);
    if (index === -1 || worker.crashed) return;
    worker.crashed = true;
    worker.terminated = true;
    worker.worker.terminate();
    const message = `Worker crashed: ${reason}`;
    if (worker.currentJob && !worker.settling) {
      void this.trackOutcome(this.fail(worker, message));
    } else if (!worker.settling) {
      this.resetWorkerState(worker);
    }
    if (reportError) {
      this.safeEmitError(
        Object.assign(new Error(message), { workerIndex: index, context: 'crash' as const })
      );
    }
    worker.restarts++;
    worker.consecutiveCrashes = (worker.consecutiveCrashes ?? 0) + 1;
    if (!this.running) return;
    if (worker.excess) {
      worker.retired = true;
      this.compactExcessWorkers();
      if (!this.workers.some((w) => isSlotIdle(w))) this.poolLease?.abortWait();
      return;
    }
    if (this.options.autoRestart && worker.consecutiveCrashes < this.options.maxRestarts) {
      this.spawnWorker(index).catch((error: unknown) => {
        if (!this.running) return;
        log('error', 'Failed to restart worker', {
          workerIndex: index,
          error: error instanceof Error ? error.message : String(error),
        });
      });
      return;
    }
    worker.retired = true;
    if (!this.workers.some((w) => isSlotIdle(w))) this.poolLease?.abortWait();
    log('error', 'Sandbox thread retired', {
      workerIndex: index,
      restarts: worker.restarts,
      consecutiveCrashes: worker.consecutiveCrashes,
      maxRestarts: this.options.maxRestarts,
      autoRestart: this.options.autoRestart,
    });
    this.wakePullLoop();
  }

  /**
   * Respawn a slot after a job timeout without consuming the crash restart budget.
   * Increments `restarts` for `getStats()` observability without touching `consecutiveCrashes`.
   */
  protected handleTimeoutRespawn(worker: WorkerProcess, _timeoutMs: number): void {
    const index = this.workers.indexOf(worker);
    if (index === -1 || !this.running) return;
    if (worker.excess) {
      worker.retired = true;
      this.compactExcessWorkers();
      if (!this.workers.some((w) => isSlotIdle(w))) this.poolLease?.abortWait();
      return;
    }
    if (this.options.autoRestart) {
      worker.restarts++;
      this.spawnWorker(index).catch((error: unknown) => {
        if (!this.running) return;
        log('error', 'Failed to respawn worker after timeout', {
          workerIndex: index,
          error: error instanceof Error ? error.message : String(error),
        });
      });
      return;
    }
    worker.retired = true;
    if (!this.workers.some((w) => isSlotIdle(w))) this.poolLease?.abortWait();
    this.wakePullLoop();
  }

  /**
   * Every thread crashed and none may restart: report it (`error`, context
   * 'exhausted') and stop as stop() would, `autoStart` included, since an automatic
   * restart would crash again. A later start() begins with a fresh restart budget.
   */
  protected stopExhausted(): void {
    const cause = this.options.autoRestart
      ? `maxRestarts (${this.options.maxRestarts}) is used up`
      : 'autoRestart is off';
    const error = Object.assign(
      new Error(
        `SandboxedWorker: all ${this.workers.length} threads crashed and ${cause}; the worker stopped`
      ),
      { queue: this.queueName, context: 'exhausted' as const }
    );
    log('error', error.message, { queue: this.queueName });
    this.safeEmitError(error);
    this.idleStop().catch((failure: unknown) => {
      log('error', 'Exhausted-pool stop failed', {
        queue: this.queueName,
        error: failure instanceof Error ? failure.message : String(failure),
      });
    });
  }

  private heartbeatInFlight = false;
  private heartbeatMissedTick = false;

  protected startHeartbeat(): void {
    if (this.heartbeatInterval <= 0) return;
    this.heartbeatMissedTick = false;
    this.heartbeatTimer?.clear();
    this.heartbeatTimer = safeInterval(() => void this.sendHeartbeat(), this.heartbeatInterval);
  }

  protected async sendHeartbeat(): Promise<void> {
    if (this.heartbeatInFlight) {
      this.heartbeatMissedTick = true;
      return;
    }
    const candidates = new Set<WorkerProcess>([...this.workers, ...this.settlingWorkers]);
    const entries: Array<{ worker: WorkerProcess; job: DomainJob; id: string; token: string }> = [];
    for (const worker of candidates) {
      if (
        worker.busy &&
        worker.currentJob &&
        (!worker.terminated || worker.settling) &&
        !worker.lockLost &&
        worker.manualOutcome === undefined
      ) {
        entries.push({
          worker,
          job: worker.currentJob,
          id: String(worker.currentJob.id),
          token: worker.currentToken ?? '',
        });
      }
    }
    if (entries.length === 0) return;
    const outcomeSignal = this.outcomeAbort?.signal;
    this.heartbeatInFlight = true;
    try {
      for (const batch of partitionUniqueBatches(entries, (entry) => entry.id)) {
        const staleIds = new Set(
          await this.ops.sendHeartbeat(
            batch.map((entry) => entry.id),
            this.options.useLocks ? batch.map((entry) => entry.token) : undefined
          )
        );
        if (outcomeSignal?.aborted || this.isForceStopping()) return;
        const renewed: string[] = [];
        const failed: string[] = [];
        for (const entry of batch) {
          const w = entry.worker;
          if (!w.busy || w.currentJob !== entry.job || w.lockLost) continue;
          if (w.terminated && !w.settling) continue;
          if (staleIds.has(entry.id)) {
            // Once terminal ACK/FAIL/control-flow or a manual transition RPC is in flight or
            // completed, ignore ambiguous stale heartbeats to avoid false lockRenewalFailed.
            if (
              w.outcomeInFlight ||
              w.manualOutcome !== undefined ||
              (w.manualTransitionInFlight ?? 0) > 0
            ) {
              continue;
            }
            w.lockLost = true;
            failed.push(entry.id);
          } else {
            renewed.push(entry.id);
          }
        }
        emitHeartbeatEvents(this, { renewed, failed });
      }
    } catch (error) {
      if (outcomeSignal?.aborted || (!this.running && isClientClosedError(error))) return;
      this.safeEmitError(
        Object.assign(error instanceof Error ? error : new Error(String(error)), {
          context: 'heartbeat' as const,
        })
      );
    } finally {
      this.heartbeatInFlight = false;
      if (this.heartbeatMissedTick && this.running && !outcomeSignal?.aborted) {
        this.heartbeatMissedTick = false;
        void this.sendHeartbeat();
      } else {
        this.heartbeatMissedTick = false;
      }
    }
  }

  protected safeEmitError(error: Error): void {
    if (this.listenerCount('error') === 0) return;
    try {
      this.emit('error', error);
    } catch (listenerError) {
      log('error', 'An error listener threw', {
        error: listenerError instanceof Error ? listenerError.message : String(listenerError),
      });
    }
  }

  protected createEventJob(domainJob: DomainJob, token?: string): Job {
    return buildSandboxedEventJob(
      domainJob,
      this.tcp,
      this.customManager,
      this,
      token,
      this.rawPrefixKey
    );
  }
}
