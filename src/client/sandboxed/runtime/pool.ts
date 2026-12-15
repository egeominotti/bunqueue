import type { Job as DomainJob } from '../../../domain/types/job';
import { WORKER_CONSTANTS } from '../../worker/constants';
import { PullFailureLog, quietPullOrThrow } from '../../worker/pullFailureLog';
import { safeEmitWorkerEvent } from '../../worker/safeEmit';
import { releasePulledJob, type SandboxedPullOptions } from '../queueOps';
import type { IPCResponse, WorkerProcess } from '../types';
import { SandboxedControl } from './control';
import { failUndispatchedJob } from './dispatchHelpers';
import { log } from './log';
import {
  createPullLoopController,
  createWorkerSlotRecord,
  executeSandboxedPullPass,
  findRecyclableSlot,
  isSlotIdle,
  isSlotLoading,
  recycleSpareIdleSlots,
  type SandboxedPullStep,
} from './poolHelpers';
import { spawnSandboxWorker } from './spawn';
import { READY_TIMEOUT_MS, type ThreadEvents, watchThread } from './thread';

/** Pull and dispatch until stopped, backing off on pull/spawn failures. */
export abstract class SandboxedPool<T = unknown> extends SandboxedControl<T> {
  /** Pull-loop wait timer and per-pull abort coordinator. */
  private readonly pullController = createPullLoopController();
  /** Consecutive failed passes of the pull loop; an answered pull resets it. */
  private pullErrors = 0;
  /** Rate limit of the console line for pull failures nobody listens to. */
  private readonly pullFailureLog = new PullFailureLog();

  /** Start a thread in slot `index`, replacing its record until it posts `ready`. */
  protected spawnWorker(index: number): Promise<void> {
    if (!this.wrapperPath) return Promise.resolve();
    const prev = this.workers[index];
    if (prev && !prev.terminated) {
      prev.terminated = true;
      prev.worker.terminate();
    }
    const {
      isolation,
      maxMemory,
      memoryCheckInterval,
      killGraceMs,
      workerForkOptions,
      workerThreadsOptions,
    } = this.options;
    const worker = spawnSandboxWorker(this.wrapperPath, {
      isolation,
      smol: maxMemory <= 64,
      maxMemory,
      memoryCheckInterval,
      killGraceMs,
      workerForkOptions,
      workerThreadsOptions,
    });
    const workerProcess = createWorkerSlotRecord(worker, prev);
    if (prev) this.workers[index] = workerProcess;
    else this.workers.push(workerProcess);
    return watchThread(worker as unknown as ThreadEvents, workerProcess, {
      workerIndex: index,
      onMessage: (message) => this.handleMessage(workerProcess, message),
      onDeath: (reason) => this.handleCrash(workerProcess, reason),
      onReady: () => this.wakePullLoop(false),
    });
  }

  /** Pull and dispatch until stopped, backing off on pull/spawn failures. */
  protected async pullLoop(): Promise<void> {
    while (this.running) {
      const step: SandboxedPullStep = { stage: 'spawn', job: null, token: null };
      try {
        if (await this.pullOnce(step)) return;
      } catch (error) {
        await this.recoverPullLoop(error, step);
      }
    }
  }

  /** One pass of the pull loop; true when the loop ends. */
  private async pullOnce(step: SandboxedPullStep): Promise<boolean> {
    if (this.paused) {
      await this.waitPull(this.options.pollInterval);
      return false;
    }
    const rateWait = this.rateLimiter.getTimeUntilNextSlot();
    if (rateWait > 0) {
      await this.waitPull(Math.max(1, rateWait));
      return false;
    }
    const idleSlots = this.workers.filter((w) => isSlotIdle(w));
    if (idleSlots.length === 0) return this.awaitThread();

    const canBatch =
      idleSlots.length > 1 && Boolean(this.ops.pullBatch) && !this.rateLimiter.getRateLimiterInfo();
    const maxCount = canBatch ? Math.min(idleSlots.length, 1000) : 1;
    const leases = this.poolLease
      ? await this.poolLease.acquireForPull(
          maxCount,
          () => this.running && !this.paused && this.rateLimiter.getTimeUntilNextSlot() <= 0,
          () => this.workers.filter((w) => isSlotIdle(w)).length
        )
      : null;
    if (this.poolLease && !leases) return !this.running;
    const count = leases ? leases.length : maxCount;
    return executeSandboxedPullPass(
      { step, preferredIdle: idleSlots[0], useBatch: count > 1 && canBatch, count, leases },
      {
        hasPool: this.poolLease !== null,
        pollInterval: this.options.pollInterval,
        isRunning: () => this.running,
        canDispatch: () => this.running && !this.paused && !this.rateLimiter.isRateLimited(),
        isForceStopping: () => this.isForceStopping(),
        resetErrors: () => {
          this.pullErrors = 0;
        },
        pullSingle: (timeout) =>
          this.runPull((opts) =>
            this.ops.pull(this.queueKey, this.workerId, timeout, opts).catch(quietPullOrThrow)
          ),
        pullBatch: (batchCount, timeout) =>
          this.runPull((opts) =>
            this.ops.pullBatch!(this.queueKey, this.workerId, batchCount, timeout, opts).catch(
              quietPullOrThrow
            )
          ),
        afterEmptyPull: () => this.afterEmptyPull(),
        waitPull: (ms) => this.waitPull(ms),
        release: (id, token) => releasePulledJob(this.ops, id, token),
        findIdle: () => this.liveIdleThread(),
        threadForJob: (preferred) => this.threadForJob(preferred),
        dispatch: (slot, job, token, poolRelease) => {
          this.rateLimiter.recordJobForLimiter(job.weight ?? 1);
          slot.poolRelease = poolRelease;
          this.dispatch(slot, job, token);
        },
      }
    );
  }

  private liveIdleThread(): WorkerProcess | undefined {
    return this.workers.find((worker) => isSlotIdle(worker));
  }

  private async awaitThread(): Promise<boolean> {
    const recycled = findRecyclableSlot(this.workers);
    if (recycled) {
      await this.respawn(recycled);
      return false;
    }
    if (this.workers.length > 0 && this.workers.every((worker) => worker.retired)) {
      this.stopExhausted();
      return true;
    }
    await this.waitPull(this.options.pollInterval);
    return false;
  }

  private async threadForJob(preferred: WorkerProcess): Promise<WorkerProcess | null> {
    if (isSlotIdle(preferred)) return preferred;
    const deadline = Date.now() + READY_TIMEOUT_MS;
    for (;;) {
      if (!this.running) return null;
      const other = this.liveIdleThread();
      if (other) return other;
      const slot = findRecyclableSlot(this.workers);
      if (slot) {
        await this.respawn(slot);
        continue;
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0 || !this.workers.some((worker) => isSlotLoading(worker))) break;
      await this.waitPull(Math.min(this.options.pollInterval, remaining));
    }
    if (this.workers.some((w) => !w.terminated && !w.retired && !w.excess)) return null;
    throw new Error('no live sandbox thread to run it');
  }

  private respawn(worker: WorkerProcess): Promise<void> {
    const index = this.workers.indexOf(worker);
    return index === -1 ? Promise.resolve() : this.spawnWorker(index);
  }
  /** Recycle spare threads, emit edge-triggered `drained`, and apply `idleTimeout`. */
  private afterEmptyPull(): boolean {
    if (this.hasProcessedSinceDrain && !this.workers.some((w) => w.busy)) {
      this.hasProcessedSinceDrain = false;
      safeEmitWorkerEvent(this, 'drained', 'drained-listener', '');
    }
    this.recycleIdleWorkers();
    if (this.idleTimeout <= 0 || Date.now() - this.lastActivityTime < this.idleTimeout) {
      return false;
    }
    const idleStop = this.autoStart ? this.stopAndWatch() : this.idleStop();
    idleStop.catch((error: unknown) => {
      log('error', this.autoStart ? 'Idle stop-and-watch failed' : 'Idle timeout stop failed', {
        queue: this.queueName,
        error: error instanceof Error ? error.message : String(error),
      });
    });
    return true;
  }

  private async recoverPullLoop(errorValue: unknown, step: SandboxedPullStep): Promise<void> {
    const error = errorValue instanceof Error ? errorValue : new Error(String(errorValue));
    if (step.job) {
      if (!this.running) {
        await releasePulledJob(this.ops, step.job.id, step.token);
      } else {
        void this.trackOutcome(
          failUndispatchedJob({
            ops: this.ops,
            job: step.job,
            token: step.token,
            reason: `Dispatch failed: ${error.message}`,
            removeOnFail: this.options.removeOnFail,
            outcomeController: this.outcomeAbort,
            emitJobFailed: (j, r) => this.emitJobFailed(j, r),
          })
        );
      }
    }
    if (!this.running) return;
    this.pullErrors++;
    const backoff = Math.min(
      WORKER_CONSTANTS.BASE_BACKOFF_MS * 2 ** (this.pullErrors - 1),
      WORKER_CONSTANTS.MAX_BACKOFF_MS
    );
    // Arm the retry before reporting, so no report can end the loop.
    const retry = this.waitPull(backoff, true);
    this.reportLoopError(
      Object.assign(error, {
        queue: this.queueName,
        consecutiveErrors: this.pullErrors,
        context: step.stage,
      }),
      step.stage
    );
    await retry;
  }

  private reportLoopError(error: Error, stage: SandboxedPullStep['stage']): void {
    if (stage === 'pull') {
      this.pullFailureLog.report(`SandboxedWorker "${this.queueName}"`, this, error);
      return;
    }
    try {
      this.safeEmitError(error);
    } catch (listenerError) {
      log('error', 'An error listener threw', {
        error: listenerError instanceof Error ? listenerError.message : String(listenerError),
      });
    }
  }

  private runPull<R>(
    run: (opts: SandboxedPullOptions) => Promise<R>
  ): Promise<{ result: R; interrupted: boolean }> {
    return this.pullController.runPull(this.pullAbort?.signal, (signal) =>
      run({ lockTtl: this.options.lockDuration, useLocks: this.options.useLocks, signal })
    );
  }

  private waitPull(ms: number, isBackoff = false): Promise<void> {
    return this.pullController.wait(ms, isBackoff);
  }

  protected wakePullLoop(cancelBackoff = true, interruptPull = false): void {
    this.pullController.wake(cancelBackoff, interruptPull);
  }

  protected recycleIdleWorkers(): void {
    recycleSpareIdleSlots(this.workers, this.idleRecycleMs);
  }

  protected abstract dispatch(worker: WorkerProcess, job: DomainJob, token: string | null): void;
  protected abstract emitJobFailed(job: DomainJob, error: string): void;
  protected abstract handleMessage(worker: WorkerProcess, message: IPCResponse): void;
  protected abstract handleCrash(w: WorkerProcess, reason: string, reportError?: boolean): void;
  protected abstract stopExhausted(): void;
}
