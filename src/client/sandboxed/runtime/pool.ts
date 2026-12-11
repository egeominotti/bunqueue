import type { Job as DomainJob } from '../../../domain/types/job';
import { safeTimeout, type SafeTimer } from '../../../shared/timers';
import { WORKER_CONSTANTS } from '../../worker/constants';
import { PullFailureLog, QUIET_PULL, quietPullOrThrow } from '../../worker/pullFailureLog';
import { safeEmitWorkerEvent } from '../../worker/safeEmit';
import { releasePulledJob } from '../queueOps';
import type { IPCResponse, WorkerProcess } from '../types';
import { SandboxedControl } from './control';
import { failUndispatchedJob } from './dispatchHelpers';
import { log } from './log';
import {
  createWorkerSlotRecord,
  dispatchPulledBatch,
  findRecyclableSlot,
  isSlotIdle,
  isSlotLoading,
  recycleSpareIdleSlots,
} from './poolHelpers';
import { spawnSandboxWorker } from './spawn';
import { READY_TIMEOUT_MS, type ThreadEvents, watchThread } from './thread';

/** Where a pull-loop pass failed, and the job it had pulled but not dispatched. */
interface PullStep {
  stage: 'spawn' | 'pull';
  job: DomainJob | null;
  token: string | null;
}

export abstract class SandboxedPool<T = unknown> extends SandboxedControl<T> {
  /** The pull loop's pending wait (pollInterval or an error backoff), if any. */
  private pollWait: { timer: SafeTimer; resume: () => void; isBackoff: boolean } | null = null;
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
    const { isolation, maxMemory, memoryCheckInterval, killGraceMs } = this.options;
    const worker = spawnSandboxWorker(this.wrapperPath, {
      isolation,
      smol: maxMemory <= 64,
      maxMemory,
      memoryCheckInterval,
      killGraceMs,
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
      const step: PullStep = { stage: 'spawn', job: null, token: null };
      try {
        if (await this.pullOnce(step)) return;
      } catch (error) {
        await this.recoverPullLoop(error, step);
      }
    }
  }

  /** One pass of the pull loop; true when the loop ends. */
  private async pullOnce(step: PullStep): Promise<boolean> {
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

    if (idleSlots.length > 1 && this.ops.pullBatch && !this.rateLimiter.getRateLimiterInfo()) {
      return this.pullBatchOnce(Math.min(idleSlots.length, 1000), step);
    }

    const idle = idleSlots[0];
    step.stage = 'pull';
    const pulled = await this.ops
      .pull(this.queueKey, this.workerId, 1000, {
        lockTtl: this.options.lockDuration,
        useLocks: this.options.useLocks,
        signal: this.pullAbort?.signal,
      })
      .catch(quietPullOrThrow);
    this.pullErrors = 0;
    if (pulled === QUIET_PULL) {
      if (!this.running || this.afterEmptyPull()) return true;
      await this.waitPull(this.options.pollInterval);
      return false;
    }
    const { job, token } = pulled;
    if (!job) return !this.running || this.afterEmptyPull();
    if (!this.running || this.paused || this.rateLimiter.isRateLimited()) {
      await releasePulledJob(this.ops, job.id, token);
      return !this.running;
    }

    step.stage = 'spawn';
    step.job = job;
    step.token = token;
    const thread = await this.threadForJob(idle);
    step.job = null;
    if (!thread || !this.running || this.paused || this.rateLimiter.isRateLimited()) {
      await releasePulledJob(this.ops, job.id, token);
      return !this.running;
    }
    this.rateLimiter.recordJobForLimiter(job.weight ?? 1);
    this.dispatch(thread, job, token);
    return false;
  }

  private async pullBatchOnce(count: number, step: PullStep): Promise<boolean> {
    step.stage = 'pull';
    const pulled = await this.ops.pullBatch!(this.queueKey, this.workerId, count, 1000, {
      lockTtl: this.options.lockDuration,
      useLocks: this.options.useLocks,
      signal: this.pullAbort?.signal,
    }).catch(quietPullOrThrow);
    this.pullErrors = 0;
    if (pulled === QUIET_PULL || !Array.isArray(pulled)) {
      if (!this.running || this.afterEmptyPull()) return true;
      await this.waitPull(this.options.pollInterval);
      return false;
    }
    if (pulled.length === 0) return !this.running || this.afterEmptyPull();
    await dispatchPulledBatch(pulled, {
      findIdle: () => this.liveIdleThread(),
      canDispatch: () => this.running && !this.paused && !this.rateLimiter.isRateLimited(),
      isForceStopping: () => this.isForceStopping(),
      release: (id, token) => releasePulledJob(this.ops, id, token),
      dispatch: (slot, job, token) => {
        this.rateLimiter.recordJobForLimiter(job.weight ?? 1);
        this.dispatch(slot, job, token);
      },
    });
    return !this.running;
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

  private async recoverPullLoop(errorValue: unknown, step: PullStep): Promise<void> {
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

  private reportLoopError(error: Error, stage: PullStep['stage']): void {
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

  private waitPull(ms: number, isBackoff = false): Promise<void> {
    return new Promise((resolve) => {
      const resume = (): void => {
        this.pollWait = null;
        resolve();
      };
      this.pollWait = { timer: safeTimeout(resume, ms), resume, isBackoff };
    });
  }

  protected wakePullLoop(cancelBackoff = true): void {
    const wait = this.pollWait;
    if (!wait || (wait.isBackoff && !cancelBackoff)) return;
    wait.timer.clear();
    wait.resume();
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
