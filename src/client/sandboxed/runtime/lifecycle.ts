import { safeTimeout } from '../../../shared/timers';
import { releaseSharedPool, getSharedPool } from '../../tcpPool';
import { WORKER_CONSTANTS } from '../../worker/constants';
import { safeEmitWorkerEvent } from '../../worker/safeEmit';
import type { WorkerProcess } from '../types';
import { cleanupWrapperScript, createWrapperScript } from '../wrapper';
import { clearWorkerJobFields, terminateAllWorkerSlots, trimExcessSlots } from './dispatchHelpers';
import { awaitSlotTerminations } from './poolHelpers';
import { SandboxedState } from './state';

/** Start, stop, idle stop, and `autoStart` idle watch with epoch fencing. */
export abstract class SandboxedLifecycle<T = unknown> extends SandboxedState<T> {
  private epoch = 0;
  private starting: Promise<void> | null = null;
  private stopping: Promise<void> | null = null;
  private forceStop = false;
  private closedEmitted = false;
  private watching = false;
  private restartFailures = 0;

  /** Start the worker pool; rejects cleanly with full teardown on failure. */
  async start(): Promise<void> {
    // Never start into a teardown: it would terminate the new threads.
    if (this.stopping) await this.stopping;
    if (this.running) return;
    const resumeWatch = this.watching;
    this.cancelWatch();
    const epoch = ++this.epoch;
    this.running = true;
    this.paused = false;
    this.closed = false;
    this.hasProcessedSinceDrain = false;
    this.forceStop = false;
    this.closedEmitted = false;
    this.pendingOutcomes = new Set();
    this.settlingWorkers.clear();
    this.cancelledJobs.clear();
    this.cancelReasons.clear();
    this.pullAbort = new AbortController();
    this.outcomeAbort = new AbortController();
    this.lastActivityTime = Date.now();
    this.acquirePool();
    this.ops.resetAcks?.();
    const starting = this.startPool(epoch);
    this.starting = starting;
    try {
      await starting;
      if (epoch === this.epoch) this.restartFailures = 0;
    } catch (error) {
      if (epoch === this.epoch) await this.abandonStart(epoch, resumeWatch);
      throw error;
    } finally {
      if (this.starting === starting) this.starting = null;
    }
  }

  /** Stop the pool, drain busy threads (unless `force`), and release shared TCP pool. */
  async stop(force = false): Promise<void> {
    this.epoch++;
    this.cancelWatch();
    await this.teardown(force);
    this.closed = true;
    this.releasePool();
    this.emitClosedOnce();
  }

  close(force = false): Promise<void> {
    return this.stop(force);
  }
  async waitUntilReady(): Promise<void> {
    if (!this.tcp) return;
    const response = await this.tcp.send({ cmd: 'Ping' });
    if (response.ok !== true) throw new Error('SandboxedWorker broker ping failed');
    await this.registration.waitForStalledReady();
  }
  isRunning(): boolean {
    return this.running;
  }
  getStats(): { total: number; busy: number; idle: number; recycled: number; restarts: number } {
    const busy = this.workers.filter((worker) => worker.busy && !worker.terminated).length;
    const recycled = this.workers.filter((worker) => worker.terminated).length;
    const alive = this.workers.length - recycled;
    const restarts = this.workers.reduce((sum, worker) => sum + worker.restarts, 0);
    return { total: this.workers.length, busy, idle: alive - busy, recycled, restarts };
  }
  protected async idleStop(): Promise<void> {
    const epoch = this.epoch;
    await this.teardown(false);
    if (epoch !== this.epoch) return;
    this.closed = true;
    this.releasePool();
    this.emitClosedOnce();
  }
  protected async stopAndWatch(): Promise<void> {
    const epoch = this.epoch;
    await this.teardown(false);
    if (epoch !== this.epoch) return;
    this.restartFailures = 0;
    this.armWatch(epoch, this.autoStartPollMs);
    this.emitClosedOnce();
  }

  /** One idle-watch check: restart when work is waiting unless superseded. */
  protected async checkAndRestart(epoch: number): Promise<void> {
    let waiting = 0;
    try {
      waiting = await this.ops.countWaiting(this.queueKey);
    } catch {
      // Retried after one period, below.
    }
    if (epoch !== this.epoch || !this.watching) return;
    const threshold = Math.max(1, this.pullFilter?.minWaiting ?? 1);
    if (waiting < threshold) {
      this.armWatch(epoch, this.autoStartPollMs);
      return;
    }
    try {
      await this.start();
    } catch (errorValue) {
      if (!this.watching) return;
      const error = errorValue instanceof Error ? errorValue : new Error(String(errorValue));
      this.safeEmitError(
        Object.assign(error, {
          queue: this.queueName,
          consecutiveErrors: this.restartFailures,
          context: 'restart' as const,
        })
      );
    }
  }

  protected isStarting(): boolean {
    return this.starting !== null;
  }
  protected isForceStopping(): boolean {
    return this.forceStop;
  }
  protected getStoppingPromise(): Promise<void> | null {
    return this.stopping;
  }

  protected resetWorkerState(worker: WorkerProcess): void {
    if (worker.currentJob) {
      const id = String(worker.currentJob.id);
      this.cancelledJobs.delete(id);
      this.cancelReasons.delete(id);
    }
    clearWorkerJobFields(worker);
    if (worker.excess) {
      if (!worker.terminated) {
        worker.terminated = true;
        worker.worker.terminate();
      }
      worker.retired = true;
      const idx = this.workers.indexOf(worker);
      if (idx !== -1) this.workers.splice(idx, 1);
    } else if (this.running && !this.paused && !worker.terminated) {
      this.wakePullLoop(false);
    }
    this.ops.notifyAckCapacity?.();
  }

  private async startPool(epoch: number): Promise<void> {
    if (this.tcp) await this.tcp.connect();
    if (epoch !== this.epoch) return;
    this.wrapperPath = await createWrapperScript(
      this.queueKey,
      this.options.processor,
      this.options.isolation
    );
    if (epoch !== this.epoch) return;
    await this.spawnWorker(0);
    while (this.workers.length < this.options.concurrency) {
      if (epoch !== this.epoch) return;
      const target = this.options.concurrency;
      const spawns: Promise<void>[] = [];
      for (let i = this.workers.length; i < target; i++) spawns.push(this.spawnWorker(i));
      await Promise.all(spawns);
    }
    if (epoch !== this.epoch) return;
    trimExcessSlots(this.workers, this.options.concurrency);
    this.registration.start();
    this.startHeartbeat();
    safeEmitWorkerEvent(this, 'ready', 'ready-listener', '');
    this.pullPromise = this.pullLoop();
  }

  /** Stop pulling, drain and terminate threads; concurrent callers share one run. */
  private teardown(force: boolean): Promise<void> {
    if (force) {
      this.forceStop = true;
      this.outcomeAbort?.abort();
      this.ops.stopAcks?.();
    }
    const startingTeardown = !this.stopping && !this.closedEmitted;
    this.running = false;
    this.paused = false;
    this.poolLease?.abortWait();
    // Embedded cancels manager waiters synchronously; TCP graceful stop awaits in-flight long-poll.
    if (force || !this.tcp) this.pullAbort?.abort();
    this.wakePullLoop();
    if (startingTeardown) {
      safeEmitWorkerEvent(this, 'closing', 'closing-listener', '', 'closing queue');
    }
    this.stopping ??= this.terminateThreads().finally(() => {
      this.stopping = null;
    });
    return this.stopping;
  }

  private async terminateThreads(): Promise<void> {
    await this.starting?.catch(() => undefined);
    await this.pullPromise?.catch(() => undefined);
    // Drain active threads and any in-flight ACK/FAIL outcomes (including crashed slots).
    while (!this.forceStop && (this.workers.some((w) => w.busy) || this.pendingOutcomes.size > 0)) {
      await this.ops.flushAcks?.().catch(() => undefined);
      if (this.workers.some((w) => w.busy) || this.pendingOutcomes.size > 0) await Bun.sleep(20);
    }
    this.ops.stopAcks?.();
    if (this.heartbeatTimer) {
      this.heartbeatTimer.clear();
      this.heartbeatTimer = null;
    }
    await this.registration.stop();
    const terminations = terminateAllWorkerSlots(
      this.workers,
      this.settlingWorkers,
      (w) => this.resetWorkerState(w),
      this.forceStop
    );
    await awaitSlotTerminations(terminations, Math.max(500, this.options.killGraceMs + 250));
    this.cancelledJobs.clear();
    this.cancelReasons.clear();
    this.pullAbort?.abort();
    this.pullAbort = null;
    this.outcomeAbort?.abort();
    this.outcomeAbort = null;
    const wrapperPath = this.wrapperPath;
    this.wrapperPath = null;
    await cleanupWrapperScript(wrapperPath);
  }

  /** Undo a failed start(), resuming idle watch with backoff or releasing TCP pool. */
  private async abandonStart(epoch: number, resumeWatch: boolean): Promise<void> {
    await this.teardown(true);
    if (epoch !== this.epoch) return;
    if (!resumeWatch) {
      this.releasePool();
      return;
    }
    this.restartFailures++;
    const period = this.autoStartPollMs;
    const cap = Math.max(period, WORKER_CONSTANTS.MAX_BACKOFF_MS);
    this.armWatch(epoch, Math.min(period * 2 ** this.restartFailures, cap));
  }

  /** Arm the next idle-watch check with safeTimeout. */
  private armWatch(epoch: number, delayMs: number): void {
    this.watching = true;
    this.autoStartTimer?.clear();
    this.autoStartTimer = safeTimeout(() => {
      this.autoStartTimer = null;
      void this.checkAndRestart(epoch);
    }, delayMs);
  }

  private cancelWatch(): void {
    this.watching = false;
    this.autoStartTimer?.clear();
    this.autoStartTimer = null;
  }
  private acquirePool(): void {
    if (!this.connection || this.holdsPool) return;
    this.tcp = getSharedPool(this.connection);
    this.ops = this.buildTcpOps(this.tcp);
    this.holdsPool = true;
  }
  private releasePool(): void {
    if (!this.tcp || !this.holdsPool) return;
    this.holdsPool = false;
    releaseSharedPool(this.tcp);
  }
  private emitClosedOnce(): void {
    if (this.closedEmitted) return;
    this.closedEmitted = true;
    safeEmitWorkerEvent(this, 'closed', 'closed-listener', '');
  }

  protected abstract spawnWorker(index: number): Promise<void>;
  protected abstract pullLoop(): Promise<void>;
  protected abstract wakePullLoop(cancelBackoff?: boolean, interruptPull?: boolean): void;
  protected abstract startHeartbeat(): void;
}
