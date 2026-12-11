import { safeTimeout } from '../../../shared/timers';
import { getSharedPool, releaseSharedPool } from '../../tcpPool';
import { WORKER_CONSTANTS } from '../../worker/constants';
import { safeEmitWorkerEvent } from '../../worker/safeEmit';
import { createTcpOps } from '../queueOps';
import type { WorkerProcess } from '../types';
import { cleanupWrapperScript, createWrapperScript } from '../wrapper';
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
    this.forceStop = false;
    this.closedEmitted = false;
    this.pendingOutcomes = new Set();
    this.settlingWorkers.clear();
    this.pullAbort = new AbortController();
    this.outcomeAbort = new AbortController();
    this.lastActivityTime = Date.now();
    this.acquirePool();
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

  /**
   * Stop the pool: wait for busy threads (or not, with `force`), terminate them, and
   * release the shared TCP pool. Idempotent: later and concurrent calls release
   * nothing again, and only the first emits `closed`. It always wins over an idle
   * stop, an idle-watch check or a restart in progress.
   */
  async stop(force = false): Promise<void> {
    this.epoch++;
    this.cancelWatch();
    await this.teardown(force);
    this.releasePool();
    this.emitClosedOnce();
  }

  /** Alias for `stop(force)` for consistent lifecycle teardown across workers. */
  close(force = false): Promise<void> {
    return this.stop(force);
  }

  /** Verify TCP broker connectivity (resolves immediately in embedded mode). */
  async waitUntilReady(): Promise<void> {
    if (!this.tcp) return;
    const response = await this.tcp.send({ cmd: 'Ping' });
    if (response.ok !== true) throw new Error('SandboxedWorker broker ping failed');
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

  /** Idle stop without `autoStart`: a stop() that a concurrent user stop() or start() supersedes. */
  protected async idleStop(): Promise<void> {
    const epoch = this.epoch;
    await this.teardown(false);
    if (epoch !== this.epoch) return;
    this.releasePool();
    this.emitClosedOnce();
  }

  /** Idle stop with `autoStart`: keep the pool reference and poll the queue for work. */
  protected async stopAndWatch(): Promise<void> {
    const epoch = this.epoch;
    await this.teardown(false);
    if (epoch !== this.epoch) return;
    this.restartFailures = 0;
    this.armWatch(epoch, this.autoStartPollMs);
    this.emitClosedOnce();
  }

  /**
   * One idle-watch check: restart when work is waiting, unless a stop() or start()
   * came first. A failed Count is retried one period later. A failed restart is
   * emitted as `error` (`context: 'restart'`, `consecutiveErrors`); start() has
   * already resumed the watch with a backoff.
   */
  protected async checkAndRestart(epoch: number): Promise<void> {
    let waiting = 0;
    try {
      waiting = await this.ops.countWaiting(this.queueName);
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

  protected isForceStopping(): boolean {
    return this.forceStop;
  }

  protected resetWorkerState(worker: WorkerProcess): void {
    if (worker.timeoutId) {
      worker.timeoutId.clear();
      worker.timeoutId = null;
    }
    worker.busy = false;
    worker.settling = false;
    worker.ipcCancelled = false;
    worker.currentJob = null;
    worker.currentToken = null;
    worker.lockLost = false;
    worker.pendingIpc = undefined;
    worker.lastIdleAt = Date.now();
  }

  /** Bring the pool up; returns early, leaving cleanup to stop(), once superseded. */
  private async startPool(epoch: number): Promise<void> {
    if (this.tcp) await this.tcp.connect();
    if (epoch !== this.epoch) return;
    this.wrapperPath = await createWrapperScript(this.queueName, this.options.processor);
    if (epoch !== this.epoch) return;
    await this.spawnWorker(0);
    if (this.options.concurrency > 1) {
      const spawnPromises: Promise<void>[] = [];
      for (let index = 1; index < this.options.concurrency; index++) {
        spawnPromises.push(this.spawnWorker(index));
      }
      await Promise.all(spawnPromises);
    }
    if (epoch !== this.epoch) return;
    this.startHeartbeat();
    safeEmitWorkerEvent(this, 'ready', 'ready-listener', '');
    this.pullPromise = this.pullLoop();
  }

  /** Stop pulling, drain and terminate threads; concurrent callers share one run. */
  private teardown(force: boolean): Promise<void> {
    if (force) {
      this.forceStop = true;
      this.outcomeAbort?.abort();
    }
    const startingTeardown = !this.stopping && !this.closedEmitted;
    this.running = false;
    // In embedded mode, aborting pullAbort cancels the manager waiter synchronously;
    // in TCP mode, only forced stop aborts an in-flight long-poll (graceful stop lets
    // the broker waiter return cleanly so it cannot steal subsequent jobs on a shared pool).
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
      await Bun.sleep(20);
    }
    if (this.heartbeatTimer) {
      this.heartbeatTimer.clear();
      this.heartbeatTimer = null;
    }
    for (const worker of this.workers) {
      if (!worker.terminated) {
        worker.terminated = true;
        worker.worker.terminate();
      }
      this.resetWorkerState(worker);
    }
    for (const worker of this.settlingWorkers) {
      worker.terminated = true;
      this.resetWorkerState(worker);
    }
    this.settlingWorkers.clear();
    this.workers.length = 0;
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

  /** Take this worker's one shared TCP pool reference back after a terminal stop. */
  private acquirePool(): void {
    if (!this.connection || this.holdsPool) return;
    this.tcp = getSharedPool(this.connection);
    this.ops = createTcpOps(this.tcp, this.pullFilter, this.workerName);
    this.holdsPool = true;
  }

  /** Release this worker's shared TCP pool reference, at most once per acquisition. */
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
  /** End a pending pollInterval wait so the pull loop re-checks `running` now. */
  protected abstract wakePullLoop(): void;
  protected abstract startHeartbeat(): void;
  protected abstract safeEmitError(error: Error): void;
}
