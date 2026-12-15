/**
 * LockManager - Periodic job lock renewal and per-job AbortController manager.
 */

import { assertDuration } from '../shared/durations';
import { safeTimeout, type SafeTimer } from '../shared/timers';
import { SpanKind, type Span } from './telemetry';
import { TelemetryAttributes } from './telemetryConstants';

export interface LockManagerOptions {
  lockDuration: number;
  lockRenewTime: number;
  workerId: string;
  workerName?: string;
}

export interface LockManagerWorkerContext {
  name: string;
  emit(event: string | symbol, ...args: unknown[]): boolean;
  extendJobLocks(jobIds: string[], tokens: string[], duration: number): Promise<string[] | number>;
  trace?<T>(
    spanKind: SpanKind,
    operation: string,
    destination: string,
    callback: (span?: Span) => T | Promise<T>
  ): T | Promise<T>;
}

interface TrackedJob {
  readonly token: string;
  ts: number;
  readonly controller?: AbortController;
}

interface RenewalSnapshotEntry {
  readonly jobId: string;
  readonly token: string;
}

export class LockManager {
  private readonly worker: LockManagerWorkerContext;
  private readonly lockDuration: number;
  private readonly lockRenewTime: number;
  private readonly workerId: string;
  private readonly workerName?: string;
  private readonly tracked = new Map<string, TrackedJob>();

  private running = false;
  private generation = 0;
  private timer: SafeTimer | null = null;
  private inFlightRenewal: Promise<void> | null = null;

  constructor(worker: LockManagerWorkerContext, opts: LockManagerOptions) {
    this.worker = worker;
    this.lockDuration = assertDuration(opts.lockDuration, 'LockManager: lockDuration', { min: 1 });
    this.lockRenewTime = assertDuration(opts.lockRenewTime, 'LockManager: lockRenewTime', {
      min: 1,
    });
    this.workerId = opts.workerId;
    this.workerName = opts.workerName;
  }

  /** Start the periodic lock renewal loop (idempotent). */
  start(): void {
    if (this.running) return;
    this.generation++;
    this.running = true;
    this.scheduleNext();
  }

  /** Stop renewal ticks, await any in-flight tick, abort remaining controllers, and clear state. */
  async close(): Promise<void> {
    this.running = false;
    const timer = this.timer;
    this.timer = null;
    timer?.clear();

    const inFlight = this.inFlightRenewal;
    if (inFlight) {
      await inFlight;
    }

    // If start() restarted this manager while awaiting in-flight renewal, keep the new run intact.
    if (this.running) return;

    this.cancelAllJobs('LockManager closed');
    this.tracked.clear();
  }

  /** Whether the renewal loop is currently active. */
  isRunning(): boolean {
    return this.running;
  }

  /** Track an active job for lock renewal and optionally allocate an AbortController. */
  trackJob(
    jobId: string,
    token: string,
    ts: number,
    shouldCreateController = false
  ): AbortController | undefined {
    const controller = shouldCreateController ? new AbortController() : undefined;
    this.tracked.set(jobId, { token, ts, controller });
    return controller;
  }

  /** Stop tracking a completed or released job. */
  untrackJob(jobId: string): void {
    this.tracked.delete(jobId);
  }

  /** Count of currently tracked active jobs. */
  getActiveJobCount(): number {
    return this.tracked.size;
  }

  /** List of currently tracked job IDs. */
  getTrackedJobIds(): string[] {
    return Array.from(this.tracked.keys());
  }

  /** Abort the tracked job's controller if present; returns true if the job is tracked. */
  cancelJob(jobId: string, reason?: string): boolean {
    const entry = this.tracked.get(jobId);
    if (!entry) return false;
    this.abortController(entry.controller, reason);
    return true;
  }

  /** Abort all tracked job controllers cleanly. */
  cancelAllJobs(reason?: string): void {
    for (const entry of this.tracked.values()) {
      this.abortController(entry.controller, reason);
    }
  }

  private abortController(controller: AbortController | undefined, reason?: string): void {
    if (!controller || controller.signal.aborted) return;
    if (reason !== undefined) controller.abort(reason);
    else controller.abort();
  }

  private scheduleNext(): void {
    if (!this.running || this.timer !== null) return;
    this.timer = safeTimeout(() => {
      this.runRenewalTick();
    }, this.lockRenewTime);
  }

  private runRenewalTick(): void {
    this.timer = null;
    if (!this.running) return;
    if (this.inFlightRenewal !== null) {
      this.scheduleNext();
      return;
    }

    const now = Date.now();
    const threshold = this.lockRenewTime / 2;
    const snapshot: RenewalSnapshotEntry[] = [];
    const jobIds: string[] = [];
    const tokens: string[] = [];

    for (const [jobId, entry] of this.tracked) {
      if (now - entry.ts >= threshold) {
        snapshot.push({ jobId, token: entry.token });
        jobIds.push(jobId);
        tokens.push(entry.token);
      }
    }

    if (snapshot.length === 0) {
      this.scheduleNext();
      return;
    }

    const tickGen = this.generation;
    let finishFlight!: () => void;
    const flight = new Promise<void>((resolve) => {
      finishFlight = resolve;
    });
    this.inFlightRenewal = flight;

    void (async () => {
      try {
        const result = await this.executeExtendLocks(jobIds, tokens);
        if (!this.running || this.generation !== tickGen) return;
        await this.applyRenewalResult(snapshot, result, tickGen);
      } catch (err) {
        if (!this.running || this.generation !== tickGen) return;
        this.safeEmit('error', err instanceof Error ? err : new Error(String(err)));
      } finally {
        if (this.inFlightRenewal === flight) this.inFlightRenewal = null;
        finishFlight();
        if (this.running && this.generation === tickGen) {
          this.scheduleNext();
        }
      }
    })();
  }

  private async executeExtendLocks(jobIds: string[], tokens: string[]): Promise<string[] | number> {
    const run = (span?: Span): Promise<string[] | number> => {
      if (span) {
        try {
          span.setAttribute(TelemetryAttributes.WorkerId, this.workerId);
          span.setAttribute(TelemetryAttributes.WorkerJobsToExtendLocks, jobIds);
          if (this.workerName !== undefined) {
            span.setAttribute(TelemetryAttributes.WorkerName, this.workerName);
          }
        } catch {
          // Faulty span attribute hook must never block lock renewal.
        }
      }
      return this.worker.extendJobLocks(jobIds, tokens, this.lockDuration);
    };

    if (typeof this.worker.trace === 'function') {
      return await this.worker.trace(SpanKind.INTERNAL, 'extendLocks', this.worker.name, run);
    }
    return await run();
  }

  private async applyRenewalResult(
    snapshot: readonly RenewalSnapshotEntry[],
    result: string[] | number,
    tickGen: number
  ): Promise<void> {
    if (Array.isArray(result)) {
      this.settleFailedAndRenewed(snapshot, new Set(result));
      return;
    }
    if (typeof result !== 'number' || !Number.isFinite(result) || result <= 0) {
      this.settleFailedAndRenewed(snapshot, new Set(snapshot.map((entry) => entry.jobId)));
      return;
    }
    if (result >= snapshot.length) {
      this.settleFailedAndRenewed(snapshot, new Set());
      return;
    }
    // Partial numeric count cannot identify which IDs failed; probe individually.
    const failedSet = new Set<string>();
    for (const { jobId, token } of snapshot) {
      const probe = await this.executeExtendLocks([jobId], [token]);
      if (!this.running || this.generation !== tickGen) return;
      const failed = Array.isArray(probe)
        ? probe.includes(jobId)
        : typeof probe !== 'number' || !Number.isFinite(probe) || probe <= 0;
      if (failed) failedSet.add(jobId);
    }
    this.settleFailedAndRenewed(snapshot, failedSet);
  }

  private settleFailedAndRenewed(
    snapshot: readonly RenewalSnapshotEntry[],
    failedSet: ReadonlySet<string>
  ): void {
    const renewedAt = Date.now();
    const failedIds: string[] = [];
    const renewedIds: string[] = [];
    for (const { jobId, token } of snapshot) {
      const current = this.tracked.get(jobId);
      if (failedSet.has(jobId)) {
        failedIds.push(jobId);
        if (current && current.token === token) this.tracked.delete(jobId);
      } else {
        renewedIds.push(jobId);
        if (current && current.token === token) current.ts = renewedAt;
      }
    }
    if (failedIds.length > 0) this.safeEmit('lockRenewalFailed', failedIds);
    if (renewedIds.length > 0) {
      this.safeEmit('locksRenewed', { count: renewedIds.length, jobIds: renewedIds });
    }
  }

  private safeEmit(event: string, ...args: unknown[]): void {
    try {
      this.worker.emit(event, ...args);
    } catch {
      // Listener errors must never disrupt the renewal loop.
    }
  }
}
