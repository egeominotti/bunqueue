import { assertDuration } from '../shared/durations';
import { coerceNumericString } from './tcp/numeric';
import type { SchedulerInfo } from './queue/scheduler';
import type { PoolHealth } from './tcpPool';
import type {
  DlqConfig,
  DlqEntry,
  DlqFilter,
  DlqStats,
  GetJobStreamOptions,
  Job,
  JobOptions,
  JobStreamEvent,
  JobStreamResult,
  StreamJobOptions,
} from './types';
import { BunqueueRuntime } from './bunqueue/runtime';
import type { CircuitState, TriggerRule } from './bunqueue/types';

export type {
  BatchConfig,
  BatchProcessor,
  BunqueueDebounceConfig,
  BunqueueDeduplicationConfig,
  BunqueueDlqConfig,
  BunqueueMiddleware,
  BunqueueOptions,
  CircuitBreakerConfig,
  JobTtlConfig,
  PriorityAgingConfig,
  RetryConfig,
  RetryStrategy,
  TriggerRule,
} from './bunqueue/types';

/** Simplified all-in-one Queue and Worker façade. */
export class Bunqueue<T = unknown, R = unknown> extends BunqueueRuntime<T, R> {
  add(name: string, data: T, options?: JobOptions): Promise<Job<T>> {
    return this.queue.add(name, data, this.merger.merge(name, options, data));
  }

  addBulk(jobs: Array<{ name: string; data: T; opts?: JobOptions }>): Promise<Job<T>[]> {
    return this.queue.addBulk(
      jobs.map((job) => ({
        ...job,
        opts: this.merger.merge(job.name, job.opts, job.data),
      }))
    );
  }

  getJob(id: string): Promise<Job<T> | null> {
    return this.queue.getJob(id);
  }

  getJobStream(id: string, opts?: GetJobStreamOptions): Promise<JobStreamResult> {
    return this.queue.getJobStream(id, opts);
  }

  streamJob(id: string, opts?: StreamJobOptions): AsyncIterable<JobStreamEvent> {
    return this.queue.streamJob(id, opts);
  }

  getJobCounts() {
    return this.queue.getJobCounts();
  }

  getJobCountsAsync() {
    return this.queue.getJobCountsAsync();
  }

  count() {
    return this.queue.count();
  }

  countAsync() {
    return this.queue.countAsync();
  }

  cron(
    id: string,
    pattern: string,
    data?: T,
    options?: { timezone?: string; limit?: number; jobOpts?: JobOptions }
  ): Promise<SchedulerInfo | null> {
    return this.queue.upsertJobScheduler(
      id,
      { pattern, timezone: options?.timezone, limit: options?.limit },
      { name: id, data, opts: options?.jobOpts }
    );
  }

  every(
    id: string,
    intervalMs: number,
    data?: T,
    options?: { limit?: number; jobOpts?: JobOptions }
  ): Promise<SchedulerInfo | null> {
    return this.queue.upsertJobScheduler(
      id,
      { every: intervalMs, limit: options?.limit },
      { name: id, data, opts: options?.jobOpts }
    );
  }

  removeCron(id: string) {
    return this.queue.removeJobScheduler(id);
  }

  listCrons() {
    return this.queue.getJobSchedulers();
  }

  /**
   * Cancel a running job: at once (the default, `0` or, as on 2.9.10, a negative value
   * or NaN), or after `gracePeriodMs` (a numeric string is that number). Throws a
   * RangeError for Infinity (2.9.10 cancelled after ~1 ms) and a TypeError for another
   * non-number; any finite grace is honoured, even beyond 24.8 days.
   */
  cancel(jobId: string, gracePeriodMs?: number): void {
    const requested = coerceNumericString(gracePeriodMs ?? 0);
    const grace =
      typeof requested === 'number' && !(requested >= 0)
        ? 0
        : assertDuration(requested, 'Bunqueue: cancel() gracePeriodMs');
    this.cancellation.cancel(jobId, grace);
  }

  isCancelled(jobId: string): boolean {
    return this.cancellation.isCancelled(jobId);
  }

  getSignal(jobId: string): AbortSignal | null {
    return this.cancellation.getSignal(jobId);
  }

  getCircuitState(): CircuitState {
    return this.cb?.currentState ?? 'closed';
  }

  resetCircuit(): void {
    this.cb?.reset();
  }

  trigger(rule: TriggerRule<T>): this {
    this.triggerMgr.add(rule);
    return this;
  }

  setDefaultTtl(ttlMs: number): void {
    this.ttlChecker?.setDefaultTtl(ttlMs);
  }

  setNameTtl(name: string, ttlMs: number): void {
    this.ttlChecker?.setNameTtl(name, ttlMs);
  }

  setDlqConfig(config: Partial<DlqConfig>): void {
    this.dlqrl.setDlqConfig(config);
  }

  setDlqConfigAsync(config: Partial<DlqConfig>): Promise<void> {
    return this.dlqrl.setDlqConfigAsync(config);
  }

  getDlqConfig(): DlqConfig {
    return this.dlqrl.getDlqConfig();
  }

  getDlqConfigAsync(): Promise<DlqConfig> {
    return this.dlqrl.getDlqConfigAsync();
  }

  getDlq(filter?: DlqFilter): DlqEntry<T>[] {
    return this.dlqrl.getDlq(filter);
  }

  getDlqAsync(filter?: DlqFilter): Promise<DlqEntry<T>[]> {
    return this.dlqrl.getDlqAsync(filter);
  }

  getDlqStats(): DlqStats {
    return this.dlqrl.getDlqStats();
  }

  getDlqStatsAsync(): Promise<DlqStats> {
    return this.dlqrl.getDlqStatsAsync();
  }

  retryDlq(id?: string) {
    return this.dlqrl.retryDlq(id);
  }

  retryDlqAsync(id?: string): Promise<number> {
    return this.dlqrl.retryDlqAsync(id);
  }

  purgeDlq() {
    return this.dlqrl.purgeDlq();
  }

  purgeDlqAsync(): Promise<number> {
    return this.dlqrl.purgeDlqAsync();
  }

  setGlobalRateLimit(max: number, duration?: number): void {
    this.dlqrl.setGlobalRateLimit(max, duration);
  }

  setGlobalRateLimitAsync(max: number, duration?: number): Promise<void> {
    return this.dlqrl.setGlobalRateLimitAsync(max, duration);
  }

  removeGlobalRateLimit(): void {
    this.dlqrl.removeGlobalRateLimit();
  }

  removeGlobalRateLimitAsync(): Promise<void> {
    return this.dlqrl.removeGlobalRateLimitAsync();
  }

  on(event: 'ready' | 'drained' | 'closed', listener: () => void): this;
  on(event: 'active', listener: (job: Job<T>) => void): this;
  on(event: 'completed', listener: (job: Job<T>, result: R) => void): this;
  on(event: 'failed', listener: (job: Job<T>, error: Error) => void): this;
  on(event: 'progress', listener: (job: Job<T> | null, progress: number) => void): this;
  on(event: 'stalled', listener: (jobId: string, reason: string) => void): this;
  on(event: 'error', listener: (error: Error) => void): this;
  on(event: any, listener: (...args: any[]) => void): this {
    this.worker.on(event, listener);
    return this;
  }

  once(event: 'ready' | 'drained' | 'closed', listener: () => void): this;
  once(event: 'completed', listener: (job: Job<T>, result: R) => void): this;
  once(event: 'failed', listener: (job: Job<T>, error: Error) => void): this;
  once(event: any, listener: (...args: any[]) => void): this {
    this.worker.once(event, listener);
    return this;
  }

  off(event: any, listener: (...args: any[]) => void): this {
    this.worker.off(event, listener);
    return this;
  }

  pause(): void {
    this.queue.pause();
    this.worker.pause();
  }

  resume(): void {
    this.queue.resume();
    this.worker.resume();
  }

  async pauseAsync(): Promise<void> {
    await this.queue.pauseAsync();
    this.worker.pause();
  }

  async resumeAsync(): Promise<void> {
    await this.queue.resumeAsync();
    this.worker.resume();
  }

  /** Wait until both queue and worker connections are ready. */
  async waitUntilReady(): Promise<void> {
    await Promise.all([this.queue.waitUntilReady(), this.worker.waitUntilReady()]);
  }

  /** Return aggregated TCP connection pool health, or null in embedded mode. */
  getHealth(): PoolHealth | null {
    return this.queue.getHealth();
  }

  async close(force = false): Promise<void> {
    this.ager?.destroy();
    this.cb?.destroy();
    this.batchAcc?.destroy();
    this.cancellation.destroyAll();
    await this.worker.close(force);
    await this.queue.disconnect();
  }

  isRunning(): boolean {
    return this.worker.isRunning();
  }

  isPaused(): boolean {
    return this.worker.isPaused();
  }

  isClosed(): boolean {
    return this.worker.isClosed();
  }
}
