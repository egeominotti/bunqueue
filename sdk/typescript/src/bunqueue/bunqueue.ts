/**
 * Bunqueue — simplified all-in-one Queue + Worker (Simple Mode).
 * 1:1 port of src/client/bunqueue.ts from the official client, TCP mode only.
 * The delegation API (cron, DLQ, events, control, …) lives in bunqueue-api.ts.
 */

import { UnrecoverableError } from '../errors.js';
import type { Job } from '../job.js';
import { Queue } from '../queue.js';
import type { JobOptions } from '../types.js';
import { Worker } from '../worker.js';
import type { Processor } from '../worker-types.js';
import { PriorityAger } from './aging.js';
import { BatchAccumulator } from './batch.js';
import { type BunqueueApi, bunqueueApi } from './bunqueue-api.js';
import { CancellationManager } from './cancellation.js';
import { WorkerCircuitBreaker } from './circuit-breaker.js';
import { DedupDebounceMerger } from './dedup-debounce.js';
import { DlqRateLimitManager } from './dlq-rate-limit.js';
import { RateGate } from './rate-gate.js';
import { executeWithRetry } from './retry.js';
import { TriggerManager } from './triggers.js';
import { TtlChecker } from './ttl.js';
import type { BunqueueMiddleware, BunqueueOptions } from './types.js';
import { validateBunqueueOptions } from './validation.js';

type Raw = Record<string, unknown>;

export class Bunqueue<T = unknown, R = unknown> {
  readonly name: string;
  readonly queue: Queue<T>;
  readonly worker: Worker<T, R>;
  /** @internal */ readonly cancellation = new CancellationManager();
  /** @internal */ readonly cb: WorkerCircuitBreaker | null;
  /** @internal */ readonly triggerMgr: TriggerManager<T, R>;
  /** @internal */ readonly ager: PriorityAger<T> | null;
  /** @internal */ readonly ttlChecker: TtlChecker | null;
  /** @internal */ readonly batchAcc: BatchAccumulator<T, R> | null;
  /** @internal */ readonly dlqrl: DlqRateLimitManager<T>;
  /** @internal */ readonly rateGate: RateGate | null;
  private readonly middlewares: BunqueueMiddleware<T, R>[] = [];
  private readonly baseProcessor: Processor<T, R>;
  private readonly retryConfig: BunqueueOptions<T, R>['retry'] | null;
  private readonly merger: DedupDebounceMerger;
  private readonly defaultJobOptions: JobOptions | undefined;

  constructor(name: string, opts: BunqueueOptions<T, R>) {
    if ((opts as Raw).embedded || (opts as Raw).dataPath) {
      throw new Error(
        'Bunqueue (bunqueue-client) is TCP-only: embedded mode requires the Bun runtime — use the official "bunqueue" package on Bun instead'
      );
    }
    const modes = [opts.processor, opts.routes, opts.batch].filter(Boolean).length;
    if (modes === 0) throw new Error('Bunqueue requires "processor", "routes", or "batch"');
    if (modes > 1) throw new Error('Bunqueue: use only one of "processor", "routes", or "batch"');
    validateBunqueueOptions(opts);

    this.name = (opts.prefixKey ?? '') + name;
    this.retryConfig = opts.retry ?? null;
    this.ttlChecker = opts.ttl ? new TtlChecker(opts.ttl) : null;
    this.merger = new DedupDebounceMerger(opts.deduplication ?? null, opts.debounce ?? null);
    const limiter = opts.rateLimit ?? opts.limiter;
    this.rateGate = limiter ? new RateGate(limiter) : null;
    this.defaultJobOptions = this.buildDefaultJobOptions(opts);
    this.batchAcc = opts.batch ? new BatchAccumulator<T, R>(opts.batch) : null;
    this.baseProcessor = this.batchAcc
      ? this.batchAcc.buildProcessor()
      : opts.routes
        ? this.buildRouteProcessor(opts.routes)
        : (opts.processor as Processor<T, R>);

    const conn = opts.connection ?? {};
    this.queue = new Queue<T>(this.name, conn);
    let worker: Worker<T, R> | undefined;
    let cb: WorkerCircuitBreaker | null = null;
    let ager: PriorityAger<T> | null = null;
    try {
      worker = new Worker<T, R>(this.name, (job: Job<T>) => this.processJob(job), {
        ...conn,
        concurrency: opts.concurrency,
        name: opts.workerName,
        autorun: opts.autorun,
        heartbeatIntervalS:
          opts.heartbeatInterval !== undefined ? opts.heartbeatInterval / 1000 : undefined,
        batchSize: opts.batchSize,
        pollTimeoutMs: opts.pollTimeout,
        minWaitMs: opts.minWaitMs,
        minWaiting: opts.minWaiting,
        tags: opts.tags,
      });
      this.worker = worker;
      this.dlqrl = new DlqRateLimitManager<T>(this.queue);
      if (opts.dlq) {
        void this.dlqrl.setDlqConfig(opts.dlq).catch((err: unknown) => this.emitWorkerError(err));
      }
      cb = opts.circuitBreaker ? new WorkerCircuitBreaker(opts.circuitBreaker, worker) : null;
      this.cb = cb;
      this.triggerMgr = new TriggerManager<T, R>(this.queue, worker, (n, d, o) =>
        this.add(n, d, o)
      );
      ager = opts.priorityAging ? new PriorityAger<T>(opts.priorityAging, this.queue) : null;
      this.ager = ager;
      ager?.start();
    } catch (err) {
      ager?.destroy();
      cb?.destroy();
      this.batchAcc?.destroy(true);
      this.rateGate?.destroy();
      void worker?.close(true).catch(() => {});
      this.queue.close();
      throw err;
    }
  }

  /** @internal */
  emitWorkerError(err: unknown): void {
    if (this.worker.listenerCount('error') === 0) return;
    try {
      this.worker.emit('error', err instanceof Error ? err : new Error(String(err)));
    } catch {
      // Never let a throwing error listener crash background operations.
    }
  }

  private buildRouteProcessor(routes: Record<string, Processor<T, R>>): Processor<T, R> {
    const routeMap = Object.assign(
      Object.create(null) as Record<string, Processor<T, R> | undefined>,
      routes
    );
    return (job: Job<T>): Promise<R> | R => {
      const handler = routeMap[job.name ?? ''];
      if (!handler) throw new Error(`No route for job "${job.name}" in queue "${this.name}"`);
      return handler(job);
    };
  }

  private buildDefaultJobOptions(opts: BunqueueOptions<T, R>): JobOptions | undefined {
    const base: JobOptions = { ...opts.defaultJobOptions };
    if (opts.removeOnComplete !== undefined) base.removeOnComplete ??= opts.removeOnComplete;
    if (opts.removeOnFail !== undefined) base.removeOnFail ??= opts.removeOnFail;
    return Object.keys(base).length > 0 ? base : undefined;
  }

  // ------------------------------------------------- core processing pipeline

  private async processJob(job: Job<T>): Promise<R> {
    const ac = this.cancellation.register(job.id);
    let cbEpoch: number | null = null;
    try {
      if (this.rateGate) {
        await this.rateGate.acquire(this.rateGate.groupFor(job.data), ac.signal, job.weight ?? 1);
      }
      if (this.ttlChecker?.isExpired(job.name ?? '', job.timestamp)) {
        throw new UnrecoverableError(`Job expired (age: ${Date.now() - job.timestamp}ms)`);
      }
      if (this.cb) {
        cbEpoch = this.cb.acquireEpoch();
        if (cbEpoch === null) {
          throw new Error(
            this.cb.isOpen()
              ? 'Circuit breaker is open'
              : 'Circuit breaker is half-open (probe in flight)'
          );
        }
      }

      const runChain = () => this.runMiddlewareChain(job, ac);
      const execute = this.retryConfig
        ? executeWithRetry(runChain, this.retryConfig, ac.signal)
        : runChain();
      const result = await execute;
      if (cbEpoch !== null) this.cb?.onSuccess(cbEpoch);
      return result;
    } catch (err) {
      if (cbEpoch !== null) this.cb?.onFailure(cbEpoch);
      throw err;
    } finally {
      this.cancellation.unregister(job.id, ac);
    }
  }

  private runMiddlewareChain(job: Job<T>, ac: AbortController): Promise<R> {
    const mws = this.middlewares.slice();
    const base = this.baseProcessor;
    if (mws.length === 0) {
      if (ac.signal.aborted) return Promise.reject(new Error('Job cancelled'));
      try {
        return Promise.resolve(base(job));
      } catch (err) {
        return Promise.reject(err);
      }
    }
    let lastIndex = -1;
    const dispatch = (i: number): Promise<R> => {
      if (i <= lastIndex) return Promise.reject(new Error('next() called multiple times'));
      lastIndex = i;
      if (ac.signal.aborted) return Promise.reject(new Error('Job cancelled'));
      try {
        return Promise.resolve(i < mws.length ? mws[i](job, () => dispatch(i + 1)) : base(job));
      } catch (err) {
        return Promise.reject(err);
      }
    };
    return dispatch(0);
  }

  // --------------------------------------------------------------- middleware

  use(middleware: BunqueueMiddleware<T, R>): this {
    this.middlewares.push(middleware);
    return this;
  }

  // --------------------------------------------------------- queue operations

  add(name: string, data: T, opts?: JobOptions): Promise<Job<T>> {
    const merged = { ...this.defaultJobOptions, ...opts };
    return this.queue.add(name, data, this.merger.merge(name, merged, data));
  }

  addBulk(jobs: Array<{ name: string; data: T; opts?: JobOptions }>): Promise<Job<T>[]> {
    return this.queue.addBulk(
      jobs.map((j) => ({
        ...j,
        opts: this.merger.merge(j.name, { ...this.defaultJobOptions, ...j.opts }, j.data),
      }))
    );
  }

  getJob(id: string): Promise<Job<T> | null> {
    return this.queue.getJob(id);
  }
  getJobCounts() {
    return this.queue.getJobCounts();
  }
  getJobCountsAsync() {
    return this.queue.getJobCounts();
  }
  count() {
    return this.queue.count();
  }
  countAsync() {
    return this.queue.count();
  }
}

export interface Bunqueue<T = unknown, R = unknown> extends BunqueueApi<T, R> {}

Object.assign(Bunqueue.prototype, bunqueueApi);
