import type { FlowJobData, Job, Processor, QueueOptions, WorkerOptions } from '../types';
import { UnrecoverableError } from '../errors';
import { rejectLegacyConnectionOptions } from '../legacyConnectionOptions';
import { errorEventListener, setBackgroundErrorListener } from '../queue/backgroundCommand';
import { FORCE_EMBEDDED } from '../queue/helpers';
import { Queue } from '../queue/queue';
import { Worker } from '../worker/worker';
import { PriorityAger } from './aging';
import { BatchAccumulator } from './batch';
import { CancellationManager } from './cancellation';
import { WorkerCircuitBreaker } from './circuitBreaker';
import { DedupDebounceMerger } from './dedupDebounce';
import { DlqRateLimitManager } from './dlqRateLimit';
import { executeWithRetry } from './retry';
import { TriggerManager } from './triggers';
import { TtlChecker } from './ttl';
import type { BunqueueMiddleware, BunqueueOptions } from './types';
import { resolveBunqueueFeatures } from './validation';
import { persistJobCheckpoint } from '../worker/checkpointHook';
import { resolveProcessorResult } from '../worker/processorResult';

/** Closing a Worker whose construction is being rolled back is best-effort. */
const ignoreCloseFailure = (): void => undefined;

/** Construction and processing pipeline shared by the compact Bunqueue façade. */
export abstract class BunqueueRuntime<T, R, N extends string = string> {
  readonly name: string;
  readonly queue: Queue<T, R, N>;
  readonly worker: Worker<T, R, N>;
  private readonly middlewares: BunqueueMiddleware<T, R, N>[] = [];
  private readonly baseProcessor: Processor<T, R, N>;
  protected readonly cb: WorkerCircuitBreaker | null;
  private readonly retryConfig: BunqueueOptions<T, R, N>['retry'] | null;
  protected readonly triggerMgr: TriggerManager<T, R>;
  protected readonly ager: PriorityAger<T> | null;
  protected readonly cancellation = new CancellationManager();
  protected readonly ttlChecker: TtlChecker | null;
  protected readonly batchAcc: BatchAccumulator<T, R> | null;
  protected readonly merger: DedupDebounceMerger;
  protected readonly dlqrl: DlqRateLimitManager<T>;

  constructor(name: string, options: BunqueueOptions<T, R, N>) {
    rejectLegacyConnectionOptions('Bunqueue', options, options.embedded ?? FORCE_EMBEDDED);
    const modes = [options.processor, options.routes, options.batch].filter(Boolean).length;
    if (modes === 0) throw new Error('Bunqueue requires "processor", "routes", or "batch"');
    if (modes > 1) throw new Error('Bunqueue: use only one of "processor", "routes", or "batch"');
    // Before the Queue and Worker exist: a rejected option must leave nothing running.
    // Normalized copies, so the settings cannot be changed through the caller's objects.
    const features = resolveBunqueueFeatures(options as BunqueueOptions<T, R>);

    this.name = name;
    this.retryConfig = features.retry;
    this.ttlChecker = options.ttl ? new TtlChecker(options.ttl) : null;
    this.merger = new DedupDebounceMerger(options.deduplication ?? null, options.debounce ?? null);

    if (features.batch) {
      this.batchAcc = new BatchAccumulator<T, R>(features.batch);
      this.baseProcessor = this.batchAcc.buildProcessor() as unknown as Processor<T, R, N>;
    } else {
      this.batchAcc = null;
      this.baseProcessor = options.routes
        ? this.buildRouteProcessor(options.routes)
        : (options.processor as Processor<T, R, N>);
    }

    // The Worker's signal aborts on a job timeout, worker.cancelJob() and a forced close.
    const wrappedProcessor: Processor<T, R, N> = (job: Job<T & FlowJobData, unknown, N>, context) =>
      this.processJob(job, context?.signal);
    this.queue = new Queue<T, R, N>(name, this.buildQueueOptions(options));
    let worker: Worker<T, R, N> | null = null;
    try {
      // The Worker validates the options forwarded to it and may throw here.
      worker = new Worker<T, R, N>(name, wrappedProcessor, this.buildWorkerOptions(options));
      // Fire-and-forget failures (the `dlq` option's SetDlqConfig below, pause(),
      // setGlobalRateLimit()...) go to the `error` event while it has a listener.
      const onBackgroundError = errorEventListener(worker);
      setBackgroundErrorListener(this.queue, onBackgroundError);
      this.dlqrl = new DlqRateLimitManager<T>(this.queue as unknown as Queue<T>);
      if (options.dlq) this.dlqrl.setDlqConfig(options.dlq);

      this.cb = features.circuitBreaker
        ? new WorkerCircuitBreaker(features.circuitBreaker, worker as unknown as Worker)
        : null;
      this.triggerMgr = new TriggerManager<T, R>(
        this.queue as unknown as Queue<T>,
        worker as unknown as Worker<T, R>,
        {
          name: (options.prefixKey ?? '') + name,
          onBackgroundError,
        }
      );
      this.ager = features.priorityAging
        ? new PriorityAger<T>(features.priorityAging, this.queue as unknown as Queue<T>)
        : null;
      this.ager?.start();
    } catch (error) {
      // A failed construction leaves nothing running: no polling Worker, no Queue
      // holding a reference on a shared TCP pool.
      if (worker) worker.close(true).catch(ignoreCloseFailure);
      this.queue.close();
      throw error;
    }
    this.worker = worker;
  }

  private buildRouteProcessor(routes: Record<string, Processor<T, R, N>>): Processor<T, R, N> {
    const routeMap = Object.assign(
      Object.create(null) as Record<string, Processor<T, R, N> | undefined>,
      routes
    );
    return (job: Job<T & FlowJobData, unknown, N>, context) => {
      const handler = routeMap[job.name];
      if (!handler) throw new Error(`No route for job "${job.name}" in queue "${this.name}"`);
      return handler(job, context);
    };
  }

  private buildQueueOptions(options: BunqueueOptions<T, R, N>): QueueOptions {
    return {
      connection: options.connection,
      embedded: options.embedded,
      dataPath: options.dataPath,
      defaultJobOptions: options.defaultJobOptions,
      autoBatch: options.autoBatch,
      prefixKey: options.prefixKey,
      telemetry: options.telemetry,
    };
  }

  private buildWorkerOptions(options: BunqueueOptions<T, R, N>): WorkerOptions {
    return {
      name: options.workerName,
      connection: options.connection,
      embedded: options.embedded,
      dataPath: options.dataPath,
      concurrency: options.concurrency,
      concurrencyPool: options.concurrencyPool,
      autorun: options.autorun,
      heartbeatInterval: options.heartbeatInterval,
      lockRenewTime: options.lockRenewTime,
      batchSize: options.batchSize,
      pollTimeout: options.pollTimeout,
      minWaitMs: options.minWaitMs,
      minWaiting: options.minWaiting,
      tags: options.tags,
      limiter: options.rateLimit ?? options.limiter,
      removeOnComplete: options.removeOnComplete,
      removeOnFail: options.removeOnFail,
      settings: options.settings,
      prefixKey: options.prefixKey,
      telemetry: options.telemetry,
    };
  }

  private processJob(
    job: Job<T & FlowJobData, unknown, N>,
    workerSignal?: AbortSignal
  ): Promise<R> {
    if (this.ttlChecker?.isExpired(job.name, job.timestamp)) {
      return Promise.reject(
        new UnrecoverableError(`Job expired (age: ${Date.now() - job.timestamp}ms)`)
      );
    }
    let cbEpoch: number | null = null;
    if (this.cb) {
      cbEpoch = this.cb.acquireEpoch();
      if (cbEpoch === null) {
        return Promise.reject(
          new Error(
            this.cb.isOpen()
              ? 'Circuit breaker is open'
              : 'Circuit breaker is half-open (probe in flight)'
          )
        );
      }
    }

    const abortController = this.cancellation.register(job.id, workerSignal);
    const runChain = () => this.runMiddlewareChain(job, abortController);
    let execution: Promise<R>;
    try {
      execution = this.retryConfig
        ? executeWithRetry(runChain, this.retryConfig, abortController.signal)
        : runChain();
    } catch (error) {
      execution = Promise.reject(error);
    }
    return execution.then(
      (result) => {
        try {
          if (cbEpoch !== null) this.cb?.onSuccess(cbEpoch);
          return result;
        } finally {
          this.cancellation.unregister(job.id, abortController);
        }
      },
      (error: unknown) => {
        try {
          if (cbEpoch !== null) this.cb?.onFailure(cbEpoch);
          throw error;
        } finally {
          this.cancellation.unregister(job.id, abortController);
        }
      }
    );
  }

  private runMiddlewareChain(
    job: Job<T & FlowJobData, unknown, N>,
    abortController: AbortController
  ): Promise<R> {
    if (abortController.signal.aborted) return Promise.reject(new Error('Job cancelled'));
    const publicJob = job as unknown as Job<T, R, N>;
    const resolveOpts = {
      onEmit: (val: R) => {
        (job as { returnvalue?: unknown }).returnvalue = val;
      },
      onNext: (val: R) => persistJobCheckpoint(job, val),
    };
    if (this.middlewares.length === 0) {
      return resolveProcessorResult(
        this.baseProcessor(job, { signal: abortController.signal }),
        abortController.signal,
        resolveOpts
      );
    }
    let index = 0;
    const next = (): Promise<R> => {
      if (abortController.signal.aborted) return Promise.reject(new Error('Job cancelled'));
      if (index < this.middlewares.length) return this.middlewares[index++](publicJob, next);
      return resolveProcessorResult(
        this.baseProcessor(job, { signal: abortController.signal }),
        abortController.signal,
        resolveOpts
      );
    };
    return next();
  }

  use(middleware: BunqueueMiddleware<T, R, N>): this {
    this.middlewares.push(middleware);
    return this;
  }

  protected async closeRuntime(force: boolean): Promise<void> {
    this.ager?.destroy();
    if (force) {
      this.cb?.destroy();
      this.batchAcc?.destroy(true);
      this.cancellation.destroyAll();
      try {
        await this.worker.close(true);
      } finally {
        await this.queue.disconnect();
      }
      return;
    }
    try {
      const closing = this.worker.close(false);
      this.batchAcc?.drain();
      await closing;
    } finally {
      this.cb?.destroy();
      this.batchAcc?.destroy(false);
      this.cancellation.destroyAll();
      await this.queue.disconnect();
    }
  }
}
