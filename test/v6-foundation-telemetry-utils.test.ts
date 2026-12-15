/**
 * BullMQ v6.7.14 Native Parity — Foundation Leaf Utilities & Telemetry v6:
 * - ErrorCode enum + BunqueueError.code
 * - Telemetry v6: Gauge, Meter.createGauge, ContextManager.root, MetricNames,
 *   TelemetryAttributes, safeRecordQueueJobCounts, withDetachedContext, trace
 * - AsyncFifoQueue<T>
 * - LockManager
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { AsyncLocalStorage } from 'node:async_hooks';
import { EventEmitter } from 'node:events';
import {
  BunqueueError as DomainBunqueueError,
  ErrorCode as DomainErrorCode,
  GroupMaxSizeExceededError as DomainGroupMaxSizeExceededError,
} from '../src/domain/types/errors';
import {
  AsyncFifoQueue,
  BunqueueError,
  CommandError,
  DelayedError,
  ErrorCode,
  GroupMaxSizeExceededError,
  LockManager,
  MetricNames,
  RateLimitError,
  SpanKind,
  TelemetryAttributes,
  UnrecoverableError,
  WaitingChildrenError,
  WaitingError,
  trace,
  withDetachedContext,
  type Attributes,
  type AttributeValue,
  type ContextManager,
  type Counter,
  type Exception,
  type Gauge,
  type Histogram,
  type LockManagerOptions,
  type LockManagerWorkerContext,
  type Meter,
  type Span,
  type SpanOptions,
  type Telemetry,
  type TimeInput,
  type Tracer,
} from '../src/client';
import { safeRecordQueueJobCounts } from '../src/client/telemetryCore';

interface TestTraceContext {
  readonly traceId: string;
  readonly spanId: string;
  readonly parentSpanId?: string;
}

interface RecordedSpan {
  readonly name: string;
  readonly kind: SpanKind | undefined;
  readonly traceId: string;
  readonly spanId: string;
  readonly parentSpanId: string | undefined;
  readonly attributes: Record<string, AttributeValue | undefined>;
  readonly exceptions: Array<{ exception: Exception; time?: TimeInput }>;
  ended: boolean;
}

interface RecordedMetric {
  readonly name: string;
  readonly value: number;
  readonly attributes?: Attributes;
}

class InMemoryV6Telemetry implements Telemetry<TestTraceContext> {
  readonly spans: RecordedSpan[] = [];
  readonly gaugeRecords: RecordedMetric[] = [];
  readonly als = new AsyncLocalStorage<TestTraceContext | undefined>();
  gaugeCreateCalls = 0;
  private seq = 0;

  readonly rootContext: TestTraceContext = { traceId: 'root-trace', spanId: 'root-span' };
  readonly tracer: Tracer<TestTraceContext>;
  readonly contextManager: ContextManager<TestTraceContext>;
  readonly meter: Meter;

  constructor() {
    const nextId = (prefix: string): string => `${prefix}-${++this.seq}`;

    this.tracer = {
      startSpan: (
        name: string,
        options?: SpanOptions,
        context?: TestTraceContext
      ): Span<TestTraceContext> => {
        const parent = context ?? this.als.getStore();
        const traceId = options?.root || !parent ? nextId('trace') : parent.traceId;
        const spanId = nextId('span');
        const record: RecordedSpan = {
          name,
          kind: options?.kind,
          traceId,
          spanId,
          parentSpanId: options?.root ? undefined : parent?.spanId,
          attributes: { ...(options?.attributes ?? {}) },
          exceptions: [],
          ended: false,
        };
        this.spans.push(record);
        return {
          setSpanOnContext: (): TestTraceContext => ({
            traceId: record.traceId,
            spanId: record.spanId,
            parentSpanId: record.parentSpanId,
          }),
          setAttribute: (key: string, value: AttributeValue): void => {
            record.attributes[key] = value;
          },
          setAttributes: (attributes: Attributes): void => {
            Object.assign(record.attributes, attributes);
          },
          addEvent: (): void => {},
          recordException: (exception: Exception, time?: TimeInput): void => {
            record.exceptions.push({ exception, time });
          },
          end: (): void => {
            record.ended = true;
          },
        };
      },
    };

    this.contextManager = {
      with: <T>(context: TestTraceContext, fn: () => T): T => this.als.run(context, fn),
      active: (): TestTraceContext => this.als.getStore() ?? this.rootContext,
      root: (): TestTraceContext => this.rootContext,
      getMetadataFromContext: (context: TestTraceContext): string =>
        JSON.stringify({ traceId: context.traceId, spanId: context.spanId }),
      fromMetadata: (activeContext: TestTraceContext, metadata: string): TestTraceContext => {
        try {
          const parsed = JSON.parse(metadata) as { traceId?: string; spanId?: string };
          if (typeof parsed.traceId === 'string' && typeof parsed.spanId === 'string') {
            return { traceId: parsed.traceId, spanId: parsed.spanId };
          }
        } catch {
          // Fallback to active context.
        }
        return activeContext;
      },
    };

    this.meter = {
      createCounter: (): Counter => ({ add: (): void => {} }),
      createHistogram: (): Histogram => ({ record: (): void => {} }),
      createGauge: (name: string): Gauge => {
        this.gaugeCreateCalls++;
        return {
          record: (value: number, attributes?: Attributes): void => {
            this.gaugeRecords.push({ name, value, attributes });
          },
        };
      },
    };
  }
}

describe('v6 ErrorCode and BunqueueError.code', () => {
  test('ErrorCode defines all 11 BullMQ v6 negative codes and re-exports identically from client/errors', () => {
    expect(ErrorCode).toBe(DomainErrorCode);
    expect(ErrorCode.JobNotExist).toBe(-1);
    expect(ErrorCode.JobLockNotExist).toBe(-2);
    expect(ErrorCode.JobNotInState).toBe(-3);
    expect(ErrorCode.JobPendingChildren).toBe(-4);
    expect(ErrorCode.ParentJobNotExist).toBe(-5);
    expect(ErrorCode.JobLockMismatch).toBe(-6);
    expect(ErrorCode.ParentJobCannotBeReplaced).toBe(-7);
    expect(ErrorCode.JobBelongsToJobScheduler).toBe(-8);
    expect(ErrorCode.JobHasFailedChildren).toBe(-9);
    expect(ErrorCode.SchedulerJobIdCollision).toBe(-10);
    expect(ErrorCode.SchedulerJobSlotsBusy).toBe(-11);

    // Reverse lookup works for numeric enum
    expect(ErrorCode[-1]).toBe('JobNotExist');
    expect(ErrorCode[-11]).toBe('SchedulerJobSlotsBusy');
  });

  test('BunqueueError preserves backward compatibility and supports optional ErrorCode', () => {
    const plain = new BunqueueError('plain error');
    expect(plain).toBeInstanceOf(Error);
    expect(plain).toBeInstanceOf(DomainBunqueueError);
    expect(plain.name).toBe('BunqueueError');
    expect(plain.message).toBe('plain error');
    expect(plain.code).toBeUndefined();

    const rootCause = new Error('root cause');
    const withOptions = new BunqueueError('missing job', {
      cause: rootCause,
      code: ErrorCode.JobNotExist,
    });
    expect(withOptions.code).toBe(ErrorCode.JobNotExist);
    expect(withOptions.cause).toBe(rootCause);

    const withThirdArg = new BunqueueError('lock mismatch', undefined, ErrorCode.JobLockMismatch);
    expect(withThirdArg.code).toBe(ErrorCode.JobLockMismatch);

    const cmdErr = new CommandError('cmd fail', { code: ErrorCode.JobNotInState });
    expect(cmdErr).toBeInstanceOf(BunqueueError);
    expect(cmdErr.name).toBe('CommandError');
    expect(cmdErr.code).toBe(ErrorCode.JobNotInState);

    const unrec = new UnrecoverableError('stop', { code: ErrorCode.JobHasFailedChildren });
    expect(unrec.code).toBe(ErrorCode.JobHasFailedChildren);

    const grp = new GroupMaxSizeExceededError('full', { code: ErrorCode.SchedulerJobSlotsBusy });
    expect(grp).toBeInstanceOf(DomainGroupMaxSizeExceededError);
    expect(grp.code).toBe(ErrorCode.SchedulerJobSlotsBusy);
  });
});

describe('v6 Telemetry Constants, Gauge, withDetachedContext, and trace', () => {
  test('MetricNames exposes all 8 exact native bunqueue.* metric names', () => {
    expect(MetricNames).toEqual({
      QueueJobsCount: 'bunqueue.queue.jobs',
      JobsCompleted: 'bunqueue.jobs.completed',
      JobsFailed: 'bunqueue.jobs.failed',
      JobsDelayed: 'bunqueue.jobs.delayed',
      JobsRetried: 'bunqueue.jobs.retried',
      JobsWaiting: 'bunqueue.jobs.waiting',
      JobsWaitingChildren: 'bunqueue.jobs.waiting_children',
      JobDuration: 'bunqueue.job.duration',
    });
    expect(Object.keys(MetricNames)).toHaveLength(8);
  });

  test('TelemetryAttributes exposes all 37 exact native bunqueue.* attribute keys', () => {
    expect(TelemetryAttributes).toEqual({
      QueueName: 'bunqueue.queue.name',
      QueueOperation: 'bunqueue.queue.operation',
      BulkCount: 'bunqueue.job.bulk.count',
      BulkNames: 'bunqueue.job.bulk.names',
      JobName: 'bunqueue.job.name',
      JobId: 'bunqueue.job.id',
      JobKey: 'bunqueue.job.key',
      JobIds: 'bunqueue.job.ids',
      JobAttemptsMade: 'bunqueue.job.attempts.made',
      DeduplicationKey: 'bunqueue.job.deduplication.key',
      JobOptions: 'bunqueue.job.options',
      JobProgress: 'bunqueue.job.progress',
      QueueDrainDelay: 'bunqueue.queue.drain.delay',
      QueueGrace: 'bunqueue.queue.grace',
      QueueCleanLimit: 'bunqueue.queue.clean.limit',
      QueueCleanCount: 'bunqueue.queue.clean.count',
      QueueRateLimit: 'bunqueue.queue.rate.limit',
      JobType: 'bunqueue.job.type',
      QueueOptions: 'bunqueue.queue.options',
      QueueEventMaxLength: 'bunqueue.queue.event.max.length',
      QueueJobsState: 'bunqueue.queue.jobs.state',
      WorkerOptions: 'bunqueue.worker.options',
      WorkerName: 'bunqueue.worker.name',
      WorkerId: 'bunqueue.worker.id',
      WorkerRateLimit: 'bunqueue.worker.rate.limit',
      WorkerDoNotWaitActive: 'bunqueue.worker.do.not.wait.active',
      WorkerForceClose: 'bunqueue.worker.force.close',
      WorkerStalledJobs: 'bunqueue.worker.stalled.jobs',
      WorkerFailedJobs: 'bunqueue.worker.failed.jobs',
      WorkerJobsToExtendLocks: 'bunqueue.worker.jobs.to.extend.locks',
      JobAttemptFinishedTimestamp: 'bunqueue.job.attempt_finished_timestamp',
      JobProcessedTimestamp: 'bunqueue.job.processed.timestamp',
      JobResult: 'bunqueue.job.result',
      JobFailedReason: 'bunqueue.job.failed.reason',
      FlowName: 'bunqueue.flow.name',
      JobSchedulerId: 'bunqueue.job.scheduler.id',
      JobState: 'bunqueue.job.state',
    });
    expect(Object.keys(TelemetryAttributes)).toHaveLength(37);
  });

  test('safeRecordQueueJobCounts records per-state counts on cached queueJobsGauge and isolates faults', () => {
    const telemetry = new InMemoryV6Telemetry();

    safeRecordQueueJobCounts(telemetry, 'orders', { waiting: 5, active: 2, delayed: 1 });
    safeRecordQueueJobCounts(telemetry, 'orders', { failed: 3 });

    expect(telemetry.gaugeCreateCalls).toBe(1);
    expect(telemetry.gaugeRecords).toEqual([
      {
        name: MetricNames.QueueJobsCount,
        value: 5,
        attributes: {
          [TelemetryAttributes.QueueName]: 'orders',
          [TelemetryAttributes.QueueJobsState]: 'waiting',
        },
      },
      {
        name: MetricNames.QueueJobsCount,
        value: 2,
        attributes: {
          [TelemetryAttributes.QueueName]: 'orders',
          [TelemetryAttributes.QueueJobsState]: 'active',
        },
      },
      {
        name: MetricNames.QueueJobsCount,
        value: 1,
        attributes: {
          [TelemetryAttributes.QueueName]: 'orders',
          [TelemetryAttributes.QueueJobsState]: 'delayed',
        },
      },
      {
        name: MetricNames.QueueJobsCount,
        value: 3,
        attributes: {
          [TelemetryAttributes.QueueName]: 'orders',
          [TelemetryAttributes.QueueJobsState]: 'failed',
        },
      },
    ]);

    // Safe no-ops when telemetry / meter / createGauge are absent
    expect(() => safeRecordQueueJobCounts(undefined, 'orders', { waiting: 1 })).not.toThrow();
    const v7Telemetry: Telemetry = {
      tracer: telemetry.tracer,
      contextManager: telemetry.contextManager,
      meter: {
        createCounter: () => ({ add() {} }),
        createHistogram: () => ({ record() {} }),
      },
    };
    expect(() => safeRecordQueueJobCounts(v7Telemetry, 'orders', { waiting: 1 })).not.toThrow();

    // Fault-isolated when createGauge or gauge.record throws
    const throwingCreate: Telemetry = {
      tracer: telemetry.tracer,
      contextManager: telemetry.contextManager,
      meter: {
        createCounter: () => ({ add() {} }),
        createHistogram: () => ({ record() {} }),
        createGauge: () => {
          throw new Error('createGauge boom');
        },
      },
    };
    expect(() => safeRecordQueueJobCounts(throwingCreate, 'orders', { waiting: 1 })).not.toThrow();

    let recordedSecond = false;
    const throwingRecord: Telemetry = {
      tracer: telemetry.tracer,
      contextManager: telemetry.contextManager,
      meter: {
        createCounter: () => ({ add() {} }),
        createHistogram: () => ({ record() {} }),
        createGauge: () => ({
          record(_val, attrs) {
            if (attrs?.[TelemetryAttributes.QueueJobsState] === 'waiting') {
              throw new Error('record boom');
            }
            recordedSecond = true;
          },
        }),
      },
    };
    expect(() =>
      safeRecordQueueJobCounts(throwingRecord, 'orders', { waiting: 1, active: 2 })
    ).not.toThrow();
    expect(recordedSecond).toBe(true);
  });

  test('withDetachedContext detaches from active context when root() exists and isolates faulty hooks', async () => {
    const telemetry = new InMemoryV6Telemetry();

    // Without telemetry -> runs directly
    expect(withDetachedContext(undefined, () => 42)).toBe(42);

    // Without root() -> runs directly within existing active context
    const noRootCm: ContextManager<TestTraceContext> = {
      with: telemetry.contextManager.with,
      active: telemetry.contextManager.active,
      fromMetadata: telemetry.contextManager.fromMetadata,
    };
    const activeInsideNoRoot = telemetry.contextManager.with(
      { traceId: 'parent-trace', spanId: 'parent-span' },
      () =>
        withDetachedContext({ contextManager: noRootCm }, () => telemetry.contextManager.active())
    );
    expect(activeInsideNoRoot.traceId).toBe('parent-trace');

    // With root() -> detaches from active context, preserves outer context after return
    let innerCtx: TestTraceContext | undefined;
    let afterCtx: TestTraceContext | undefined;
    const result = telemetry.contextManager.with(
      { traceId: 'req-trace', spanId: 'req-span' },
      () => {
        const res = withDetachedContext(telemetry, () => {
          innerCtx = telemetry.contextManager.active();
          return 'detached-ok';
        });
        afterCtx = telemetry.contextManager.active();
        return res;
      }
    );
    expect(result).toBe('detached-ok');
    expect(innerCtx).toEqual(telemetry.rootContext);
    expect(afterCtx).toEqual({ traceId: 'req-trace', spanId: 'req-span' });

    // Async callback preserves detached context across await
    const asyncCtx = await telemetry.contextManager.with(
      { traceId: 'async-parent', spanId: 'async-span' },
      () =>
        withDetachedContext(telemetry, async () => {
          await Bun.sleep(1);
          return telemetry.contextManager.active();
        })
    );
    expect(asyncCtx).toEqual(telemetry.rootContext);

    // Callback error propagates even when contextManager.with swallows or throws after
    expect(() =>
      withDetachedContext(telemetry, () => {
        throw new Error('real-callback-error');
      })
    ).toThrow('real-callback-error');

    // Faulty root() falls back to running callback directly
    const throwingRoot = {
      contextManager: {
        ...telemetry.contextManager,
        root: () => {
          throw new Error('root boom');
        },
      },
    };
    expect(withDetachedContext(throwingRoot, () => 'fallback-ok')).toBe('fallback-ok');

    // Faulty with() throwing before callback still runs callback
    let runs = 0;
    const throwingBefore = {
      contextManager: {
        ...telemetry.contextManager,
        with: () => {
          throw new Error('with boom');
        },
      },
    };
    expect(
      withDetachedContext(throwingBefore, () => {
        runs++;
        return 'ran-once';
      })
    ).toBe('ran-once');
    expect(runs).toBe(1);

    // Faulty with() throwing after callback still returns callback result without re-running
    let afterRuns = 0;
    const throwingAfter = {
      contextManager: {
        ...telemetry.contextManager,
        with: <T>(_ctx: TestTraceContext, fn: () => T): T => {
          fn();
          throw new Error('with cleanup boom');
        },
      },
    };
    expect(
      withDetachedContext(throwingAfter, () => {
        afterRuns++;
        return 'kept-result';
      })
    ).toBe('kept-result');
    expect(afterRuns).toBe(1);

    // Faulty with() calling callback twice still executes callback only once
    let doubleRuns = 0;
    const doubleWith = {
      contextManager: {
        ...telemetry.contextManager,
        with: <T>(_ctx: TestTraceContext, fn: () => T): T => {
          const first = fn();
          fn();
          return first;
        },
      },
    };
    expect(
      withDetachedContext(doubleWith, () => {
        doubleRuns++;
        return 'single';
      })
    ).toBe('single');
    expect(doubleRuns).toBe(1);
  });

  test('trace runs without telemetry, propagates context with telemetry, and skips recording control-flow errors', async () => {
    // 1. No telemetry
    let sawSpan: unknown = 'unset';
    let sawMeta: unknown = 'unset';
    const noTel = await trace(
      undefined,
      SpanKind.PRODUCER,
      'emails',
      'add',
      'emails',
      (span, meta) => {
        sawSpan = span;
        sawMeta = meta;
        return 'no-tel-result';
      }
    );
    expect(noTel).toBe('no-tel-result');
    expect(sawSpan).toBeUndefined();
    expect(sawMeta).toBeUndefined();

    // 2. With telemetry and srcPropagationMetadata
    const telemetry = new InMemoryV6Telemetry();
    const srcMeta = JSON.stringify({ traceId: 'upstream-trace', spanId: 'upstream-span' });
    let activeDuringCallback: TestTraceContext | undefined;
    let dstMetaCaptured: string | undefined;

    const traced = await trace(
      telemetry,
      SpanKind.CONSUMER,
      'emails',
      'process',
      'emails.welcome',
      async (span, dstMeta) => {
        activeDuringCallback = telemetry.contextManager.active();
        dstMetaCaptured = dstMeta;
        span?.setAttribute(TelemetryAttributes.JobId, 'job-99');
        return 123;
      },
      srcMeta
    );

    expect(traced).toBe(123);
    expect(telemetry.spans).toHaveLength(1);
    const spanRec = telemetry.spans[0]!;
    expect(spanRec.name).toBe('process emails.welcome');
    expect(spanRec.kind).toBe(SpanKind.CONSUMER);
    expect(spanRec.traceId).toBe('upstream-trace');
    expect(spanRec.parentSpanId).toBe('upstream-span');
    expect(spanRec.attributes[TelemetryAttributes.QueueName]).toBe('emails');
    expect(spanRec.attributes[TelemetryAttributes.QueueOperation]).toBe('process');
    expect(spanRec.attributes[TelemetryAttributes.JobId]).toBe('job-99');
    expect(spanRec.ended).toBe(true);
    expect(activeDuringCallback?.traceId).toBe('upstream-trace');
    expect(activeDuringCallback?.spanId).toBe(spanRec.spanId);
    expect(dstMetaCaptured).toBe(
      JSON.stringify({ traceId: 'upstream-trace', spanId: spanRec.spanId })
    );

    // 3. Regular error -> recorded on span, rethrown, span ended
    await expect(
      trace(telemetry, SpanKind.INTERNAL, 'emails', 'extendLocks', 'emails', async () => {
        throw new Error('real-boom');
      })
    ).rejects.toThrow('real-boom');
    const errSpan = telemetry.spans[1]!;
    expect(errSpan.ended).toBe(true);
    expect(errSpan.exceptions).toHaveLength(1);
    expect((errSpan.exceptions[0]!.exception as Error).message).toBe('real-boom');

    // 4. Control-flow errors -> NOT recorded on span, still rethrown, span ended
    for (const cfErr of [
      new DelayedError('re-delay'),
      new RateLimitError('limited'),
      new WaitingError('back-to-wait'),
      new WaitingChildrenError('wait-kids'),
    ]) {
      const before = telemetry.spans.length;
      await expect(
        trace(telemetry, SpanKind.CONSUMER, 'emails', 'process', 'emails', () => {
          throw cfErr;
        })
      ).rejects.toBe(cfErr);
      const cfSpan = telemetry.spans[before]!;
      expect(cfSpan.ended).toBe(true);
      expect(cfSpan.exceptions).toHaveLength(0);
    }

    // 5. Faulty tracer.startSpan still executes callback and propagates result
    const faultyTracer = {
      tracer: {
        startSpan(): Span<TestTraceContext> {
          throw new Error('startSpan boom');
        },
      },
      contextManager: telemetry.contextManager,
    };
    const survived = await trace(
      faultyTracer,
      SpanKind.INTERNAL,
      'emails',
      'op',
      'dest',
      (span) => {
        expect(span).toBeUndefined();
        return 'survived';
      }
    );
    expect(survived).toBe('survived');
  });
});

describe('v6 AsyncFifoQueue', () => {
  test('empty queue returns undefined on fetch and resolves waitAll immediately', async () => {
    const q = new AsyncFifoQueue<string>();
    expect(q.numPending()).toBe(0);
    expect(q.numQueued()).toBe(0);
    expect(q.numTotal()).toBe(0);
    expect(await q.fetch()).toBeUndefined();
    await q.waitAll();
  });

  test('delivers resolved values in FIFO completion order and tracks counters accurately', async () => {
    const q = new AsyncFifoQueue<string>();
    const p1 = Promise.withResolvers<string>();
    const p2 = Promise.withResolvers<string>();
    const p3 = Promise.withResolvers<string>();

    q.add(p1.promise);
    q.add(p2.promise);
    q.add(p3.promise);
    expect(q.numPending()).toBe(3);
    expect(q.numQueued()).toBe(0);
    expect(q.numTotal()).toBe(3);

    // Resolve p2 before p1 -> p2 must be fetched first
    p2.resolve('second-added-first-done');
    await Bun.sleep(0);
    expect(q.numPending()).toBe(2);
    expect(q.numQueued()).toBe(1);
    expect(q.numTotal()).toBe(3);

    expect(await q.fetch()).toBe('second-added-first-done');
    expect(q.numPending()).toBe(2);
    expect(q.numQueued()).toBe(0);

    // Multiple concurrent waiters are fulfilled in strict FIFO waiter order
    const order: string[] = [];
    const w1 = q.fetch().then((v) => {
      order.push(`w1:${String(v)}`);
      return v;
    });
    const w2 = q.fetch().then((v) => {
      order.push(`w2:${String(v)}`);
      return v;
    });
    const w3 = q.fetch().then((v) => {
      order.push(`w3:${String(v)}`);
      return v;
    });

    p3.resolve('third');
    p1.resolve('first');
    expect(await Promise.all([w1, w2, w3])).toEqual(['third', 'first', undefined]);
    expect(order).toEqual(['w1:third', 'w2:first', 'w3:undefined']);
    expect(q.numTotal()).toBe(0);
  });

  test('handles undefined values and duplicate promise references distinctly', async () => {
    const q = new AsyncFifoQueue<undefined>();
    const p = Promise.resolve(undefined);
    q.add(p);
    q.add(p);
    expect(q.numPending()).toBe(2);
    await q.waitAll();
    expect(q.numPending()).toBe(0);
    expect(q.numQueued()).toBe(2);
    expect(await q.fetch()).toBeUndefined();
    expect(q.numQueued()).toBe(1);
    expect(await q.fetch()).toBeUndefined();
    expect(q.numQueued()).toBe(0);
  });

  test('propagates rejections in FIFO order when ignoreErrors=false without unhandled rejections', async () => {
    const q = new AsyncFifoQueue<string>(false);
    const err1 = new Error('queued-rejection');
    const err2 = new Error('awaited-rejection');
    const p1 = Promise.withResolvers<string>();
    const p2 = Promise.withResolvers<string>();

    q.add(p1.promise);
    q.add(Promise.resolve('middle-ok'));
    p1.reject(err1);

    // Wait a tick while rejection sits queued — must NOT trigger UnhandledPromiseRejection
    await Bun.sleep(10);
    expect(q.numPending()).toBe(0);
    expect(q.numQueued()).toBe(2);

    // First settled item rejects, second resolves
    const firstFetch = q.fetch();
    const secondFetch = q.fetch();
    const outcomes = await Promise.allSettled([firstFetch, secondFetch]);
    const rejected = outcomes.find((o) => o.status === 'rejected');
    const fulfilled = outcomes.find((o) => o.status === 'fulfilled');
    expect(rejected?.status).toBe('rejected');
    expect((rejected as PromiseRejectedResult).reason).toBe(err1);
    expect(fulfilled?.status).toBe('fulfilled');
    expect((fulfilled as PromiseFulfilledResult<string | void>).value).toBe('middle-ok');

    // Rejection delivered directly to a waiting fetch()
    q.add(p2.promise);
    const waiting = q.fetch();
    p2.reject(err2);
    await expect(waiting).rejects.toBe(err2);

    // waitAll never throws even when pending promises reject
    const p3 = Promise.withResolvers<string>();
    q.add(p3.promise);
    const allDone = q.waitAll();
    p3.reject(new Error('waitall-err'));
    await allDone;
    expect(q.numPending()).toBe(0);
    expect(q.numQueued()).toBe(1);
    await expect(q.fetch()).rejects.toThrow('waitall-err');
  });

  test('swallows rejections when ignoreErrors=true and resolves waiters to undefined when drained', async () => {
    const q = new AsyncFifoQueue<string>(true);
    const p1 = Promise.withResolvers<string>();
    const p2 = Promise.withResolvers<string>();

    q.add(p1.promise);
    q.add(p2.promise);

    const w1 = q.fetch();
    const w2 = q.fetch();

    p1.reject(new Error('ignored-1'));
    await Bun.sleep(5);
    // Still 1 pending, so w1 gets p2's value and w2 drains to undefined
    p2.resolve('survived');

    expect(await Promise.all([w1, w2])).toEqual(['survived', undefined]);

    // All pending promises reject -> every waiter resolves undefined
    const p3 = Promise.withResolvers<string>();
    q.add(p3.promise);
    const d1 = q.fetch();
    const d2 = q.fetch();
    p3.reject(new Error('ignored-all'));
    expect(await Promise.all([d1, d2])).toEqual([undefined, undefined]);
    expect(q.numTotal()).toBe(0);
  });

  test('compacts internal buffers cleanly across >100 items without losing FIFO order', async () => {
    const q = new AsyncFifoQueue<number>();
    for (let i = 0; i < 150; i++) {
      q.add(Promise.resolve(i));
    }
    await q.waitAll();
    expect(q.numPending()).toBe(0);
    expect(q.numQueued()).toBe(150);
    // Calling waitAll when only queued items remain does not consume them
    await q.waitAll();
    expect(q.numQueued()).toBe(150);

    const out: number[] = [];
    for (let i = 0; i < 150; i++) {
      out.push((await q.fetch()) as number);
    }
    expect(out).toEqual(Array.from({ length: 150 }, (_, i) => i));
    expect(q.numTotal()).toBe(0);
    expect(await q.fetch()).toBeUndefined();
  });
});

describe('v6 LockManager', () => {
  const managers: LockManager[] = [];

  afterEach(async () => {
    while (managers.length > 0) {
      await managers.pop()!.close();
    }
  });

  function createWorkerContext(
    overrides: Partial<LockManagerWorkerContext> = {}
  ): LockManagerWorkerContext & {
    readonly emitter: EventEmitter;
    readonly calls: Array<{ jobIds: string[]; tokens: string[]; duration: number }>;
  } {
    const emitter = new EventEmitter();
    const calls: Array<{ jobIds: string[]; tokens: string[]; duration: number }> = [];
    return {
      emitter,
      calls,
      name: overrides.name ?? 'test-queue',
      emit: overrides.emit ?? ((event, ...args) => emitter.emit(event, ...args)),
      extendJobLocks:
        overrides.extendJobLocks ??
        (async (jobIds, tokens, duration) => {
          calls.push({ jobIds: [...jobIds], tokens: [...tokens], duration });
          return [];
        }),
      trace: overrides.trace,
    };
  }

  function makeManager(
    worker: LockManagerWorkerContext,
    opts: Partial<LockManagerOptions> = {}
  ): LockManager {
    const lm = new LockManager(worker, {
      lockDuration: opts.lockDuration ?? 1000,
      lockRenewTime: opts.lockRenewTime ?? 25,
      workerId: opts.workerId ?? 'worker-1',
      workerName: opts.workerName,
    });
    managers.push(lm);
    return lm;
  }

  test('validates lockDuration and lockRenewTime >= 1 via assertDuration', () => {
    const worker = createWorkerContext();
    expect(
      () => new LockManager(worker, { lockDuration: 0, lockRenewTime: 100, workerId: 'w1' })
    ).toThrow(RangeError);
    expect(
      () => new LockManager(worker, { lockDuration: -5, lockRenewTime: 100, workerId: 'w1' })
    ).toThrow(RangeError);
    expect(
      () =>
        new LockManager(worker, { lockDuration: Number.NaN, lockRenewTime: 100, workerId: 'w1' })
    ).toThrow(RangeError);
    expect(
      () => new LockManager(worker, { lockDuration: Infinity, lockRenewTime: 100, workerId: 'w1' })
    ).toThrow(RangeError);
    expect(
      () =>
        new LockManager(worker, {
          lockDuration: '100' as unknown as number,
          lockRenewTime: 100,
          workerId: 'w1',
        })
    ).toThrow(TypeError);
    expect(
      () => new LockManager(worker, { lockDuration: 1000, lockRenewTime: 0, workerId: 'w1' })
    ).toThrow(RangeError);
    expect(
      () => new LockManager(worker, { lockDuration: 1000, lockRenewTime: -1, workerId: 'w1' })
    ).toThrow(RangeError);
  });

  test('tracks, untracks, and cancels jobs with AbortControllers cleanly', () => {
    const worker = createWorkerContext();
    const lm = makeManager(worker);

    expect(lm.isRunning()).toBe(false);
    expect(lm.getActiveJobCount()).toBe(0);
    expect(lm.getTrackedJobIds()).toEqual([]);

    const noCtrl = lm.trackJob('j1', 't1', Date.now(), false);
    expect(noCtrl).toBeUndefined();
    const ctrl2 = lm.trackJob('j2', 't2', Date.now(), true);
    expect(ctrl2).toBeInstanceOf(AbortController);
    const ctrl3 = lm.trackJob('j3', 't3', Date.now(), true);
    expect(ctrl3).toBeInstanceOf(AbortController);

    expect(lm.getActiveJobCount()).toBe(3);
    expect(lm.getTrackedJobIds().sort()).toEqual(['j1', 'j2', 'j3']);

    // Cancel unknown returns false
    expect(lm.cancelJob('missing', 'nope')).toBe(false);
    // Cancel tracked job without controller returns true
    expect(lm.cancelJob('j1', 'reason-1')).toBe(true);
    // Cancel tracked job with controller aborts with reason
    expect(lm.cancelJob('j2', 'user-cancelled')).toBe(true);
    expect(ctrl2!.signal.aborted).toBe(true);
    expect(ctrl2!.signal.reason).toBe('user-cancelled');
    expect(ctrl3!.signal.aborted).toBe(false);

    // Cancel all remaining jobs
    lm.cancelAllJobs('shutdown-all');
    expect(ctrl3!.signal.aborted).toBe(true);
    expect(ctrl3!.signal.reason).toBe('shutdown-all');

    lm.untrackJob('j2');
    expect(lm.getActiveJobCount()).toBe(2);
    expect(lm.getTrackedJobIds().sort()).toEqual(['j1', 'j3']);
  });

  test('renews eligible locks, handles string[] partial failures, and respects lockRenewTime/2 threshold', async () => {
    const failedEvents: string[][] = [];
    const renewedEvents: Array<{ count: number; jobIds: string[] }> = [];
    const worker = createWorkerContext({
      extendJobLocks: async (jobIds, tokens, duration) => {
        worker.calls.push({ jobIds: [...jobIds], tokens: [...tokens], duration });
        return jobIds.includes('j-fail') ? ['j-fail'] : [];
      },
    });
    worker.emitter.on('lockRenewalFailed', (ids: string[]) => failedEvents.push(ids));
    worker.emitter.on('locksRenewed', (payload: { count: number; jobIds: string[] }) =>
      renewedEvents.push(payload)
    );

    const lm = makeManager(worker, { lockDuration: 5000, lockRenewTime: 40 });
    const now = Date.now();
    lm.trackJob('j-ok', 'tok-ok', now - 100);
    lm.trackJob('j-fail', 'tok-fail', now - 100);
    // Fresh future timestamp -> skipped on first tick
    lm.trackJob('j-fresh', 'tok-fresh', now + 5000);

    // start() is idempotent
    lm.start();
    lm.start();
    expect(lm.isRunning()).toBe(true);

    await Bun.sleep(65);
    await lm.close();
    expect(lm.isRunning()).toBe(false);

    expect(worker.calls.length).toBeGreaterThanOrEqual(1);
    expect(worker.calls[0]!.duration).toBe(5000);
    expect(worker.calls[0]!.jobIds).toEqual(['j-ok', 'j-fail']);
    expect(worker.calls[0]!.tokens).toEqual(['tok-ok', 'tok-fail']);

    // Failed job was untracked after first tick and never retried on later ticks
    expect(failedEvents).toEqual([['j-fail']]);
    expect(renewedEvents.length).toBeGreaterThanOrEqual(1);
    expect(renewedEvents[0]).toEqual({ count: 1, jobIds: ['j-ok'] });
    for (let i = 1; i < worker.calls.length; i++) {
      expect(worker.calls[i]!.jobIds).not.toContain('j-fail');
    }
  });

  test('supports numeric extendJobLocks return, worker.trace spans, and error emission', async () => {
    const telemetry = new InMemoryV6Telemetry();
    const renewedEvents: Array<{ count: number; jobIds: string[] }> = [];
    const errors: Error[] = [];
    let attempt = 0;

    const worker = createWorkerContext({
      name: 'billing',
      extendJobLocks: async (jobIds) => {
        attempt++;
        if (attempt === 1) throw new Error('transient-net-error');
        return jobIds.length;
      },
      trace: (spanKind, operation, destination, callback) =>
        trace(telemetry, spanKind, 'billing', operation, destination, callback),
    });
    worker.emitter.on('locksRenewed', (payload: { count: number; jobIds: string[] }) =>
      renewedEvents.push(payload)
    );
    worker.emitter.on('error', (err: Error) => errors.push(err));

    const lm = makeManager(worker, {
      lockDuration: 3000,
      lockRenewTime: 25,
      workerId: 'w-billing-7',
      workerName: 'billing-worker',
    });
    lm.trackJob('j-num', 'tok-num', Date.now() - 100);
    lm.start();

    await Bun.sleep(90);
    await lm.close();

    expect(errors.length).toBeGreaterThanOrEqual(1);
    expect(errors[0]!.message).toBe('transient-net-error');
    expect(renewedEvents.length).toBeGreaterThanOrEqual(1);
    expect(renewedEvents[0]).toEqual({ count: 1, jobIds: ['j-num'] });

    expect(telemetry.spans.length).toBeGreaterThanOrEqual(2);
    const okSpan = telemetry.spans[1]!;
    expect(okSpan.kind).toBe(SpanKind.INTERNAL);
    expect(okSpan.name).toBe('extendLocks billing');
    expect(okSpan.attributes[TelemetryAttributes.WorkerId]).toBe('w-billing-7');
    expect(okSpan.attributes[TelemetryAttributes.WorkerName]).toBe('billing-worker');
    expect(okSpan.attributes[TelemetryAttributes.WorkerJobsToExtendLocks]).toEqual(['j-num']);
    expect(okSpan.ended).toBe(true);
  });

  test('prevents overlapping renewal ticks and close() waits for in-flight tick + aborts remaining controllers', async () => {
    let activeCalls = 0;
    let maxConcurrentCalls = 0;
    const gate = Promise.withResolvers<string[]>();
    const started = Promise.withResolvers<void>();

    const worker = createWorkerContext({
      extendJobLocks: async () => {
        activeCalls++;
        maxConcurrentCalls = Math.max(maxConcurrentCalls, activeCalls);
        started.resolve();
        try {
          return await gate.promise;
        } finally {
          activeCalls--;
        }
      },
    });

    const lm = makeManager(worker, { lockDuration: 2000, lockRenewTime: 15 });
    const ctrl = lm.trackJob('j-slow', 'tok-slow', Date.now() - 100, true)!;
    lm.start();

    await started.promise;
    // Let multiple lockRenewTime periods elapse while first tick is still in flight
    await Bun.sleep(50);
    expect(maxConcurrentCalls).toBe(1);
    expect(activeCalls).toBe(1);

    let closeResolved = false;
    const closePromise = lm.close().then(() => {
      closeResolved = true;
    });
    await Bun.sleep(15);
    expect(closeResolved).toBe(false);

    gate.resolve([]);
    await closePromise;

    expect(closeResolved).toBe(true);
    expect(lm.isRunning()).toBe(false);
    expect(lm.getActiveJobCount()).toBe(0);
    expect(ctrl.signal.aborted).toBe(true);

    // Second close() is idempotent
    await lm.close();
  });

  test('does not untrack a re-tracked job with a newer token when an older renewal fails', async () => {
    const gate = Promise.withResolvers<string[]>();
    const started = Promise.withResolvers<void>();

    const worker = createWorkerContext({
      extendJobLocks: async () => {
        started.resolve();
        return await gate.promise;
      },
    });

    const lm = makeManager(worker, { lockDuration: 2000, lockRenewTime: 15 });
    lm.trackJob('j-race', 'tok-old', Date.now() - 100);
    lm.start();

    await started.promise;
    // Job completed and re-delivered with a new token while old renewal is in-flight
    lm.untrackJob('j-race');
    lm.trackJob('j-race', 'tok-new', Date.now() + 5000);

    gate.resolve(['j-race']);
    await Bun.sleep(20);

    // Newer token entry MUST remain tracked!
    expect(lm.getTrackedJobIds()).toEqual(['j-race']);
    await lm.close();
  });

  test('stays alive across idle ticks, handles full failure, default cancel reason, and missing error listener', async () => {
    const failedEvents: string[][] = [];
    const renewedEvents: unknown[] = [];
    let failAll = false;
    let shouldThrow = true;

    const worker = createWorkerContext({
      extendJobLocks: async (jobIds) => {
        if (shouldThrow) {
          shouldThrow = false;
          throw new Error('no-listener-boom');
        }
        if (failAll) return [...jobIds];
        return [];
      },
    });
    // Deliberately attach NO 'error' listener on worker.emitter to verify safeEmit isolation
    worker.emitter.on('lockRenewalFailed', (ids: string[]) => failedEvents.push(ids));
    worker.emitter.on('locksRenewed', (payload: unknown) => renewedEvents.push(payload));

    const lm = makeManager(worker, { lockDuration: 1000, lockRenewTime: 20 });
    lm.start();

    // Idle tick with 0 tracked jobs must keep loop running
    await Bun.sleep(30);
    expect(lm.isRunning()).toBe(true);

    // Track a job after idle ticks -> first tick throws (isolated), second tick fails all -> untracked
    const ctrl = lm.trackJob('j-idle', 'tok-idle', Date.now() - 100, true)!;
    failAll = true;
    await Bun.sleep(70);

    expect(failedEvents).toEqual([['j-idle']]);
    expect(renewedEvents).toEqual([]);
    expect(lm.getActiveJobCount()).toBe(0);

    // Default abort reason when omitted
    const ctrl2 = lm.trackJob('j-default-abort', 'tok-2', Date.now(), true)!;
    expect(lm.cancelJob('j-default-abort')).toBe(true);
    expect(ctrl2.signal.aborted).toBe(true);
    expect(ctrl2.signal.reason).toBeDefined();
    expect(ctrl.signal.aborted).toBe(false);

    await lm.close();
  });

  test('#24: handles numeric extendJobLocks returning 0 (all failed) and partial count (0 < n < total) via exact probing', async () => {
    // 1. Numeric 0 -> untracks all snapshot jobs and emits lockRenewalFailed, never locksRenewed
    const zeroFailed: string[][] = [];
    const zeroRenewed: unknown[] = [];
    const zeroWorker = createWorkerContext({
      extendJobLocks: async () => 0,
    });
    zeroWorker.emitter.on('lockRenewalFailed', (ids: string[]) => zeroFailed.push(ids));
    zeroWorker.emitter.on('locksRenewed', (payload: unknown) => zeroRenewed.push(payload));

    const lmZero = makeManager(zeroWorker, { lockDuration: 2000, lockRenewTime: 20 });
    lmZero.trackJob('z1', 'tz1', Date.now() - 100);
    lmZero.trackJob('z2', 'tz2', Date.now() - 100);
    lmZero.start();
    await Bun.sleep(55);
    await lmZero.close();

    expect(zeroFailed).toEqual([['z1', 'z2']]);
    expect(zeroRenewed).toEqual([]);
    expect(lmZero.getActiveJobCount()).toBe(0);

    // 2. Partial numeric count (1 of 2) -> probes individually to separate renewed vs stale
    const partialFailed: string[][] = [];
    const partialRenewed: Array<{ count: number; jobIds: string[] }> = [];
    const aliveIds = new Set(['p-ok']);
    const partialWorker = createWorkerContext({
      extendJobLocks: async (jobIds, tokens, duration) => {
        partialWorker.calls.push({ jobIds: [...jobIds], tokens: [...tokens], duration });
        return jobIds.filter((id) => aliveIds.has(id)).length;
      },
    });
    partialWorker.emitter.on('lockRenewalFailed', (ids: string[]) => partialFailed.push(ids));
    partialWorker.emitter.on('locksRenewed', (payload: { count: number; jobIds: string[] }) =>
      partialRenewed.push(payload)
    );

    const lmPartial = makeManager(partialWorker, { lockDuration: 2000, lockRenewTime: 25 });
    lmPartial.trackJob('p-ok', 'tok-ok', Date.now() - 100);
    lmPartial.trackJob('p-stale', 'tok-stale', Date.now() - 100);
    lmPartial.start();
    await Bun.sleep(60);

    expect(partialFailed).toEqual([['p-stale']]);
    expect(partialRenewed.length).toBeGreaterThanOrEqual(1);
    expect(partialRenewed[0]).toEqual({ count: 1, jobIds: ['p-ok'] });
    expect(lmPartial.getTrackedJobIds()).toEqual(['p-ok']);
    await lmPartial.close();
  });

  test('#31: start() while close() awaits inFlightRenewal does not wipe new run or leave a zombie timer', async () => {
    const firstGate = Promise.withResolvers<string[]>();
    const firstStarted = Promise.withResolvers<void>();
    let callCount = 0;
    const renewedAfterRestart: string[][] = [];

    const worker = createWorkerContext({
      extendJobLocks: async () => {
        callCount++;
        if (callCount === 1) {
          firstStarted.resolve();
          return await firstGate.promise;
        }
        return [];
      },
    });
    worker.emitter.on('locksRenewed', (payload: { jobIds: string[] }) => {
      renewedAfterRestart.push(payload.jobIds);
    });

    const lm = makeManager(worker, { lockDuration: 2000, lockRenewTime: 20 });
    lm.trackJob('j-old', 'tok-old', Date.now() - 100);
    lm.start();
    await firstStarted.promise;

    const closePromise = lm.close();
    // Restart while close() is awaiting the first in-flight renewal
    lm.start();
    const ctrlNew = lm.trackJob('j-new', 'tok-new', Date.now() - 100, true)!;

    firstGate.resolve([]);
    await closePromise;

    // Newly started run must remain running with j-new intact and non-aborted
    expect(lm.isRunning()).toBe(true);
    expect(ctrlNew.signal.aborted).toBe(false);
    expect(lm.getTrackedJobIds()).toContain('j-new');

    await Bun.sleep(60);
    expect(renewedAfterRestart.some((ids) => ids.includes('j-new'))).toBe(true);
    await lm.close();
    expect(lm.isRunning()).toBe(false);
    expect(lm.getActiveJobCount()).toBe(0);
  });
});
