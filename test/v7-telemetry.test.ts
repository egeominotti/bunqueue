import { afterEach, describe, expect, test } from 'bun:test';
import { AsyncLocalStorage } from 'node:async_hooks';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import {
  Bunqueue,
  FlowProducer,
  Queue,
  SandboxedWorker,
  shutdownManager,
  SpanKind,
  Worker,
  type Attributes,
  type AttributeValue,
  type ContextManager,
  type Counter,
  type Exception,
  type Histogram,
  type Meter,
  type Span,
  type SpanOptions,
  type Telemetry,
  type TimeInput,
  type Tracer,
} from '../src/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import {
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
  type CoreE2eHarness,
} from './docs-guide-support';

interface TraceContext {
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
  readonly events: Array<{ name: string; attributes?: Attributes }>;
  readonly exceptions: Array<{ exception: Exception; time?: TimeInput }>;
  ended: boolean;
}

interface RecordedMetric {
  readonly name: string;
  readonly value: number;
  readonly attributes?: Attributes;
}

/** Real in-memory OpenTelemetry-compatible Telemetry implementation backed by AsyncLocalStorage. */
class InMemoryTelemetry implements Telemetry<TraceContext> {
  readonly spans: RecordedSpan[] = [];
  readonly counterRecords: RecordedMetric[] = [];
  readonly histogramRecords: RecordedMetric[] = [];
  readonly als = new AsyncLocalStorage<TraceContext | undefined>();
  private seq = 0;

  readonly tracer: Tracer<TraceContext>;
  readonly contextManager: ContextManager<TraceContext>;
  readonly meter: Meter;

  constructor() {
    const nextId = (prefix: string): string => `${prefix}-${++this.seq}`;

    this.tracer = {
      startSpan: (
        name: string,
        options?: SpanOptions,
        context?: TraceContext
      ): Span<TraceContext> => {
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
          events: [],
          exceptions: [],
          ended: false,
        };
        this.spans.push(record);
        return {
          setSpanOnContext: (_ctx: TraceContext): TraceContext => ({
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
          addEvent: (eventName: string, attributes?: Attributes): void => {
            record.events.push({ name: eventName, attributes });
          },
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
      with: <T>(context: TraceContext, fn: () => T): T => this.als.run(context, fn),
      active: (): TraceContext =>
        this.als.getStore() ?? { traceId: nextId('root-trace'), spanId: nextId('root-span') },
      getMetadataFromContext: (context: TraceContext): string =>
        JSON.stringify({ traceId: context.traceId, spanId: context.spanId }),
      fromMetadata: (activeContext: TraceContext, metadata: string): TraceContext => {
        try {
          const parsed = JSON.parse(metadata) as { traceId?: string; spanId?: string };
          if (typeof parsed.traceId === 'string' && typeof parsed.spanId === 'string') {
            return { traceId: parsed.traceId, spanId: parsed.spanId };
          }
        } catch {
          // Fallback to active context on non-JSON metadata.
        }
        return activeContext;
      },
    };

    this.meter = {
      createCounter: (name: string): Counter => ({
        add: (value: number, attributes?: Attributes): void => {
          this.counterRecords.push({ name, value, attributes });
        },
      }),
      createHistogram: (name: string): Histogram => ({
        record: (value: number, attributes?: Attributes): void => {
          this.histogramRecords.push({ name, value, attributes });
        },
      }),
    };
  }

  get openSpans(): RecordedSpan[] {
    return this.spans.filter((s) => !s.ended);
  }
}

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-v7-otel-${prefix}-`));
  tempDirs.push(dir);
  return dir;
}

function writeProcessor(dir: string, filename: string, source: string): string {
  const filePath = join(dir, filename);
  writeFileSync(filePath, source, 'utf8');
  return filePath;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`Pluggable OpenTelemetry Telemetry [${mode}]`, () => {
    let harness: CoreE2eHarness | null = null;
    let queue: Queue<any, any> | undefined;
    let worker: Worker<any, any> | undefined;
    let sandboxWorker: SandboxedWorker | undefined;
    let flow: FlowProducer | undefined;

    afterEach(async () => {
      try {
        await worker?.close(true);
        await sandboxWorker?.stop(true);
        await flow?.close();
        queue?.close();
      } finally {
        worker = undefined;
        sandboxWorker = undefined;
        flow = undefined;
        queue = undefined;
        await closeHarness(harness);
        harness = null;
      }
    });

    test('propagates parent -> child trace context across Queue.add -> Worker and records meter metrics', async () => {
      harness = await startHarness('otel-add-worker', mode);
      const telemetry = new InMemoryTelemetry();
      const qName = `otel-q-${mode}-${Bun.randomUUIDv7()}`;
      queue = new Queue<{ msg: string }>(qName, {
        telemetry,
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection(), autoBatch: { enabled: false } }),
      });

      let activeCtxInProcessor: TraceContext | undefined;
      let seenOptsMeta: string | undefined;

      worker = new Worker<{ msg: string }, string>(
        qName,
        async (job) => {
          activeCtxInProcessor = telemetry.contextManager.active();
          seenOptsMeta = job.opts.telemetry?.metadata;
          return `handled:${job.data.msg}`;
        },
        {
          telemetry,
          concurrency: 1,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );

      const rootCtx: TraceContext = { traceId: 'http-trace-100', spanId: 'http-span-1' };
      const added = await telemetry.contextManager.with(rootCtx, () =>
        queue!.add('send-email', { msg: 'hello' })
      );
      await waitForState(queue, added.id, 'completed', 10_000);
      await waitUntil(() => telemetry.openSpans.length === 0, 'consumer span ended', 5_000);

      expect(telemetry.openSpans).toEqual([]);
      const producerSpan = telemetry.spans.find((s) => s.kind === SpanKind.PRODUCER);
      const consumerSpan = telemetry.spans.find((s) => s.kind === SpanKind.CONSUMER);
      expect(producerSpan).toBeDefined();
      expect(consumerSpan).toBeDefined();

      // Producer linked to root HTTP span and recorded job id
      expect(producerSpan!.traceId).toBe('http-trace-100');
      expect(producerSpan!.parentSpanId).toBe('http-span-1');
      expect(producerSpan!.attributes['bunqueue.job.id']).toBe(added.id);
      expect(producerSpan!.attributes['bunqueue.queue.name']).toBe(qName);

      // Consumer linked to producer span and active inside processor
      expect(consumerSpan!.traceId).toBe('http-trace-100');
      expect(consumerSpan!.parentSpanId).toBe(producerSpan!.spanId);
      expect(consumerSpan!.attributes['bunqueue.job.id']).toBe(added.id);
      expect(consumerSpan!.attributes['bunqueue.job.name']).toBe('send-email');
      expect(activeCtxInProcessor?.traceId).toBe('http-trace-100');
      expect(activeCtxInProcessor?.spanId).toBe(consumerSpan!.spanId);
      expect(seenOptsMeta).toBeTruthy();

      // Meter recorded completion counter + duration histogram
      expect(
        telemetry.counterRecords.some((c) => c.name === 'bunqueue.jobs.completed' && c.value === 1)
      ).toBe(true);
      expect(
        telemetry.histogramRecords.some(
          (h) =>
            h.name === 'bunqueue.job.duration' &&
            h.value >= 0 &&
            h.attributes?.['bunqueue.job.status'] === 'completed'
        )
      ).toBe(true);
    }, 15_000);

    test('Queue.add with omitContext: true skips metadata injection and preserves explicit metadata', async () => {
      harness = await startHarness('otel-omit', mode);
      const telemetry = new InMemoryTelemetry();
      const qName = `otel-omit-${mode}-${Bun.randomUUIDv7()}`;
      queue = new Queue<{ kind: string }>(qName, {
        telemetry,
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() }),
      });

      const observed = new Map<string, { meta?: string; omit?: boolean; traceId: string }>();
      worker = new Worker<{ kind: string }, string>(
        qName,
        async (job) => {
          observed.set(job.data.kind, {
            meta: job.opts.telemetry?.metadata,
            omit: job.opts.telemetry?.omitContext,
            traceId: telemetry.contextManager.active().traceId,
          });
          return 'ok';
        },
        {
          telemetry,
          concurrency: 2,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );

      const rootCtx: TraceContext = { traceId: 'omit-root-trace', spanId: 'omit-root-span' };
      const customMeta = JSON.stringify({
        traceId: 'explicit-trace-77',
        spanId: 'explicit-span-7',
      });
      const callerOpts = { telemetry: { omitContext: true } };

      const [omittedJob, explicitJob] = await telemetry.contextManager.with(rootCtx, () =>
        Promise.all([
          queue!.add('omitted', { kind: 'omit' }, callerOpts),
          queue!.add('explicit', { kind: 'explicit' }, { telemetry: { metadata: customMeta } }),
        ])
      );
      // Caller options object was not mutated
      expect(callerOpts.telemetry).toEqual({ omitContext: true });

      await waitForState(queue, omittedJob.id, 'completed', 10_000);
      await waitForState(queue, explicitJob.id, 'completed', 10_000);
      await waitUntil(() => telemetry.openSpans.length === 0, 'omitContext spans ended', 5_000);

      expect(observed.get('omit')?.meta).toBeUndefined();
      expect(observed.get('omit')?.omit).toBe(true);
      expect(observed.get('omit')?.traceId).not.toBe('omit-root-trace');

      expect(observed.get('explicit')?.meta).toBe(customMeta);
      expect(observed.get('explicit')?.traceId).toBe('explicit-trace-77');
      expect(telemetry.openSpans).toEqual([]);
    }, 15_000);

    test('Queue.addBulk propagates trace context, respects per-job omitContext, and does not mutate input', async () => {
      harness = await startHarness('otel-bulk', mode);
      const telemetry = new InMemoryTelemetry();
      const qName = `otel-bulk-${mode}-${Bun.randomUUIDv7()}`;
      queue = new Queue<{ idx: number }>(qName, {
        telemetry,
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() }),
      });

      const seenTraces = new Map<number, string>();
      worker = new Worker<{ idx: number }, string>(
        qName,
        async (job) => {
          seenTraces.set(job.data.idx, telemetry.contextManager.active().traceId);
          return 'ok';
        },
        {
          telemetry,
          concurrency: 3,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );

      const inputJobs = [
        { name: 'b1', data: { idx: 1 } },
        { name: 'b2', data: { idx: 2 }, opts: { telemetry: { omitContext: true } } },
        { name: 'b3', data: { idx: 3 } },
      ];
      const bulkRoot: TraceContext = { traceId: 'bulk-trace-9', spanId: 'bulk-span-0' };
      const added = await telemetry.contextManager.with(bulkRoot, () => queue!.addBulk(inputJobs));
      expect((inputJobs[0] as { opts?: unknown }).opts).toBeUndefined();

      for (const j of added) await waitForState(queue, j.id, 'completed', 10_000);
      await waitUntil(() => telemetry.openSpans.length === 0, 'addBulk spans ended', 5_000);

      expect(seenTraces.get(1)).toBe('bulk-trace-9');
      expect(seenTraces.get(2)).not.toBe('bulk-trace-9');
      expect(seenTraces.get(3)).toBe('bulk-trace-9');
      expect(telemetry.openSpans).toEqual([]);
    }, 15_000);

    test('Worker records exception and failed counter on processor throw without masking error', async () => {
      harness = await startHarness('otel-fail', mode);
      const telemetry = new InMemoryTelemetry();
      const qName = `otel-fail-${mode}-${Bun.randomUUIDv7()}`;
      queue = new Queue<{ n: number }>(qName, {
        telemetry,
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() }),
      });

      let failedErrMsg = '';
      worker = new Worker<{ n: number }, string>(
        qName,
        async () => {
          throw new Error('upstream-503');
        },
        {
          telemetry,
          concurrency: 1,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );
      worker.on('failed', (_j, err) => {
        failedErrMsg = err.message;
      });

      const added = await queue.add('boom', { n: 1 }, { attempts: 1 });
      await waitForState(queue, added.id, 'failed', 10_000);
      await waitUntil(
        () => failedErrMsg !== '' && telemetry.openSpans.length === 0,
        'worker failed event and consumer span end',
        5_000
      );

      expect(failedErrMsg).toBe('upstream-503');
      expect(telemetry.openSpans).toEqual([]);
      const consumerSpan = telemetry.spans.find((s) => s.kind === SpanKind.CONSUMER);
      expect(consumerSpan?.exceptions.length).toBe(1);
      expect((consumerSpan?.exceptions[0].exception as Error).message).toBe('upstream-503');
      expect(
        telemetry.counterRecords.some((c) => c.name === 'bunqueue.jobs.failed' && c.value === 1)
      ).toBe(true);
      expect(
        telemetry.histogramRecords.some(
          (h) =>
            h.name === 'bunqueue.job.duration' && h.attributes?.['bunqueue.job.status'] === 'failed'
        )
      ).toBe(true);
    }, 15_000);

    test('native batch Worker creates one consumer span with batch attributes linked to leader trace', async () => {
      harness = await startHarness('otel-batch', mode);
      const telemetry = new InMemoryTelemetry();
      const qName = `otel-batch-${mode}-${Bun.randomUUIDv7()}`;
      queue = new Queue<{ n: number }>(qName, {
        telemetry,
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection(), autoBatch: { enabled: false } }),
      });

      let batchCtxTraceId = '';
      worker = new Worker<{ n: number }, number>(
        qName,
        async (leader) => {
          batchCtxTraceId = telemetry.contextManager.active().traceId;
          return leader.getBatch().length;
        },
        {
          telemetry,
          concurrency: 1,
          batch: { size: 2, minSize: 2, timeout: 100 },
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );

      const batchTrace: TraceContext = { traceId: 'batch-leader-trace', spanId: 'batch-leader-0' };
      const j1 = await telemetry.contextManager.with(batchTrace, () => queue!.add('b1', { n: 1 }));
      const j2 = await telemetry.contextManager.with(batchTrace, () => queue!.add('b2', { n: 2 }));

      await waitForState(queue, j1.id, 'completed', 10_000);
      await waitForState(queue, j2.id, 'completed', 10_000);
      await waitUntil(() => telemetry.openSpans.length === 0, 'batch consumer span ended', 5_000);

      expect(telemetry.openSpans).toEqual([]);
      const consumerSpans = telemetry.spans.filter((s) => s.kind === SpanKind.CONSUMER);
      expect(consumerSpans.length).toBe(1);
      expect(consumerSpans[0].traceId).toBe('batch-leader-trace');
      expect(consumerSpans[0].attributes['bunqueue.batch.size']).toBe(2);
      expect(batchCtxTraceId).toBe('batch-leader-trace');
    }, 15_000);

    test('FlowProducer.add and addBulk propagate trace context to parent and children without mutating input', async () => {
      harness = await startHarness('otel-flow', mode);
      const telemetry = new InMemoryTelemetry();
      const parentQ = `otel-flow-p-${mode}-${Bun.randomUUIDv7()}`;
      const childQ = `otel-flow-c-${mode}-${Bun.randomUUIDv7()}`;
      const conn =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      flow = new FlowProducer({ telemetry, ...conn });
      const seenTraces = new Map<string, string>();
      let parentWorker: Worker<{ role: string }, string> | undefined;
      let childWorker: Worker<{ role: string }, string> | undefined;

      try {
        parentWorker = new Worker<{ role: string }, string>(
          parentQ,
          async (job) => {
            seenTraces.set(job.data.role, telemetry.contextManager.active().traceId);
            return 'parent-done';
          },
          { telemetry, concurrency: 2, ...conn }
        );
        childWorker = new Worker<{ role: string }, string>(
          childQ,
          async (job) => {
            seenTraces.set(job.data.role, telemetry.contextManager.active().traceId);
            return 'child-done';
          },
          { telemetry, concurrency: 2, ...conn }
        );
        const flowTree = {
          name: 'root',
          queueName: parentQ,
          data: { role: 'parent-1' },
          children: [
            { name: 'c1', queueName: childQ, data: { role: 'child-1' } },
            {
              name: 'c2',
              queueName: childQ,
              data: { role: 'child-omitted' },
              opts: { telemetry: { omitContext: true } },
            },
          ],
        };
        const rootCtx1: TraceContext = { traceId: 'flow-trace-1', spanId: 'flow-span-0' };
        const node = await telemetry.contextManager.with(rootCtx1, () => flow!.add(flowTree));
        // Input flow object was never mutated
        expect((flowTree as { opts?: unknown }).opts).toBeUndefined();
        expect((flowTree.children[0] as { opts?: unknown }).opts).toBeUndefined();

        const rootCtx2: TraceContext = { traceId: 'flow-bulk-trace-2', spanId: 'flow-bulk-0' };
        const bulkNodes = await telemetry.contextManager.with(rootCtx2, () =>
          flow!.addBulk([
            {
              name: 'bulk-root',
              queueName: parentQ,
              data: { role: 'bulk-parent' },
              children: [{ name: 'bulk-c', queueName: childQ, data: { role: 'bulk-child' } }],
            },
          ])
        );

        queue = new Queue(parentQ, conn);
        await waitForState(queue, node.job.id, 'completed', 10_000);
        await waitForState(queue, bulkNodes[0].job.id, 'completed', 10_000);
        await waitUntil(() => telemetry.openSpans.length === 0, 'flow spans ended', 5_000);

        expect(seenTraces.get('parent-1')).toBe('flow-trace-1');
        expect(seenTraces.get('child-1')).toBe('flow-trace-1');
        expect(seenTraces.get('child-omitted')).not.toBe('flow-trace-1');
        expect(seenTraces.get('bulk-parent')).toBe('flow-bulk-trace-2');
        expect(seenTraces.get('bulk-child')).toBe('flow-bulk-trace-2');
        expect(telemetry.openSpans).toEqual([]);
      } finally {
        await parentWorker?.close(true);
        await childWorker?.close(true);
      }
    }, 15_000);

    test('SandboxedWorker propagates trace context and ends spans on complete, fail, timeout, and stop(true)', async () => {
      harness = await startHarness('otel-sandbox', mode);
      const telemetry = new InMemoryTelemetry();
      const dir = makeTempDir(`sw-${mode}`);
      const proc = writeProcessor(
        dir,
        'otel-proc.ts',
        `export default async (job: any) => {
          if (job.data.action === 'fail') throw new Error('sandbox-boom');
          if (job.data.action === 'hang') {
            await new Promise((r) => setTimeout(r, 10_000));
            return 'never';
          }
          return { receivedMeta: job.opts?.telemetry?.metadata ?? null };
        };`
      );

      const qName = `otel-sw-${mode}-${Bun.randomUUIDv7()}`;
      queue = new Queue<{ action: string }>(qName, {
        telemetry,
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection(), autoBatch: { enabled: false } }),
      });

      sandboxWorker = new SandboxedWorker(qName, {
        processor: proc,
        telemetry,
        concurrency: 1,
        timeout: 200,
        ...(mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      let completedResult: unknown;
      let completedFired = false;
      let spanEndedBeforeCompletedEvent = false;
      let failedEvents = 0;
      sandboxWorker.on('completed', (_j, res) => {
        completedResult = res;
        spanEndedBeforeCompletedEvent = telemetry.openSpans.length === 0;
        completedFired = true;
      });
      sandboxWorker.on('failed', () => {
        failedEvents++;
      });
      await sandboxWorker.start();

      // 1. Complete
      const okCtx: TraceContext = { traceId: 'sbx-trace-ok', spanId: 'sbx-root-ok' };
      const okJob = await telemetry.contextManager.with(okCtx, () =>
        queue!.add('ok', { action: 'ok' })
      );
      await waitForState(queue, okJob.id, 'completed', 10_000);
      await waitUntil(
        () => completedFired && telemetry.openSpans.length === 0,
        'sandboxed completed event and span end',
        5_000
      );
      expect(spanEndedBeforeCompletedEvent).toBe(true);
      expect((completedResult as { receivedMeta: string | null }).receivedMeta).toBeTruthy();

      const okProducer = telemetry.spans.find(
        (s) => s.kind === SpanKind.PRODUCER && s.traceId === 'sbx-trace-ok'
      );
      const okConsumer = telemetry.spans.find(
        (s) => s.kind === SpanKind.CONSUMER && s.traceId === 'sbx-trace-ok'
      );
      expect(okConsumer).toBeDefined();
      expect(okConsumer!.parentSpanId).toBe(okProducer!.spanId);
      expect(okConsumer!.ended).toBe(true);

      // 2. Fail
      const failCtx: TraceContext = { traceId: 'sbx-trace-fail', spanId: 'sbx-root-fail' };
      const failJob = await telemetry.contextManager.with(failCtx, () =>
        queue!.add('fail', { action: 'fail' }, { attempts: 1 })
      );
      await waitForState(queue, failJob.id, 'failed', 10_000);
      await waitUntil(
        () => failedEvents >= 1 && telemetry.openSpans.length === 0,
        'sandboxed fail event and span end',
        5_000
      );
      const failConsumer = telemetry.spans.find(
        (s) => s.kind === SpanKind.CONSUMER && s.traceId === 'sbx-trace-fail'
      );
      expect(failConsumer?.ended).toBe(true);
      expect(failConsumer?.exceptions.length).toBe(1);
      expect((failConsumer?.exceptions[0].exception as Error).message).toContain('sandbox-boom');

      // 3. Timeout
      const toCtx: TraceContext = { traceId: 'sbx-trace-timeout', spanId: 'sbx-root-to' };
      const toJob = await telemetry.contextManager.with(toCtx, () =>
        queue!.add('hang', { action: 'hang' }, { attempts: 1 })
      );
      await waitForState(queue, toJob.id, 'failed', 10_000);
      await waitUntil(
        () => failedEvents >= 2 && telemetry.openSpans.length === 0,
        'sandboxed timeout event and span end',
        5_000
      );
      const toConsumer = telemetry.spans.find(
        (s) => s.kind === SpanKind.CONSUMER && s.traceId === 'sbx-trace-timeout'
      );
      expect(toConsumer?.ended).toBe(true);
      expect(toConsumer?.exceptions.length).toBe(1);
      expect((toConsumer?.exceptions[0].exception as Error).message).toContain('timed out');

      // 4. stop(true) while job is active -> zero leaked open spans!
      await sandboxWorker.stop(true);
      sandboxWorker = new SandboxedWorker(qName, {
        processor: proc,
        telemetry,
        concurrency: 1,
        timeout: 30_000,
        ...(mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      const activeHit = Promise.withResolvers<void>();
      sandboxWorker.on('active', () => activeHit.resolve());
      await sandboxWorker.start();
      const abortCtx: TraceContext = { traceId: 'sbx-trace-stop', spanId: 'sbx-root-stop' };
      await telemetry.contextManager.with(abortCtx, () =>
        queue!.add('hang-stop', { action: 'hang' }, { attempts: 1 })
      );
      await activeHit.promise;
      expect(telemetry.openSpans.length).toBe(1);
      await sandboxWorker.stop(true);
      expect(telemetry.openSpans).toEqual([]);
    }, 20_000);

    test('Worker.processJobManually propagates trace context and records meter metrics', async () => {
      harness = await startHarness('otel-manual', mode);
      const telemetry = new InMemoryTelemetry();
      const qName = `otel-manual-${mode}-${Bun.randomUUIDv7()}`;
      const conn =
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() };

      queue = new Queue<{ v: number }>(qName, { telemetry, ...conn });
      let activeCtxInManual: TraceContext | undefined;
      worker = new Worker<{ v: number }, number>(
        qName,
        async (job) => {
          activeCtxInManual = telemetry.contextManager.active();
          return job.data.v + 1;
        },
        { telemetry, autorun: false, ...conn }
      );

      const rootCtx: TraceContext = { traceId: `manual-trace-${mode}`, spanId: 'manual-root' };
      const added = await telemetry.contextManager.with(rootCtx, () =>
        queue!.add('manual-op', { v: 41 })
      );

      const nextJob = await worker.getNextJob();
      expect(nextJob).toBeDefined();
      await worker.processJobManually(nextJob!, nextJob!.token);
      await waitForState(queue, added.id, 'completed', 10_000);
      await waitUntil(() => telemetry.openSpans.length === 0, 'manual process span ended', 5_000);

      expect(telemetry.openSpans).toEqual([]);
      const producerSpan = telemetry.spans.find((s) => s.kind === SpanKind.PRODUCER);
      const consumerSpan = telemetry.spans.find((s) => s.kind === SpanKind.CONSUMER);
      expect(producerSpan).toBeDefined();
      expect(consumerSpan).toBeDefined();
      expect(consumerSpan!.traceId).toBe(`manual-trace-${mode}`);
      expect(consumerSpan!.parentSpanId).toBe(producerSpan!.spanId);
      expect(activeCtxInManual?.traceId).toBe(`manual-trace-${mode}`);
      expect(activeCtxInManual?.spanId).toBe(consumerSpan!.spanId);
      expect(
        telemetry.counterRecords.some((c) => c.name === 'bunqueue.jobs.completed' && c.value === 1)
      ).toBe(true);
    }, 15_000);
  });
}

describe('Bunqueue Simple Mode, TCP AutoBatch, SQLite Restart, BullMQ compat & Review Focus #5', () => {
  afterEach(() => {
    shutdownManager();
  });

  test('Bunqueue Simple Mode forwards telemetry to Queue and Worker', async () => {
    const telemetry = new InMemoryTelemetry();
    let seenTrace = '';
    const bq = new Bunqueue<{ v: number }, number>(`otel-bq-${Bun.randomUUIDv7()}`, {
      embedded: true,
      telemetry,
      processor: async (job) => {
        seenTrace = telemetry.contextManager.active().traceId;
        return job.data.v * 2;
      },
    });
    try {
      const rootCtx: TraceContext = { traceId: 'simple-trace-42', spanId: 'simple-span-0' };
      const added = await telemetry.contextManager.with(rootCtx, () => bq.add('double', { v: 21 }));
      await waitForState(bq.queue, added.id, 'completed', 5_000);
      await waitUntil(() => telemetry.openSpans.length === 0, 'simple mode span ended', 5_000);
      expect(seenTrace).toBe('simple-trace-42');
      expect(telemetry.openSpans).toEqual([]);
      expect(
        telemetry.counterRecords.some((c) => c.name === 'bunqueue.jobs.completed' && c.value === 1)
      ).toBe(true);
    } finally {
      await bq.close(true);
    }
  }, 15_000);

  test('TCP autoBatch preserves distinct trace contexts for concurrent Queue.add calls', async () => {
    const qm = new QueueManager();
    const telemetry = new InMemoryTelemetry();
    const qName = `otel-autobatch-${Bun.randomUUIDv7()}`;
    const seen = new Map<string, string>();
    let server: ReturnType<typeof createTcpServer> | undefined;
    let q: Queue<{ label: string }> | undefined;
    let w: Worker<{ label: string }, string> | undefined;
    try {
      server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
      const connection = { host: '127.0.0.1', port: server.server.port };
      q = new Queue<{ label: string }>(qName, {
        embedded: false,
        connection,
        telemetry,
        autoBatch: { enabled: true, maxSize: 10, maxDelayMs: 15 },
      });
      w = new Worker<{ label: string }, string>(
        qName,
        async (job) => {
          seen.set(job.data.label, telemetry.contextManager.active().traceId);
          return 'ok';
        },
        { embedded: false, connection, telemetry, concurrency: 2 }
      );
      const [jA, jB] = await Promise.all([
        telemetry.contextManager.with({ traceId: 'req-trace-A', spanId: 'sA' }, () =>
          q!.add('work', { label: 'A' })
        ),
        telemetry.contextManager.with({ traceId: 'req-trace-B', spanId: 'sB' }, () =>
          q!.add('work', { label: 'B' })
        ),
      ]);
      await waitForState(q, jA.id, 'completed', 10_000);
      await waitForState(q, jB.id, 'completed', 10_000);
      await waitUntil(() => telemetry.openSpans.length === 0, 'autobatch spans ended', 5_000);
      expect(seen.get('A')).toBe('req-trace-A');
      expect(seen.get('B')).toBe('req-trace-B');
      expect(telemetry.openSpans).toEqual([]);
    } finally {
      await w?.close(true);
      q?.close();
      server?.stop();
      qm.shutdown();
    }
  }, 15_000);

  test('SQLite persistence preserves opts.telemetry.metadata across broker restart', async () => {
    const dir = makeTempDir('sqlite-restart');
    const dbPath = join(dir, 'otel.db');
    const qName = 'otel-sqlite-restart';
    const telemetry = new InMemoryTelemetry();

    // Phase 1: push job with telemetry over TCP backed by SQLite, then shut down broker
    const qm1 = new QueueManager({ dataPath: dbPath });
    let srv1: ReturnType<typeof createTcpServer> | undefined;
    let q1: Queue<{ step: number }> | undefined;
    let addedId = '';
    try {
      srv1 = createTcpServer(qm1, { hostname: '127.0.0.1', port: 0 });
      q1 = new Queue<{ step: number }>(qName, {
        embedded: false,
        connection: { host: '127.0.0.1', port: srv1.server.port },
        telemetry,
        autoBatch: { enabled: false },
      });
      const added = await telemetry.contextManager.with(
        { traceId: 'sqlite-persist-trace', spanId: 'sqlite-root' },
        () => q1!.add('durable-job', { step: 1 }, { durable: true })
      );
      addedId = added.id;
    } finally {
      q1?.close();
      srv1?.stop();
      qm1.shutdown();
    }

    // Phase 2: restart broker from same SQLite DB and process with Worker
    const qm2 = new QueueManager({ dataPath: dbPath });
    let srv2: ReturnType<typeof createTcpServer> | undefined;
    let q2: Queue<{ step: number }> | undefined;
    let w2: Worker<{ step: number }, string> | undefined;
    let recoveredTraceId = '';
    let recoveredParentSpanId: string | undefined;
    try {
      srv2 = createTcpServer(qm2, { hostname: '127.0.0.1', port: 0 });
      const conn2 = { host: '127.0.0.1', port: srv2.server.port };
      q2 = new Queue<{ step: number }>(qName, { embedded: false, connection: conn2 });
      w2 = new Worker<{ step: number }, string>(
        qName,
        async () => {
          recoveredTraceId = telemetry.contextManager.active().traceId;
          return 'recovered';
        },
        { embedded: false, connection: conn2, telemetry, concurrency: 1 }
      );
      await waitForState(q2, addedId, 'completed', 10_000);
      await waitUntil(() => telemetry.openSpans.length === 0, 'sqlite restart span ended', 5_000);
      const producerSpan = telemetry.spans.find((s) => s.kind === SpanKind.PRODUCER);
      const consumerSpan = telemetry.spans.find((s) => s.kind === SpanKind.CONSUMER);
      recoveredParentSpanId = consumerSpan?.parentSpanId;
      expect(recoveredTraceId).toBe('sqlite-persist-trace');
      expect(recoveredParentSpanId).toBe(producerSpan?.spanId);
      expect(telemetry.openSpans).toEqual([]);
    } finally {
      await w2?.close(true);
      q2?.close();
      srv2?.stop();
      qm2.shutdown();
    }
  }, 15_000);

  test('supports BullMQ-style ContextManager.getMetadata() alongside getMetadataFromContext()', async () => {
    const als = new AsyncLocalStorage<string | undefined>();
    const spans: Array<{ name: string; kind?: SpanKind; ctx?: string; ended: boolean }> = [];
    const bullmqStyleTelemetry: Telemetry<string> = {
      tracer: {
        startSpan(name, options, context) {
          const entry = { name, kind: options?.kind, ctx: context, ended: false };
          spans.push(entry);
          return {
            setSpanOnContext: (ctx) => `${ctx}>${name}`,
            setAttribute() {},
            setAttributes() {},
            addEvent() {},
            recordException() {},
            end() {
              entry.ended = true;
            },
          };
        },
      },
      contextManager: {
        with: (ctx, fn) => als.run(ctx, fn),
        active: () => als.getStore() ?? 'root',
        getMetadata: (ctx) => ctx,
        fromMetadata: (_active, metadata) => metadata,
      },
    };

    const qName = `otel-bullmq-compat-${Bun.randomUUIDv7()}`;
    const q = new Queue<{ ok: boolean }>(qName, {
      embedded: true,
      telemetry: bullmqStyleTelemetry,
    });
    let seenCtx = '';
    const w = new Worker<{ ok: boolean }, string>(
      qName,
      async () => {
        seenCtx = bullmqStyleTelemetry.contextManager.active();
        return 'ok';
      },
      { embedded: true, telemetry: bullmqStyleTelemetry }
    );
    try {
      const added = await bullmqStyleTelemetry.contextManager.with('trace-compat', () =>
        q.add('ping', { ok: true })
      );
      await waitForState(q, added.id, 'completed', 5_000);
      await waitUntil(() => spans.every((s) => s.ended), 'bullmq compat spans ended', 5_000);
      expect(seenCtx).toContain('trace-compat');
      expect(spans.every((s) => s.ended)).toBe(true);
    } finally {
      await w.close(true);
      q.close();
    }
  }, 10_000);

  test('Review Focus #5: throwing Telemetry hooks never break enqueueing/processing or mask processor errors', async () => {
    const dir = makeTempDir('faulty-hooks');
    const proc = writeProcessor(
      dir,
      'faulty-proc.ts',
      `export default async (job: any) => {
        if (job.data.fail) throw new Error('real-sandbox-error');
        return 'sandbox-ok:' + job.data.n;
      };`
    );

    const faultyConfigs: Array<{ label: string; telemetry: Telemetry }> = [
      {
        label: 'all-methods-throw',
        telemetry: {
          tracer: {
            startSpan() {
              throw new Error('startSpan boom');
            },
          },
          contextManager: {
            active() {
              throw new Error('active boom');
            },
            with() {
              throw new Error('with boom');
            },
            getMetadataFromContext() {
              throw new Error('getMetadataFromContext boom');
            },
            fromMetadata() {
              throw new Error('fromMetadata boom');
            },
          },
          meter: {
            createCounter() {
              throw new Error('createCounter boom');
            },
            createHistogram() {
              throw new Error('createHistogram boom');
            },
          },
        },
      },
      {
        label: 'span-and-meter-methods-throw-and-with-throws-after-fn',
        telemetry: {
          tracer: {
            startSpan() {
              return {
                setSpanOnContext() {
                  throw new Error('setSpanOnContext boom');
                },
                setAttribute() {
                  throw new Error('setAttribute boom');
                },
                setAttributes() {
                  throw new Error('setAttributes boom');
                },
                addEvent() {
                  throw new Error('addEvent boom');
                },
                recordException() {
                  throw new Error('recordException boom');
                },
                end() {
                  throw new Error('end boom');
                },
              };
            },
          },
          contextManager: {
            active: () => ({ ok: true }),
            with(_ctx, fn) {
              fn();
              throw new Error('with cleanup boom');
            },
            getMetadataFromContext() {
              throw new Error('getMetadata boom');
            },
            fromMetadata() {
              throw new Error('fromMetadata boom');
            },
          },
          meter: {
            createCounter: () => ({
              add() {
                throw new Error('counter.add boom');
              },
            }),
            createHistogram: () => ({
              record() {
                throw new Error('histogram.record boom');
              },
            }),
          },
        },
      },
      {
        label: 'with-skips-calling-fn-or-swallows-sync-throw',
        telemetry: {
          tracer: {
            startSpan: () => ({
              setSpanOnContext: (ctx) => ctx,
              setAttribute() {},
              setAttributes() {},
              addEvent() {},
              recordException() {
                throw new Error('recordException boom');
              },
              end() {
                throw new Error('end boom');
              },
            }),
          },
          contextManager: {
            active: () => ({}),
            with<T>(_ctx: unknown, _fn: () => T): T {
              return undefined as T;
            },
            getMetadataFromContext: () => 'meta-ok',
            fromMetadata: (ctx) => ctx,
          },
        },
      },
    ];

    for (const { label, telemetry } of faultyConfigs) {
      const qName = `otel-faulty-${label}-${Bun.randomUUIDv7()}`;
      const q = new Queue<{ n: number; fail?: boolean }>(qName, { embedded: true, telemetry });
      const fl = new FlowProducer({ embedded: true, telemetry });
      const results: number[] = [];
      const failedErrors: string[] = [];

      const w = new Worker<{ n: number; fail?: boolean }, number>(
        qName,
        (job) => {
          if (job.data.fail) throw new Error(`real-processor-error:${label}`);
          results.push(job.data.n);
          return job.data.n * 10;
        },
        { embedded: true, telemetry, concurrency: 2 }
      );
      w.on('failed', (_j, err) => failedErrors.push(err.message));

      try {
        const j1 = await q.add('ok', { n: 1 });
        const [j2] = await q.addBulk([{ name: 'bulk-ok', data: { n: 2 } }]);
        const jFail = await q.add('fail', { n: 3, fail: true }, { attempts: 1 });
        const flowNode = await fl.add({
          name: 'flow-ok',
          queueName: qName,
          data: { n: 4 },
        });

        await waitForState(q, j1.id, 'completed', 5_000);
        await waitForState(q, j2.id, 'completed', 5_000);
        await waitForState(q, jFail.id, 'failed', 5_000);
        await waitForState(q, flowNode.job.id, 'completed', 5_000);
        await waitUntil(
          () => failedErrors.length === 1,
          `faulty worker failed event (${label})`,
          5_000
        );

        expect(results.sort()).toEqual([1, 2, 4]);
        expect(failedErrors).toEqual([`real-processor-error:${label}`]);
      } finally {
        await w.close(true);
        await fl.close();
        q.close();
      }

      // SandboxedWorker must also remain unaffected by throwing Telemetry hooks
      const swQName = `otel-faulty-sw-${label}-${Bun.randomUUIDv7()}`;
      const swQ = new Queue<{ n: number; fail?: boolean }>(swQName, { embedded: true, telemetry });
      const sw = new SandboxedWorker(swQName, { processor: proc, telemetry, concurrency: 1 });
      let swFailMsg = '';
      sw.on('failed', (_j, err) => {
        swFailMsg = err.message;
      });
      try {
        await sw.start();
        const swOk = await swQ.add('ok', { n: 7 });
        const swFail = await swQ.add('fail', { n: 8, fail: true }, { attempts: 1 });
        await waitForState(swQ, swOk.id, 'completed', 10_000);
        await waitForState(swQ, swFail.id, 'failed', 10_000);
        await waitUntil(() => swFailMsg !== '', `sandboxed faulty failed event (${label})`, 5_000);
        expect((await swQ.getJob(swOk.id))?.returnvalue).toBe('sandbox-ok:7');
        expect(swFailMsg).toContain('real-sandbox-error');
      } finally {
        await sw.stop(true);
        swQ.close();
      }
    }
  }, 25_000);

  test('Review Focus #5 (Fix 1): async-throwing, bogus-returning, and double-invoking contextManager.with hooks never break jobs, double-run, or mask async errors', async () => {
    const createSpan = () => ({
      setSpanOnContext: <C>(ctx: C) => ctx,
      setAttribute() {},
      setAttributes() {},
      addEvent() {},
      recordException() {},
      end() {},
    });

    const cases: Array<{ label: string; withFn: ContextManager['with'] }> = [
      {
        label: 'async-throws-in-finally',
        withFn: ((_ctx: unknown, fn: () => unknown) =>
          (async () => {
            try {
              await fn();
            } catch {
              // Simulate a finally block throwing over either completion or rejection.
            }
            throw new Error('async-with-cleanup-boom');
          })()) as ContextManager['with'],
      },
      {
        label: 'returns-bogus-resolved-promise',
        withFn: ((_ctx: unknown, fn: () => unknown) => {
          void fn();
          return Promise.resolve('bogus-swallowed-value');
        }) as ContextManager['with'],
      },
      {
        label: 'returns-foreign-rejected-promise',
        withFn: ((_ctx: unknown, fn: () => unknown) => {
          void fn();
          return Promise.reject(new Error('foreign-telemetry-rejection'));
        }) as ContextManager['with'],
      },
      {
        label: 'returns-bogus-primitive-null',
        withFn: ((_ctx: unknown, fn: () => unknown) => {
          void fn();
          return null;
        }) as ContextManager['with'],
      },
      {
        label: 'invokes-callback-twice',
        withFn: ((_ctx: unknown, fn: () => unknown) => {
          const first = fn();
          fn();
          return first;
        }) as ContextManager['with'],
      },
    ];

    for (const { label, withFn } of cases) {
      const telemetry: Telemetry = {
        tracer: { startSpan: createSpan },
        contextManager: {
          active: () => ({ id: label }),
          with: withFn,
          getMetadataFromContext: () => `meta-${label}`,
          fromMetadata: (ctx) => ctx,
        },
      };

      const qName = `otel-with-edge-${label}-${Bun.randomUUIDv7()}`;
      const q = new Queue<{ n: number; failAsync?: boolean }>(qName, {
        embedded: true,
        telemetry,
      });
      const processedIds: string[] = [];
      const failedErrors: string[] = [];

      const w = new Worker<{ n: number; failAsync?: boolean }, number>(
        qName,
        async (job) => {
          processedIds.push(job.id);
          await Bun.sleep(5);
          if (job.data.failAsync) throw new Error(`real-async-error:${label}`);
          return job.data.n * 3;
        },
        { embedded: true, telemetry, concurrency: 2 }
      );
      w.on('failed', (_j, err) => failedErrors.push(err.message));

      try {
        const okJob = await q.add('ok', { n: 5 });
        const failJob = await q.add('fail', { n: 6, failAsync: true }, { attempts: 1 });
        expect(typeof okJob.id).toBe('string');
        expect(typeof failJob.id).toBe('string');

        await waitForState(q, okJob.id, 'completed', 5_000);
        await waitForState(q, failJob.id, 'failed', 5_000);
        await waitUntil(
          () => failedErrors.length === 1,
          `with-edge worker failed event (${label})`,
          5_000
        );

        expect((await q.getJob(okJob.id))?.returnvalue).toBe(15);
        expect(failedErrors).toEqual([`real-async-error:${label}`]);
        // Exact once-per-job execution (double-invoking `with` must not enqueue or process twice)
        expect(processedIds.filter((id) => id === okJob.id).length).toBe(1);
        expect(processedIds.filter((id) => id === failJob.id).length).toBe(1);
        const counts = await q.getJobCountsAsync();
        expect(counts.completed).toBe(1);
        expect(counts.failed).toBe(1);
      } finally {
        await w.close(true);
        q.close();
      }
    }
  }, 20_000);

  test('FlowProducer with telemetry preserves shared-node and cycle rejection without mutating input', async () => {
    const telemetry = new InMemoryTelemetry();
    const fl = new FlowProducer({ embedded: true, telemetry });
    const qName = `otel-flow-cycle-${Bun.randomUUIDv7()}`;
    try {
      // 1. Shared child in FlowProducer.add
      const sharedChild = { name: 'shared', queueName: qName, data: { x: 1 } };
      const sharedTree = {
        name: 'root',
        queueName: qName,
        data: { x: 0 },
        children: [sharedChild, sharedChild],
      };
      await expect(fl.add(sharedTree)).rejects.toThrow('flow contains a cycle or shared node');
      expect((sharedChild as { opts?: unknown }).opts).toBeUndefined();
      expect((sharedTree as { opts?: unknown }).opts).toBeUndefined();

      // 2. Cyclic flow in FlowProducer.add
      const nodeA: { name: string; queueName: string; data: { n: string }; children?: unknown[] } =
        { name: 'a', queueName: qName, data: { n: 'a' } };
      const nodeB = { name: 'b', queueName: qName, data: { n: 'b' }, children: [nodeA] };
      nodeA.children = [nodeB];
      await expect(fl.add(nodeA as any)).rejects.toThrow('flow contains a cycle or shared node');
      expect((nodeA as { opts?: unknown }).opts).toBeUndefined();
      expect((nodeB as { opts?: unknown }).opts).toBeUndefined();

      // 3. Duplicate root in FlowProducer.addBulk
      const dupRoot = { name: 'dup', queueName: qName, data: { x: 2 } };
      await expect(fl.addBulk([dupRoot, dupRoot])).rejects.toThrow(
        'flow contains a cycle or shared node'
      );
      expect((dupRoot as { opts?: unknown }).opts).toBeUndefined();

      // 4. Shared child across two distinct roots in FlowProducer.addBulk
      const crossChild = { name: 'cross', queueName: qName, data: { x: 3 } };
      await expect(
        fl.addBulk([
          { name: 'r1', queueName: qName, data: { x: 1 }, children: [crossChild] },
          { name: 'r2', queueName: qName, data: { x: 2 }, children: [crossChild] },
        ])
      ).rejects.toThrow('flow contains a cycle or shared node');
      expect((crossChild as { opts?: unknown }).opts).toBeUndefined();

      expect(telemetry.openSpans).toEqual([]);
    } finally {
      await fl.close();
    }
  }, 15_000);

  test('producer telemetry ends spans cleanly when malformed inputs or throwing option getters throw', async () => {
    const telemetry = new InMemoryTelemetry();
    const qName = `otel-malformed-${Bun.randomUUIDv7()}`;
    const q = new Queue<{ v: number }>(qName, { embedded: true, telemetry });
    const fl = new FlowProducer({ embedded: true, telemetry });
    try {
      const throwingOpts = {};
      Object.defineProperty(throwingOpts, 'telemetry', {
        enumerable: true,
        get() {
          throw new Error('opts.telemetry getter boom');
        },
      });
      await expect(q.add('bad-getter', { v: 1 }, throwingOpts as any)).rejects.toThrow(
        'opts.telemetry getter boom'
      );
      await expect(q.addBulk([null as any])).rejects.toThrow();
      await expect(fl.addBulk(null as any)).rejects.toThrow();
      const badFlowNode = {};
      Object.defineProperty(badFlowNode, 'opts', {
        enumerable: true,
        get() {
          throw new Error('flow node opts getter boom');
        },
      });
      await expect(fl.add(badFlowNode as any)).rejects.toThrow('flow node opts getter boom');

      expect(telemetry.openSpans).toEqual([]);
      expect(telemetry.spans.length).toBe(4);
      expect(telemetry.spans.every((s) => s.ended && s.exceptions.length === 1)).toBe(true);
    } finally {
      await fl.close();
      q.close();
    }
  }, 15_000);

  test('Worker telemetry aligns metrics and exceptions with manual moveToFailed, moveToDelayed, and WorkerOptions.ttl expiry', async () => {
    // 1. job.moveToFailed(...) returning normally -> failed metric + recorded exception, NOT completed
    {
      const telemetry = new InMemoryTelemetry();
      const qName = `otel-manual-fail-${Bun.randomUUIDv7()}`;
      const q = new Queue<{ ok: boolean }>(qName, { embedded: true, telemetry });
      const w = new Worker<{ ok: boolean }, string>(
        qName,
        async (job) => {
          await job.moveToFailed(new Error('explicit-manual-fail'), job.token);
          return 'ignored-normal-return';
        },
        { embedded: true, telemetry, concurrency: 1 }
      );
      try {
        const added = await q.add('m-fail', { ok: false }, { attempts: 1 });
        await waitForState(q, added.id, 'failed', 5_000);
        await waitUntil(() => telemetry.openSpans.length === 0, 'manual fail span ended', 5_000);

        expect(telemetry.openSpans).toEqual([]);
        const consumer = telemetry.spans.find((s) => s.kind === SpanKind.CONSUMER);
        expect(consumer?.exceptions.length).toBe(1);
        expect((consumer?.exceptions[0].exception as Error).message).toBe('explicit-manual-fail');
        expect(
          telemetry.counterRecords.filter((c) => c.name === 'bunqueue.jobs.failed').length
        ).toBe(1);
        expect(
          telemetry.counterRecords.filter((c) => c.name === 'bunqueue.jobs.completed').length
        ).toBe(0);
      } finally {
        await w.close(true);
        q.close();
      }
    }

    // 2. job.moveToDelayed(...) returning normally -> span ends cleanly with neither completed nor failed metric
    {
      const telemetry = new InMemoryTelemetry();
      const qName = `otel-manual-delay-${Bun.randomUUIDv7()}`;
      const q = new Queue<{ ok: boolean }>(qName, { embedded: true, telemetry });
      const w = new Worker<{ ok: boolean }, string>(
        qName,
        async (job) => {
          await job.moveToDelayed(Date.now() + 60_000, job.token);
          return 'parked';
        },
        { embedded: true, telemetry, concurrency: 1 }
      );
      try {
        const added = await q.add('m-delay', { ok: true });
        await waitForState(q, added.id, 'delayed', 5_000);
        await waitUntil(() => telemetry.openSpans.length === 0, 'manual delay span ended', 5_000);

        expect(telemetry.openSpans).toEqual([]);
        const consumer = telemetry.spans.find((s) => s.kind === SpanKind.CONSUMER);
        expect(consumer?.ended).toBe(true);
        expect(consumer?.exceptions).toEqual([]);
        expect(
          telemetry.counterRecords.filter((c) => c.name === 'bunqueue.jobs.completed').length
        ).toBe(0);
        expect(
          telemetry.counterRecords.filter((c) => c.name === 'bunqueue.jobs.failed').length
        ).toBe(0);
      } finally {
        await w.close(true);
        q.close();
      }
    }

    // 3. WorkerOptions.ttl expires while processor ignores AbortSignal and resolves normally -> failed metric + TTL exception
    {
      const telemetry = new InMemoryTelemetry();
      const qName = `otel-ttl-expire-${Bun.randomUUIDv7()}`;
      const q = new Queue<{ slow: boolean }>(qName, { embedded: true, telemetry });
      const w = new Worker<{ slow: boolean }, string>(
        qName,
        async () => {
          await Bun.sleep(120);
          return 'late-normal-return';
        },
        { embedded: true, telemetry, concurrency: 1, ttl: 35 }
      );
      try {
        const added = await q.add('slow-ttl', { slow: true }, { attempts: 1 });
        await waitForState(q, added.id, 'failed', 5_000);
        await waitUntil(() => telemetry.openSpans.length === 0, 'worker ttl span ended', 5_000);

        expect(telemetry.openSpans).toEqual([]);
        const consumer = telemetry.spans.find((s) => s.kind === SpanKind.CONSUMER);
        expect(consumer?.exceptions.length).toBe(1);
        expect((consumer?.exceptions[0].exception as Error).message).toContain(
          'exceeded worker TTL'
        );
        expect(
          telemetry.counterRecords.filter((c) => c.name === 'bunqueue.jobs.failed').length
        ).toBe(1);
        expect(
          telemetry.counterRecords.filter((c) => c.name === 'bunqueue.jobs.completed').length
        ).toBe(0);
      } finally {
        await w.close(true);
        q.close();
      }
    }
  }, 20_000);
});
