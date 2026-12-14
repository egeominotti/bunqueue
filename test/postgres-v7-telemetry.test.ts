import { afterAll, describe, expect, test } from 'bun:test';
import { AsyncLocalStorage } from 'node:async_hooks';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import {
  FlowProducer,
  Queue,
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
import { waitForState, waitUntil } from './docs-guide-support';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(prefix: string): string {
  const ns = `v7-otel-${prefix}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

interface PgTraceContext {
  readonly traceId: string;
  readonly spanId: string;
  readonly parentSpanId?: string;
}

interface PgRecordedSpan {
  readonly name: string;
  readonly kind: SpanKind | undefined;
  readonly traceId: string;
  readonly spanId: string;
  readonly parentSpanId: string | undefined;
  readonly attributes: Record<string, AttributeValue | undefined>;
  readonly exceptions: Array<{ exception: Exception; time?: TimeInput }>;
  ended: boolean;
}

class PgInMemoryTelemetry implements Telemetry<PgTraceContext> {
  readonly spans: PgRecordedSpan[] = [];
  readonly counters: Array<{ name: string; value: number; attributes?: Attributes }> = [];
  readonly histograms: Array<{ name: string; value: number; attributes?: Attributes }> = [];
  readonly als = new AsyncLocalStorage<PgTraceContext | undefined>();
  private seq = 0;

  readonly tracer: Tracer<PgTraceContext>;
  readonly contextManager: ContextManager<PgTraceContext>;
  readonly meter: Meter;

  constructor() {
    const nextId = (prefix: string): string => `${prefix}-${++this.seq}`;
    this.tracer = {
      startSpan: (
        name: string,
        options?: SpanOptions,
        context?: PgTraceContext
      ): Span<PgTraceContext> => {
        const parent = context ?? this.als.getStore();
        const traceId = options?.root || !parent ? nextId('pg-trace') : parent.traceId;
        const spanId = nextId('pg-span');
        const record: PgRecordedSpan = {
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
          setSpanOnContext: (): PgTraceContext => ({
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
          addEvent: (): void => undefined,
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
      with: <T>(context: PgTraceContext, fn: () => T): T => this.als.run(context, fn),
      active: (): PgTraceContext =>
        this.als.getStore() ?? { traceId: nextId('root-t'), spanId: nextId('root-s') },
      getMetadataFromContext: (context: PgTraceContext): string =>
        JSON.stringify({ traceId: context.traceId, spanId: context.spanId }),
      fromMetadata: (activeContext: PgTraceContext, metadata: string): PgTraceContext => {
        try {
          const parsed = JSON.parse(metadata) as { traceId?: string; spanId?: string };
          if (typeof parsed.traceId === 'string' && typeof parsed.spanId === 'string') {
            return { traceId: parsed.traceId, spanId: parsed.spanId };
          }
        } catch {
          // Ignore malformed metadata
        }
        return activeContext;
      },
    };
    this.meter = {
      createCounter: (name: string): Counter => ({
        add: (value: number, attributes?: Attributes): void => {
          this.counters.push({ name, value, attributes });
        },
      }),
      createHistogram: (name: string): Histogram => ({
        record: (value: number, attributes?: Attributes): void => {
          this.histograms.push({ name, value, attributes });
        },
      }),
    };
  }
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)('PostgreSQL Pluggable OpenTelemetry Telemetry', () => {
  test('Queue.add -> PostgreSQL -> broker restart -> Worker propagates trace context and respects omitContext', async () => {
    const ns = nextNamespace('queue-worker');
    const qName = 'pg-otel-queue';
    const telemetry = new PgInMemoryTelemetry();

    // Broker 1 admits both a traced job and an omitContext job into PostgreSQL
    const broker1 = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'otel-broker-1',
        pollIntervalMs: 25,
      },
    });
    let server1: ReturnType<typeof createTcpServer> | undefined;
    let q1: Queue<{ kind: string }> | undefined;

    let tracedId = '';
    let omittedId = '';
    try {
      await broker1.waitUntilReady();
      server1 = createTcpServer(broker1, { hostname: '127.0.0.1', port: 0 });
      q1 = new Queue<{ kind: string }>(qName, {
        embedded: false,
        connection: { host: '127.0.0.1', port: server1.server.port },
        telemetry,
        autoBatch: { enabled: false },
      });

      const rootCtx: PgTraceContext = { traceId: 'pg-e2e-trace-1', spanId: 'pg-root-1' };
      const [tracedJob, omittedJob] = await telemetry.contextManager.with(rootCtx, () =>
        Promise.all([
          q1!.add('traced', { kind: 'traced' }),
          q1!.add('omitted', { kind: 'omitted' }, { telemetry: { omitContext: true } }),
        ])
      );
      tracedId = tracedJob.id;
      omittedId = omittedJob.id;
    } finally {
      q1?.close();
      server1?.stop();
      await broker1.shutdownPostgres();
    }

    // Broker 2 starts cold on the same PostgreSQL namespace and processes both jobs
    const broker2 = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'otel-broker-2',
        pollIntervalMs: 25,
      },
    });
    let server2: ReturnType<typeof createTcpServer> | undefined;
    let q2: Queue<{ kind: string }> | undefined;
    let worker: Worker<{ kind: string }, string> | undefined;

    try {
      await broker2.waitUntilReady();
      server2 = createTcpServer(broker2, { hostname: '127.0.0.1', port: 0 });
      const conn2 = { host: '127.0.0.1', port: server2.server.port };
      q2 = new Queue<{ kind: string }>(qName, { embedded: false, connection: conn2 });

      const seen = new Map<string, { traceId: string; metadata?: string }>();
      worker = new Worker<{ kind: string }, string>(
        qName,
        async (job) => {
          seen.set(job.data.kind, {
            traceId: telemetry.contextManager.active().traceId,
            metadata: job.opts.telemetry?.metadata,
          });
          return 'pg-ok';
        },
        { embedded: false, connection: conn2, telemetry, concurrency: 2 }
      );

      await waitForState(q2, tracedId, 'completed', 10_000);
      await waitForState(q2, omittedId, 'completed', 10_000);
      await waitUntil(
        () => telemetry.spans.every((s) => s.ended),
        'PG worker telemetry spans ended',
        5_000
      );

      const producerSpan = telemetry.spans.find(
        (s) => s.kind === SpanKind.PRODUCER && s.attributes['bunqueue.job.id'] === tracedId
      );
      const consumerSpan = telemetry.spans.find(
        (s) => s.kind === SpanKind.CONSUMER && s.attributes['bunqueue.job.id'] === tracedId
      );
      expect(producerSpan).toBeDefined();
      expect(consumerSpan).toBeDefined();
      expect(consumerSpan!.traceId).toBe('pg-e2e-trace-1');
      expect(consumerSpan!.parentSpanId).toBe(producerSpan!.spanId);

      expect(seen.get('traced')?.traceId).toBe('pg-e2e-trace-1');
      expect(seen.get('traced')?.metadata).toBeTruthy();
      expect(seen.get('omitted')?.metadata).toBeUndefined();
      expect(seen.get('omitted')?.traceId).not.toBe('pg-e2e-trace-1');
      expect(telemetry.spans.every((s) => s.ended)).toBe(true);
      expect(
        telemetry.counters.filter((c) => c.name === 'bunqueue.jobs.completed').length
      ).toBeGreaterThanOrEqual(2);
    } finally {
      await worker?.close(true);
      q2?.close();
      server2?.stop();
      await broker2.shutdownPostgres();
    }
  }, 30_000);

  test('FlowProducer.add propagates trace context to parent and children across PostgreSQL', async () => {
    const ns = nextNamespace('flow');
    const parentQ = 'pg-otel-flow-parent';
    const childQ = 'pg-otel-flow-child';
    const telemetry = new PgInMemoryTelemetry();

    const broker = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'otel-flow-broker',
        pollIntervalMs: 25,
      },
    });
    let server: ReturnType<typeof createTcpServer> | undefined;
    let flow: FlowProducer | undefined;
    let qParent: Queue | undefined;
    let wParent: Worker<{ role: string }, string> | undefined;
    let wChild: Worker<{ role: string }, string> | undefined;

    try {
      await broker.waitUntilReady();
      server = createTcpServer(broker, { hostname: '127.0.0.1', port: 0 });
      const connection = { host: '127.0.0.1', port: server.server.port };

      flow = new FlowProducer({ embedded: false, connection, telemetry });
      qParent = new Queue(parentQ, { embedded: false, connection });
      const seen = new Map<string, string>();
      wParent = new Worker<{ role: string }, string>(
        parentQ,
        async (job) => {
          seen.set(job.data.role, telemetry.contextManager.active().traceId);
          return 'parent-ok';
        },
        { embedded: false, connection, telemetry, concurrency: 1 }
      );
      wChild = new Worker<{ role: string }, string>(
        childQ,
        async (job) => {
          seen.set(job.data.role, telemetry.contextManager.active().traceId);
          return 'child-ok';
        },
        { embedded: false, connection, telemetry, concurrency: 2 }
      );

      const flowRoot: PgTraceContext = { traceId: 'pg-flow-trace-99', spanId: 'pg-flow-0' };
      const node = await telemetry.contextManager.with(flowRoot, () =>
        flow!.add({
          name: 'aggregate',
          queueName: parentQ,
          data: { role: 'parent' },
          children: [
            { name: 'fetch-a', queueName: childQ, data: { role: 'child-a' } },
            { name: 'fetch-b', queueName: childQ, data: { role: 'child-b' } },
          ],
        })
      );

      await waitForState(qParent, node.job.id, 'completed', 10_000);
      await waitUntil(
        () => telemetry.spans.every((s) => s.ended),
        'PG flow telemetry spans ended',
        5_000
      );
      expect(seen.get('child-a')).toBe('pg-flow-trace-99');
      expect(seen.get('child-b')).toBe('pg-flow-trace-99');
      expect(seen.get('parent')).toBe('pg-flow-trace-99');
      expect(telemetry.spans.every((s) => s.ended)).toBe(true);
    } finally {
      await wParent?.close(true);
      await wChild?.close(true);
      await flow?.close();
      qParent?.close();
      server?.stop();
      await broker.shutdownPostgres();
    }
  }, 30_000);
});
