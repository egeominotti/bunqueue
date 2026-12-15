import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import {
  JobScheduler,
  Queue,
  QueueEvents,
  QueueEventsProducer,
  SpanKind,
  Worker,
  isJobScheduler,
  shutdownManager,
  type Attributes,
  type Gauge,
  type JobSchedulerJson,
  type RepeatStrategy,
  type Span,
  type Telemetry,
} from '../src/client';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

interface RecordedSpan {
  name: string;
  kind?: SpanKind;
  attributes?: Attributes;
  ended: boolean;
  exceptions: unknown[];
}

interface RecordedGaugePoint {
  name: string;
  value: number;
  attributes?: Attributes;
}

function createCapturingTelemetry(): {
  telemetry: Telemetry<Record<string, string>>;
  spans: RecordedSpan[];
  gauges: RecordedGaugePoint[];
} {
  const spans: RecordedSpan[] = [];
  const gauges: RecordedGaugePoint[] = [];
  let activeContext: Record<string, string> = {};

  const telemetry: Telemetry<Record<string, string>> = {
    tracer: {
      startSpan(name, options) {
        const entry: RecordedSpan = {
          name,
          kind: options?.kind,
          attributes: options?.attributes,
          ended: false,
          exceptions: [],
        };
        spans.push(entry);
        const span: Span<Record<string, string>> = {
          setSpanOnContext: (ctx) => ({ ...ctx, span: name }),
          setAttribute: (k, v) => {
            entry.attributes = { ...entry.attributes, [k]: v };
          },
          setAttributes: (attrs) => {
            entry.attributes = { ...entry.attributes, ...attrs };
          },
          addEvent: () => {},
          recordException: (err) => {
            entry.exceptions.push(err);
          },
          end: () => {
            entry.ended = true;
          },
        };
        return span;
      },
    },
    contextManager: {
      active: () => activeContext,
      with: (ctx, fn) => {
        const prev = activeContext;
        activeContext = ctx;
        try {
          return fn();
        } finally {
          activeContext = prev;
        }
      },
      getMetadataFromContext: (ctx) => JSON.stringify(ctx),
      fromMetadata: (ctx, metadata) => ({
        ...ctx,
        ...(JSON.parse(metadata) as Record<string, string>),
      }),
    },
    meter: {
      createCounter: () => ({ add: () => {} }),
      createHistogram: () => ({ record: () => {} }),
      createGauge: (name): Gauge => ({
        record: (value, attributes) => {
          gauges.push({ name, value, attributes });
        },
      }),
    },
  };

  return { telemetry, spans, gauges };
}

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 5_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

type Mode = 'embedded' | 'tcp';

interface Harness {
  readonly mode: Mode;
  readonly dataPath: string;
  readonly connection?: { host: string; port: number; pingInterval: number; poolSize: number };
  readonly manager?: QueueManager;
  readonly server?: TcpServer;
  close(): Promise<void>;
}

async function startHarness(mode: Mode): Promise<Harness> {
  const dir = mkdtempSync(join(tmpdir(), `bq-w2c-${mode}-`));
  const dataPath = join(dir, 'queue.db');
  if (mode === 'embedded') {
    shutdownManager();
    return {
      mode,
      dataPath,
      async close() {
        shutdownManager();
        rmSync(dir, { recursive: true, force: true });
      },
    };
  }
  const manager = new QueueManager({ dataPath });
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  return {
    mode,
    dataPath,
    connection: { host: '127.0.0.1', port: server.server.port, pingInterval: 0, poolSize: 2 },
    manager,
    server,
    async close() {
      server.stop();
      manager.shutdown();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

let activeHarness: Harness | null = null;
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop()!;
    await fn();
  }
  if (activeHarness) {
    await activeHarness.close();
    activeHarness = null;
  }
});

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`BullMQ v6 Queue, JobScheduler & QueueEventsProducer (${mode})`, () => {
    test('Queue options (prefix, streams, skipMetasUpdate), getters (defaultJobOptions, qualifiedName, closing), getMeta, removeRateLimitKey, recordJobCountsMetric, getRanges, trace, getQueueEvents', async () => {
      activeHarness = await startHarness(mode);
      const { telemetry, spans, gauges } = createCapturingTelemetry();
      const baseOpts =
        mode === 'embedded'
          ? { embedded: true, dataPath: activeHarness.dataPath }
          : {
              embedded: false,
              connection: activeHarness.connection,
              autoBatch: { enabled: false },
            };

      const qDefault = new Queue('orders', baseOpts);
      const qPrefixed = new Queue<{ seq: number }, string>('orders', {
        ...baseOpts,
        prefix: 'myapp',
        defaultJobOptions: { attempts: 4, priority: 2 },
        streams: { events: { maxLen: 250 } },
        skipMetasUpdate: true,
        telemetry,
      });
      const qColonPrefix = new Queue('orders', { ...baseOpts, prefixKey: 'dev:' });
      cleanups.push(
        () => qDefault.disconnect(),
        () => qPrefixed.disconnect(),
        () => qColonPrefix.disconnect()
      );

      expect(qDefault.qualifiedName).toBe('bull:orders');
      expect(qDefault.defaultJobOptions).toEqual({});
      expect(qPrefixed.qualifiedName).toBe('myapp:orders');
      expect(qPrefixed.defaultJobOptions).toEqual({ attempts: 4, priority: 2 });
      expect(qColonPrefix.qualifiedName).toBe('dev:orders');
      expect(qPrefixed.closing).toBeUndefined();

      // Prefix isolation: jobs in myapp:orders do not leak into bull:orders
      // Note: defaultJobOptions has priority: 2 -> jPrio lands in 'prioritized', explicit priority: 0 lands in 'waiting'
      const j1 = await qPrefixed.add('a', { seq: 1 }, { priority: 0 });
      const j2 = await qPrefixed.add('b', { seq: 2 }, { priority: 0 });
      const jPrio = await qPrefixed.add('p', { seq: 99 });
      const j3 = await qPrefixed.add('c', { seq: 3 }, { delay: 60_000, priority: 0 });
      expect(await qDefault.countAsync()).toBe(0);

      // getRanges: single state, multi-state, inclusive bounds, asc/desc, wait alias, prioritized, empty
      expect(await qPrefixed.getRanges([], 0, -1, true)).toEqual([]);
      const waitAsc = await qPrefixed.getRanges('wait', 0, -1, true);
      expect(waitAsc).toEqual([j1.id, j2.id]);
      expect(await qPrefixed.getRanges('waiting', 0, 0, true)).toEqual([j1.id]);
      expect(await qPrefixed.getRanges('waiting', 0, 1, true)).toEqual([j1.id, j2.id]);
      expect(await qPrefixed.getRanges('waiting', 0, -1, false)).toEqual([j2.id, j1.id]);
      expect(await qPrefixed.getRanges('prioritized', 0, -1, true)).toEqual([jPrio.id]);
      const combined = await qPrefixed.getRanges(['waiting', 'delayed'], 0, -1, true);
      expect(combined).toEqual([j1.id, j2.id, j3.id]);
      expect(await qPrefixed.getRanges()).toHaveLength(3);

      // getMeta reflects pause, concurrency, version, and streams.events.maxLen
      await qPrefixed.pauseAsync();
      await qPrefixed.setGlobalConcurrencyAsync(7);
      const pausedMeta = await qPrefixed.getMeta();
      expect(pausedMeta.paused).toBe(true);
      expect(pausedMeta.maxLenEvents).toBe(250);
      expect(pausedMeta.concurrency).toBe(7);
      expect(pausedMeta.version).toMatch(/^bunqueue:/);

      await qPrefixed.resumeAsync();
      await qPrefixed.removeGlobalConcurrencyAsync();
      const resumedMeta = await qPrefixed.getMeta();
      expect(resumedMeta.paused).toBe(false);
      expect(resumedMeta.concurrency).toBeNull();

      // removeRateLimitKey clears global rate limit
      await qPrefixed.setGlobalRateLimitAsync(5, 2_000);
      expect(await qPrefixed.getGlobalRateLimit()).toEqual({ max: 5, duration: 2_000 });
      await qPrefixed.removeRateLimitKey();
      expect(await qPrefixed.getGlobalRateLimit()).toBeNull();

      // recordJobCountsMetric records real gauge values (and is safe no-op without telemetry)
      await qDefault.recordJobCountsMetric();
      await qPrefixed.recordJobCountsMetric();
      const waitingPoint = gauges.find(
        (g) =>
          g.attributes?.['bunqueue.queue.name'] === 'orders' &&
          g.attributes?.['bunqueue.queue.jobs.state'] === 'waiting'
      );
      const delayedPoint = gauges.find(
        (g) =>
          g.attributes?.['bunqueue.queue.name'] === 'orders' &&
          g.attributes?.['bunqueue.queue.jobs.state'] === 'delayed'
      );
      expect(waitingPoint?.value).toBe(2);
      expect(delayedPoint?.value).toBe(1);

      // trace wraps callback and propagates metadata
      const traced = await qPrefixed.trace(
        SpanKind.PRODUCER,
        'custom-op',
        'orders',
        async (span, dstMeta) => {
          span?.setAttribute('custom.tag', 'yes');
          expect(dstMeta).toContain('custom-op orders');
          return 42;
        },
        JSON.stringify({ traceId: 'abc-123' })
      );
      expect(traced).toBe(42);
      const customSpan = spans.find((s) => s.name === 'custom-op orders');
      expect(customSpan).toBeDefined();
      expect(customSpan!.ended).toBe(true);
      expect(customSpan!.attributes?.['custom.tag']).toBe('yes');

      // getQueueEvents lazily returns singleton QueueEvents and receives real events
      const qe1 = qPrefixed.getQueueEvents();
      const qe2 = qPrefixed.getQueueEvents();
      expect(qe1).toBe(qe2);
      await qe1.waitUntilReady();

      const seenWaiting: Array<{ jobId: string; id?: string }> = [];
      qe1.on('waiting', (data, id) => seenWaiting.push({ jobId: data.jobId, id }));
      const j4 = await qPrefixed.add('d', { seq: 4 });
      await waitUntil(
        () => seenWaiting.some((e) => e.jobId === j4.id),
        'getQueueEvents waiting event'
      );
      expect(seenWaiting[0].id).toMatch(/^\d+-\d+$/);

      // closing getter tracks disconnect/close and closes lazy QueueEvents
      const closingPromise = qPrefixed.disconnect();
      expect(qPrefixed.closing).toBe(closingPromise);
      await closingPromise;
      await expect(qe1.waitUntilReady()).rejects.toThrow(/closed/i);
    });

    test('Standalone JobScheduler CRUD, RepeatOpts (startDate, endDate, tz, key), JobSchedulerJson, and custom RepeatStrategy', async () => {
      activeHarness = await startHarness(mode);
      const { telemetry, spans } = createCapturingTelemetry();
      const baseOpts =
        mode === 'embedded'
          ? { embedded: true, dataPath: activeHarness.dataPath }
          : { embedded: false, connection: activeHarness.connection };

      const scheduler = new JobScheduler('billing', {
        ...baseOpts,
        prefix: 'acme',
        telemetry,
      });
      cleanups.push(() => scheduler.close());

      expect(isJobScheduler(scheduler)).toBe(true);
      expect(isJobScheduler({})).toBe(false);
      expect(isJobScheduler(null)).toBe(false);
      expect(scheduler.name).toBe('billing');
      expect(scheduler.qualifiedName).toBe('acme:billing');
      expect(scheduler.closing).toBeUndefined();

      await scheduler.waitUntilReady();

      const startMs = Date.now() + 60_000;
      const endMs = startMs + 48 * 3_600_000;
      const upserted: JobSchedulerJson<{ plan: string }> | null =
        await scheduler.upsertJobScheduler(
          'invoice-daily',
          {
            pattern: '0 9 * * *',
            tz: 'Europe/Rome',
            startDate: new Date(startMs),
            endDate: new Date(endMs).toISOString(),
            key: 'custom:invoice-key',
            limit: 10,
          },
          {
            name: 'generate-invoice',
            data: { plan: 'pro' },
            opts: { attempts: 3, priority: 5 },
          }
        );

      expect(upserted).not.toBeNull();
      expect(upserted!.id).toBe('invoice-daily');
      expect(upserted!.key).toBe('custom:invoice-key');
      expect(upserted!.name).toBe('generate-invoice');
      expect(upserted!.pattern).toBe('0 9 * * *');
      expect(upserted!.tz).toBe('Europe/Rome');
      expect(upserted!.startDate).toBe(startMs);
      expect(upserted!.endDate).toBe(endMs);
      expect(upserted!.next).toBeGreaterThanOrEqual(startMs);
      expect(upserted!.next).toBeLessThanOrEqual(endMs);
      expect(upserted!.limit).toBe(10);
      expect(upserted!.iterationCount).toBe(0);
      expect(upserted!.template?.data).toEqual({ plan: 'pro' });
      expect(upserted!.template?.opts?.attempts).toBe(3);
      expect(upserted!.template?.opts?.priority).toBe(5);

      const fetched = await scheduler.getJobScheduler<{ plan: string }>('invoice-daily');
      const fetchedAlias = await scheduler.getScheduler<{ plan: string }>('invoice-daily');
      expect(fetched).toEqual(upserted);
      expect(fetchedAlias).toEqual(upserted);
      expect(await scheduler.isJobScheduler('invoice-daily')).toBe(true);
      expect(await scheduler.isJobScheduler('missing-id')).toBe(false);

      // Second scheduler to verify list pagination and counts
      const intervalStart = Date.now() + 30_000;
      await scheduler.upsertJobScheduler(
        'heartbeat',
        { every: 15_000, startDate: intervalStart },
        { name: 'ping', data: { ok: true } }
      );
      expect(await scheduler.getJobSchedulersCount()).toBe(2);
      expect(await scheduler.getSchedulersCount()).toBe(2);

      const allAsc = await scheduler.getJobSchedulers(0, -1, true);
      expect(allAsc).toHaveLength(2);
      expect(allAsc[0].id).toBe('heartbeat');
      expect(allAsc[0].next).toBe(intervalStart);
      expect(allAsc[1].id).toBe('invoice-daily');

      // Past endDate yields next === 0
      const expired = await scheduler.upsertJobScheduler('expired-one', {
        every: 5_000,
        endDate: Date.now() - 10_000,
      });
      expect(expired?.next).toBe(0);

      // Invalid startDate / endDate throws
      await expect(
        scheduler.upsertJobScheduler('bad-date', { every: 5_000, startDate: 'not-a-date' })
      ).rejects.toThrow(/startDate/i);

      // Custom RepeatStrategy on both JobScheduler and Queue
      const strategyCalls: Array<{ millis: number; jobName?: string }> = [];
      const customStrategy: RepeatStrategy = async (millis, _opts, jobName) => {
        strategyCalls.push({ millis, jobName });
        return millis + 120_000;
      };
      const strategyScheduler = new JobScheduler('strategy-q', {
        ...baseOpts,
        settings: { repeatStrategy: customStrategy },
      });
      cleanups.push(() => strategyScheduler.close());

      const beforeStrategy = Date.now();
      const customRes = await strategyScheduler.upsertJobScheduler(
        'rrule-sched',
        { pattern: 'RRULE:FREQ=DAILY' },
        { name: 'rrule-job', data: { r: 1 } }
      );
      expect(strategyCalls).toHaveLength(1);
      expect(strategyCalls[0].jobName).toBe('rrule-job');
      expect(customRes).not.toBeNull();
      expect(customRes!.next).toBeGreaterThanOrEqual(beforeStrategy + 120_000);

      // Strategy returning undefined yields null
      const noopStrategyScheduler = new JobScheduler('noop-strategy-q', {
        ...baseOpts,
        settings: { repeatStrategy: () => undefined },
      });
      cleanups.push(() => noopStrategyScheduler.close());
      expect(await noopStrategyScheduler.upsertJobScheduler('none', {})).toBeNull();

      // Queue also honors settings.repeatStrategy
      const qStrategy = new Queue('q-strategy', {
        ...baseOpts,
        settings: { repeatStrategy: (millis) => millis + 90_000 },
      });
      cleanups.push(() => qStrategy.disconnect());
      const qBefore = Date.now();
      const qSched = await qStrategy.upsertJobScheduler('q-custom', {}, { name: 'custom-q-job' });
      expect(qSched).not.toBeNull();
      expect(qSched!.next).toBeGreaterThanOrEqual(qBefore + 90_000);

      // trace on JobScheduler
      const traceVal = await scheduler.trace(
        SpanKind.INTERNAL,
        'sched-check',
        'billing',
        () => 'ok'
      );
      expect(traceVal).toBe('ok');
      expect(spans.some((s) => s.name === 'sched-check billing' && s.ended)).toBe(true);

      // Verify iterationCount increments when a scheduler actually fires
      await scheduler.upsertJobScheduler(
        'firing-sched',
        { every: 60_000, immediately: true, limit: 2 },
        { name: 'fired-job', data: { ping: 1 } }
      );
      await waitUntil(async () => {
        const s = await scheduler.getJobScheduler('firing-sched');
        return (s?.iterationCount ?? 0) >= 1;
      }, 'firing-sched iterationCount >= 1');
      const fired = await scheduler.getJobScheduler('firing-sched');
      expect(fired?.iterationCount).toBeGreaterThanOrEqual(1);
      await scheduler.removeJobScheduler('firing-sched');

      // Remove scheduler
      expect(await scheduler.removeJobScheduler('heartbeat')).toBe(true);
      expect(await scheduler.getJobScheduler('heartbeat')).toBeNull();
      expect(await scheduler.isJobScheduler('heartbeat')).toBe(false);

      // closing / disconnect / closed guard
      const p = scheduler.disconnect();
      expect(scheduler.closing).toBe(p);
      await p;
      await expect(scheduler.waitUntilReady()).rejects.toThrow(/closed/i);
      await expect(scheduler.getJobSchedulersCount()).rejects.toThrow(/closed/i);
    });

    test('QueueEventsProducer.waitUntilReady resolves and rejects after close', async () => {
      activeHarness = await startHarness(mode);
      const baseOpts =
        mode === 'embedded'
          ? { embedded: true, dataPath: activeHarness.dataPath }
          : { embedded: false, connection: activeHarness.connection };

      const producer = new QueueEventsProducer('custom-events-q', baseOpts);
      const events = new QueueEvents('custom-events-q', baseOpts);
      cleanups.push(
        () => producer.close(),
        () => events.close()
      );

      await producer.waitUntilReady();
      await events.waitUntilReady();

      const received: Array<{ payload: Record<string, unknown>; id?: string }> = [];
      events.on('audit:ping', (payload, id) => {
        received.push({ payload: payload as Record<string, unknown>, id });
      });

      await producer.publishEvent({ eventName: 'audit:ping', actor: 'w2c' });
      await waitUntil(() => received.length === 1, 'custom event received');
      expect(received[0].payload.actor).toBe('w2c');
      expect(received[0].id).toMatch(/^\d+-\d+$/);

      await producer.close();
      await expect(producer.waitUntilReady()).rejects.toThrow(/closed/i);
    });

    test('#28 & #30: JobScheduler rejects legacy flat connection options unless embedded:true, and Queue.getQueueEvents recreates externally closed instance & throws when Queue is closed', async () => {
      activeHarness = await startHarness(mode);
      const baseOpts =
        mode === 'embedded'
          ? { embedded: true, dataPath: activeHarness.dataPath }
          : { embedded: false, connection: activeHarness.connection };

      // #28: JobScheduler rejects legacy flat host/port without embedded: true
      expect(
        () =>
          new JobScheduler('legacy-sched', {
            host: '127.0.0.1',
            port: 6789,
          } as never)
      ).toThrow(/connection/i);

      // #30: Queue.getQueueEvents recreates instance when externally closed & throws once Queue is closed
      const q = new Queue<{ n: number }>('qe-lifecycle-q', baseOpts);
      cleanups.push(() => q.disconnect());

      const qe1 = q.getQueueEvents();
      await qe1.waitUntilReady();
      qe1.close();

      const qe2 = q.getQueueEvents();
      expect(qe2).not.toBe(qe1);
      await qe2.waitUntilReady();

      const seen: string[] = [];
      qe2.on('waiting', (data) => seen.push(data.jobId));
      const added = await q.add('ping', { n: 1 });
      await waitUntil(() => seen.includes(added.id), 'recreated QueueEvents receives waiting');

      await q.disconnect();
      expect(() => q.getQueueEvents()).toThrow(/closed/i);
      await expect(qe2.waitUntilReady()).rejects.toThrow(/closed/i);
    });
  });
}

describe('QueueEvents lastEventId replay & monotonic eventId (embedded)', () => {
  test('emits real monotonic eventIds and replays from 0-0, specific cursor, $, autorun:false, and eventTypes filter', async () => {
    activeHarness = await startHarness('embedded');
    const queue = new Queue<{ n: number }, number>('replay-q', {
      embedded: true,
      dataPath: activeHarness.dataPath,
    });
    const worker = new Worker<{ n: number }, number>('replay-q', async (job) => job.data.n * 10, {
      embedded: true,
      dataPath: activeHarness.dataPath,
      autorun: true,
    });
    cleanups.push(
      () => worker.close(),
      () => queue.disconnect()
    );

    const live = new QueueEvents<number>('replay-q', {
      embedded: true,
      dataPath: activeHarness.dataPath,
    });
    cleanups.push(() => live.close());

    const liveCompleted: Array<{ jobId: string; returnvalue: number; eventId: string }> = [];
    live.on('completed', (data, id) => {
      liveCompleted.push({ jobId: data.jobId, returnvalue: data.returnvalue, eventId: id ?? '' });
    });

    const j1 = await queue.add('t', { n: 1 });
    const j2 = await queue.add('t', { n: 2 });
    const j3 = await queue.add('t', { n: 3 });

    await waitUntil(() => liveCompleted.length === 3, 'three jobs completed');

    // Verify monotonic <ts>-<seq> IDs (NOT hardcoded -0)
    const seqs = liveCompleted.map((e) => {
      const m = /^(\d+)-(\d+)$/.exec(e.eventId);
      expect(m).not.toBeNull();
      return Number(m![2]);
    });
    expect(seqs[0]).toBeGreaterThan(0);
    expect(seqs[1]).toBeGreaterThan(seqs[0]);
    expect(seqs[2]).toBeGreaterThan(seqs[1]);

    // 1. Replay all from '0-0' with autorun: true (sync listener attached right after ctor)
    const replayAll = new QueueEvents<number>('replay-q', {
      embedded: true,
      dataPath: activeHarness.dataPath,
      lastEventId: '0-0',
    });
    cleanups.push(() => replayAll.close());
    const allSeen: Array<{ jobId: string; eventId: string }> = [];
    replayAll.on('completed', (data, id) => allSeen.push({ jobId: data.jobId, eventId: id ?? '' }));
    await replayAll.waitUntilReady();

    expect(allSeen.map((e) => e.jobId)).toEqual([j1.id, j2.id, j3.id]);
    expect(allSeen.map((e) => e.eventId)).toEqual(liveCompleted.map((e) => e.eventId));

    // 2. Replay from specific cursor (after j1's completed eventId)
    const cursorAfterJ1 = liveCompleted[0].eventId;
    const replayAfter = new QueueEvents<number>('replay-q', {
      embedded: true,
      dataPath: activeHarness.dataPath,
      lastEventId: cursorAfterJ1,
      eventTypes: ['completed'],
    });
    cleanups.push(() => replayAfter.close());
    const afterSeen: Array<{ jobId: string; eventId: string }> = [];
    const leakedWaiting: string[] = [];
    replayAfter.on('completed', (data, id) =>
      afterSeen.push({ jobId: data.jobId, eventId: id ?? '' })
    );
    replayAfter.on('waiting', (data) => leakedWaiting.push(data.jobId));
    await replayAfter.waitUntilReady();

    expect(afterSeen.map((e) => e.jobId)).toEqual([j2.id, j3.id]);
    expect(leakedWaiting).toEqual([]);

    // 3. lastEventId: '$' skips history and receives only subsequent live events
    const liveOnly = new QueueEvents<number>('replay-q', {
      embedded: true,
      dataPath: activeHarness.dataPath,
      lastEventId: '$',
    });
    cleanups.push(() => liveOnly.close());
    const dollarSeen: string[] = [];
    liveOnly.on('completed', (data) => dollarSeen.push(data.jobId));
    await liveOnly.waitUntilReady();
    expect(dollarSeen).toEqual([]);

    const j4 = await queue.add('t', { n: 4 });
    await waitUntil(() => dollarSeen.includes(j4.id), 'liveOnly receives j4');
    expect(dollarSeen).toEqual([j4.id]);

    // 4. autorun: false + lastEventId replays on run()
    const deferred = new QueueEvents<number>('replay-q', {
      embedded: true,
      dataPath: activeHarness.dataPath,
      autorun: false,
      lastEventId: liveCompleted[1].eventId,
    });
    cleanups.push(() => deferred.close());
    const deferredSeen: string[] = [];
    deferred.on('completed', (data) => deferredSeen.push(data.jobId));
    await Bun.sleep(30);
    expect(deferredSeen).toEqual([]);
    await deferred.run();
    expect(deferredSeen).toEqual([j3.id, j4.id]);
  });

  test('lastEventId replay + concurrent live event preserves order without duplicates', async () => {
    activeHarness = await startHarness('embedded');
    const queue = new Queue<{ v: number }>('replay-race-q', {
      embedded: true,
      dataPath: activeHarness.dataPath,
    });
    cleanups.push(() => queue.disconnect());

    const j1 = await queue.add('first', { v: 1 });
    const j2 = await queue.add('second', { v: 2 });

    const qe = new QueueEvents('replay-race-q', {
      embedded: true,
      dataPath: activeHarness.dataPath,
      lastEventId: '0-0',
    });
    cleanups.push(() => qe.close());

    const seen: string[] = [];
    qe.on('waiting', (data) => seen.push(data.jobId));
    // Trigger a live event before the replay microtask flushes
    const j3 = await queue.add('third', { v: 3 });
    await qe.waitUntilReady();

    expect(seen).toEqual([j1.id, j2.id, j3.id]);
  });
});

describe('QueueEvents lastEventId replay & monotonic eventId (tcp)', () => {
  test('replays missed events in order from 0-0 and specific <ts>-<seq> cursor, skips history with $, and replays on autorun:false run()', async () => {
    activeHarness = await startHarness('tcp');
    const tcpOpts = { embedded: false as const, connection: activeHarness.connection };
    const queue = new Queue<{ n: number }, number>('tcp-replay-q', {
      ...tcpOpts,
      autoBatch: { enabled: false },
    });
    const worker = new Worker<{ n: number }, number>(
      'tcp-replay-q',
      async (job) => job.data.n * 10,
      {
        ...tcpOpts,
        autorun: true,
      }
    );
    const live = new QueueEvents<number>('tcp-replay-q', tcpOpts);
    cleanups.push(
      () => live.close(),
      () => worker.close(),
      () => queue.disconnect()
    );
    await Promise.all([worker.waitUntilReady(), live.waitUntilReady()]);

    const liveCompleted: Array<{ jobId: string; returnvalue: number; eventId: string }> = [];
    live.on('completed', (data, id) => {
      liveCompleted.push({ jobId: data.jobId, returnvalue: data.returnvalue, eventId: id ?? '' });
    });

    const j1 = await queue.add('t', { n: 1 });
    const j2 = await queue.add('t', { n: 2 });
    const j3 = await queue.add('t', { n: 3 });

    await waitUntil(() => liveCompleted.length === 3, 'three TCP jobs completed');

    // Verify monotonic <ts>-<seq> IDs over TCP
    const seqs = liveCompleted.map((e) => {
      const m = /^(\d+)-(\d+)$/.exec(e.eventId);
      expect(m).not.toBeNull();
      return Number(m![2]);
    });
    expect(seqs[0]).toBeGreaterThan(0);
    expect(seqs[1]).toBeGreaterThan(seqs[0]);
    expect(seqs[2]).toBeGreaterThan(seqs[1]);

    // 1. Replay all missed events from '0-0' in strict order
    const replayAll = new QueueEvents<number>('tcp-replay-q', {
      ...tcpOpts,
      lastEventId: '0-0',
    });
    cleanups.push(() => replayAll.close());
    const allSeen: Array<{ jobId: string; eventId: string }> = [];
    replayAll.on('completed', (data, id) => allSeen.push({ jobId: data.jobId, eventId: id ?? '' }));
    await replayAll.waitUntilReady();
    await waitUntil(() => allSeen.length === 3, 'TCP replayAll receives 3 completed events');

    expect(allSeen.map((e) => e.jobId)).toEqual([j1.id, j2.id, j3.id]);
    expect(allSeen.map((e) => e.eventId)).toEqual(liveCompleted.map((e) => e.eventId));

    // 2. Replay from specific <ts>-<seq> cursor with eventTypes filter + seamless live event
    const cursorAfterJ1 = liveCompleted[0].eventId;
    const replayAfter = new QueueEvents<number>('tcp-replay-q', {
      ...tcpOpts,
      lastEventId: cursorAfterJ1,
      eventTypes: ['completed'],
    });
    cleanups.push(() => replayAfter.close());
    const afterSeen: Array<{ jobId: string; eventId: string }> = [];
    const leakedWaiting: string[] = [];
    replayAfter.on('completed', (data, id) =>
      afterSeen.push({ jobId: data.jobId, eventId: id ?? '' })
    );
    replayAfter.on('waiting', (data) => leakedWaiting.push(data.jobId));
    await replayAfter.waitUntilReady();
    await waitUntil(() => afterSeen.length === 2, 'TCP replayAfter receives j2 and j3');

    expect(afterSeen.map((e) => e.jobId)).toEqual([j2.id, j3.id]);
    expect(leakedWaiting).toEqual([]);

    // 3. lastEventId: '$' skips history and receives only subsequent live events
    const liveOnly = new QueueEvents<number>('tcp-replay-q', {
      ...tcpOpts,
      lastEventId: '$',
    });
    cleanups.push(() => liveOnly.close());
    const dollarSeen: string[] = [];
    liveOnly.on('completed', (data) => dollarSeen.push(data.jobId));
    await liveOnly.waitUntilReady();
    await Bun.sleep(40);
    expect(dollarSeen).toEqual([]);

    const j4 = await queue.add('t', { n: 4 });
    await waitUntil(() => dollarSeen.includes(j4.id), 'TCP liveOnly receives j4');
    await waitUntil(() => afterSeen.length === 3, 'TCP replayAfter receives live j4');
    expect(dollarSeen).toEqual([j4.id]);
    expect(afterSeen.map((e) => e.jobId)).toEqual([j2.id, j3.id, j4.id]);

    // 4. autorun: false + lastEventId replays on run()
    const deferred = new QueueEvents<number>('tcp-replay-q', {
      ...tcpOpts,
      autorun: false,
      lastEventId: liveCompleted[1].eventId,
    });
    cleanups.push(() => deferred.close());
    const deferredSeen: string[] = [];
    deferred.on('completed', (data) => deferredSeen.push(data.jobId));
    await Bun.sleep(40);
    expect(deferredSeen).toEqual([]);
    await deferred.run();
    await waitUntil(() => deferredSeen.length === 2, 'TCP deferred replays j3 and j4 on run()');
    expect(deferredSeen).toEqual([j3.id, j4.id]);
  });
});
