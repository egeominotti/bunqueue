import type { Attributes, Gauge, Span, Telemetry } from '../../../src/client';
import { CoreE2eHarness, type CoreE2eMode } from '../support/harness';
import { CoverageTracker, ensure, ensureEqual, eventually } from '../support/tracker';

interface CapturedTelemetry {
  readonly telemetry: Telemetry<Record<string, string>>;
  readonly spans: Array<{ name: string; ended: boolean; attrs: Record<string, unknown> }>;
  readonly gauges: Array<{ name: string; value: number; attributes?: Attributes }>;
}

function createTelemetry(): CapturedTelemetry {
  const spans: CapturedTelemetry['spans'] = [];
  const gauges: CapturedTelemetry['gauges'] = [];
  let activeCtx: Record<string, string> = {};
  const telemetry: Telemetry<Record<string, string>> = {
    tracer: {
      startSpan(name, options) {
        const entry = { name, ended: false, attrs: { ...(options?.attributes ?? {}) } };
        spans.push(entry);
        const span: Span<Record<string, string>> = {
          setSpanOnContext: (ctx) => ({ ...ctx, span: name }),
          setAttribute: (k, v) => {
            entry.attrs[k] = v;
          },
          setAttributes: (a) => Object.assign(entry.attrs, a),
          addEvent: () => undefined,
          recordException: () => undefined,
          end: () => {
            entry.ended = true;
          },
        };
        return span;
      },
    },
    contextManager: {
      active: () => activeCtx,
      with: (ctx, fn) => {
        const prev = activeCtx;
        activeCtx = ctx;
        try {
          return fn();
        } finally {
          activeCtx = prev;
        }
      },
      getMetadataFromContext: (ctx) => JSON.stringify(ctx),
      fromMetadata: (ctx, meta) => ({ ...ctx, ...(JSON.parse(meta) as Record<string, string>) }),
    },
    meter: {
      createCounter: () => ({ add: () => undefined }),
      createHistogram: () => ({ record: () => undefined }),
      createGauge: (name): Gauge => ({
        record: (value, attributes) => {
          gauges.push({ name, value, attributes });
        },
      }),
    },
  };
  return { telemetry, spans, gauges };
}

export async function runV6QueueSchedulerContract(mode: CoreE2eMode): Promise<CoverageTracker> {
  const harness = await CoreE2eHarness.start(mode, 'v6-queue-scheduler');
  const tracker = new CoverageTracker(mode, 'v6-queue-scheduler-contract');
  const { JobScheduler, SpanKind, isJobScheduler } = harness.client;
  const { telemetry, spans, gauges } = createTelemetry();

  try {
    const queue = harness.queue<{ seq: number }>('v6q', {
      streams: { events: { maxLen: 200 } },
      telemetry,
    });
    await queue.waitUntilReady();

    const j1 = await queue.add('a', { seq: 1 }, { durable: true });
    const j2 = await queue.add('b', { seq: 2 }, { durable: true });
    const j3 = await queue.add('c', { seq: 3 }, { delay: 60_000, durable: true });

    const waitAsc = await tracker.invoke('Queue', 'getRanges', () =>
      queue.getRanges('wait', 0, -1, true)
    );
    ensureEqual(waitAsc, [j1.id, j2.id], 'Queue.getRanges wait asc mismatch');
    ensureEqual(
      await queue.getRanges('waiting', 0, -1, false),
      [j2.id, j1.id],
      'Queue.getRanges waiting desc mismatch'
    );
    ensureEqual(
      await queue.getRanges(['waiting', 'delayed'], 0, -1, true),
      [j1.id, j2.id, j3.id],
      'Queue.getRanges combined mismatch'
    );

    await queue.pauseAsync();
    await queue.setGlobalConcurrencyAsync(6);
    const meta = await tracker.invoke('Queue', 'getMeta', () => queue.getMeta());
    ensure(
      meta.paused === true &&
        meta.concurrency === 6 &&
        meta.maxLenEvents === 200 &&
        typeof meta.version === 'string' &&
        /^bunqueue:/.test(meta.version),
      `Queue.getMeta mismatch: ${JSON.stringify(meta)}`
    );
    await queue.resumeAsync();
    await queue.removeGlobalConcurrencyAsync();

    await queue.setGlobalRateLimitAsync(4, 2_000);
    ensureEqual(await queue.getGlobalRateLimit(), { max: 4, duration: 2_000 }, 'rate limit set');
    await tracker.invoke('Queue', 'removeRateLimitKey', () => queue.removeRateLimitKey());
    ensure((await queue.getGlobalRateLimit()) === null, 'Queue.removeRateLimitKey did not clear');

    await tracker.invoke('Queue', 'recordJobCountsMetric', () => queue.recordJobCountsMetric());
    const waitingGauge = gauges.find(
      (g) =>
        g.attributes?.['bunqueue.queue.name'] === queue.name &&
        g.attributes?.['bunqueue.queue.jobs.state'] === 'waiting'
    );
    ensure(waitingGauge?.value === 2, `recordJobCountsMetric waiting=${waitingGauge?.value}`);

    const traced = await tracker.invoke('Queue', 'trace', () =>
      queue.trace(
        SpanKind.PRODUCER,
        'v6-op',
        queue.name,
        async (span, dstMeta) => {
          span?.setAttribute('v6.ok', true);
          ensure(typeof dstMeta === 'string' && dstMeta.includes('v6-op'), 'Queue.trace dstMeta');
          return 42;
        },
        JSON.stringify({ traceId: 't-1' })
      )
    );
    ensure(traced === 42, 'Queue.trace returned wrong result');
    ensure(
      spans.some((s) => s.name === `v6-op ${queue.name}` && s.ended && s.attrs['v6.ok'] === true),
      'Queue.trace did not record span'
    );

    const qe = tracker.call('Queue', 'getQueueEvents', () => queue.getQueueEvents());
    ensure(queue.getQueueEvents() === qe, 'Queue.getQueueEvents did not return singleton');
    await qe.waitUntilReady();
    const seen: string[] = [];
    qe.on('waiting', (ev) => seen.push(ev.jobId));
    const j4 = await queue.add('d', { seq: 4 }, { durable: true });
    await eventually(
      () => seen.includes(j4.id),
      (ok) => ok === true,
      'Queue.getQueueEvents did not observe waiting event'
    );

    // Standalone JobScheduler full lifecycle
    const schedName = harness.unique('sched');
    const scheduler = new JobScheduler(schedName, harness.queueOptions({ telemetry }));
    const discScheduler = new JobScheduler(harness.unique('sched-disc'), harness.queueOptions());
    harness.addCleanup(() => scheduler.close());
    harness.addCleanup(() => discScheduler.close());
    ensure(isJobScheduler(scheduler) && !isJobScheduler({}), 'isJobScheduler check failed');

    await tracker.invoke('JobScheduler', 'waitUntilReady', () => scheduler.waitUntilReady());
    const startMs = Date.now() + 60_000;
    const endMs = startMs + 24 * 3_600_000;
    const upserted = await tracker.invoke('JobScheduler', 'upsertJobScheduler', () =>
      scheduler.upsertJobScheduler(
        'daily-job',
        { pattern: '0 9 * * *', tz: 'UTC', startDate: new Date(startMs), endDate: endMs, limit: 5 },
        { name: 'invoice', data: { plan: 'pro' }, opts: { attempts: 3, priority: 4 } }
      )
    );
    ensure(
      upserted?.id === 'daily-job' && upserted.pattern === '0 9 * * *' && upserted.limit === 5,
      'JobScheduler.upsertJobScheduler mismatch'
    );
    await scheduler.upsertJobScheduler(
      'heartbeat',
      { every: 30_000 },
      { name: 'ping', data: { ok: true } }
    );

    const fetched = await tracker.invoke('JobScheduler', 'getJobScheduler', () =>
      scheduler.getJobScheduler<{ plan: string }>('daily-job')
    );
    const alias = await tracker.invoke('JobScheduler', 'getScheduler', () =>
      scheduler.getScheduler<{ plan: string }>('daily-job')
    );
    ensureEqual(fetched, upserted, 'JobScheduler.getJobScheduler mismatch');
    ensureEqual(alias, upserted, 'JobScheduler.getScheduler mismatch');
    ensure(
      await tracker.invoke('JobScheduler', 'isJobScheduler', () =>
        scheduler.isJobScheduler('daily-job')
      ),
      'JobScheduler.isJobScheduler returned false'
    );
    ensure(!(await scheduler.isJobScheduler('absent-id')), 'isJobScheduler true for missing');

    const listed = await tracker.invoke('JobScheduler', 'getJobSchedulers', () =>
      scheduler.getJobSchedulers(0, -1, true)
    );
    ensure(listed.length === 2, `JobScheduler.getJobSchedulers returned ${listed.length}`);
    ensure(
      (await tracker.invoke('JobScheduler', 'getJobSchedulersCount', () =>
        scheduler.getJobSchedulersCount()
      )) === 2,
      'JobScheduler.getJobSchedulersCount mismatch'
    );
    ensure(
      (await tracker.invoke('JobScheduler', 'getSchedulersCount', () =>
        scheduler.getSchedulersCount()
      )) === 2,
      'JobScheduler.getSchedulersCount mismatch'
    );

    const schedTrace = await tracker.invoke('JobScheduler', 'trace', () =>
      scheduler.trace(SpanKind.INTERNAL, 'sched-op', schedName, () => 'sched-ok')
    );
    ensure(schedTrace === 'sched-ok', 'JobScheduler.trace returned wrong value');
    ensure(
      spans.some((s) => s.name === `sched-op ${schedName}` && s.ended),
      'JobScheduler.trace did not end span'
    );

    ensure(
      await tracker.invoke('JobScheduler', 'removeJobScheduler', () =>
        scheduler.removeJobScheduler('daily-job')
      ),
      'JobScheduler.removeJobScheduler returned false'
    );
    ensure((await scheduler.getJobScheduler('daily-job')) === null, 'removed scheduler remained');
    await scheduler.removeJobScheduler('heartbeat');

    await tracker.invoke('JobScheduler', 'close', () => scheduler.close());
    await tracker.invoke('JobScheduler', 'disconnect', () => discScheduler.disconnect());
  } finally {
    await harness.close();
  }

  return tracker;
}
