/** Workerd certification route: BullMQ v6 exports, telemetry, Queue v6, Job v6, JobScheduler. */

import {
  BunqueueError,
  DEFAULT_RELAY_BLOCK_TIMEOUT_MS,
  DEFAULT_RELAY_INBOX_MAX_LENGTH,
  DEFAULT_RELAY_LEASE_DURATION_MS,
  DEFAULT_RELAY_MAX_MESSAGE_SIZE,
  DEFAULT_RELAY_NAMESPACE,
  DelayedError,
  ErrorCode,
  isJobScheduler,
  JobScheduler,
  MetricNames,
  Queue,
  RelayError,
  RelayErrorCode,
  resolveRelayDefaults,
  SpanKind,
  TelemetryAttributes,
  trace,
  withDetachedContext,
  type Attributes,
  type Gauge,
  type Span,
  type Telemetry,
} from 'bunqueue-client';
import { ensure, ensureEqual, eventually, queueOpts, uniq } from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

function createWorkerdTelemetry() {
  const spans: Array<{ name: string; ended: boolean; exceptions: unknown[] }> = [];
  const gauges: Array<{ name: string; value: number; attributes?: Attributes }> = [];
  const rootCtx = { traceId: 'wk-root', spanId: 'wk-root-span' };
  let activeCtx = rootCtx;
  const telemetry: Telemetry<typeof rootCtx> = {
    tracer: {
      startSpan(name): Span<typeof rootCtx> {
        const rec = { name, ended: false, exceptions: [] as unknown[] };
        spans.push(rec);
        return {
          setSpanOnContext: (ctx) => ({ ...ctx, spanId: name }),
          setAttribute: () => undefined,
          setAttributes: () => undefined,
          addEvent: () => undefined,
          recordException: (err) => {
            rec.exceptions.push(err);
          },
          end: () => {
            rec.ended = true;
          },
        };
      },
    },
    contextManager: {
      active: () => activeCtx,
      root: () => rootCtx,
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
      fromMetadata: (ctx, meta) => ({ ...ctx, ...(JSON.parse(meta) as Partial<typeof rootCtx>) }),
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

export async function certV6(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-v6');
  const { telemetry, spans, gauges } = createWorkerdTelemetry();
  const qName = uniq('v6q');
  const queue = new Queue<{ seq: number }>(qName, {
    ...queueOpts(env),
    streams: { events: { maxLen: 200 } },
    telemetry,
  });
  const schedName = uniq('v6-sched');
  const scheduler = new JobScheduler(schedName, { ...queueOpts(env), telemetry });
  const discScheduler = new JobScheduler(uniq('v6-sched-disc'), queueOpts(env));

  try {
    // 1. Top-level v6 constants, errors, telemetry helpers, and static Job methods
    tracker.callKey('ErrorCode', () => {
      ensure(ErrorCode.JobNotExist === -1 && ErrorCode.SchedulerJobSlotsBusy === -11, 'ErrorCode');
      ensure(new BunqueueError('x', { code: ErrorCode.JobNotExist }).code === -1, 'error code');
    });
    tracker.callKey('RelayErrorCode', () => {
      ensure(RelayErrorCode.InvalidTopic === -1 && RelayErrorCode.IncompatibleLayout === -6, 'rc');
    });
    tracker.callKey('RelayError', () => {
      const err = new RelayError(RelayErrorCode.InvalidTopic, 'bad..topic');
      ensure(err instanceof RelayError && err instanceof Error && err.code === -1, 'RelayError');
    });
    tracker.recordValue('DEFAULT_RELAY_NAMESPACE', DEFAULT_RELAY_NAMESPACE);
    tracker.recordValue('DEFAULT_RELAY_LEASE_DURATION_MS', DEFAULT_RELAY_LEASE_DURATION_MS);
    tracker.recordValue('DEFAULT_RELAY_MAX_MESSAGE_SIZE', DEFAULT_RELAY_MAX_MESSAGE_SIZE);
    tracker.recordValue('DEFAULT_RELAY_INBOX_MAX_LENGTH', DEFAULT_RELAY_INBOX_MAX_LENGTH);
    tracker.recordValue('DEFAULT_RELAY_BLOCK_TIMEOUT_MS', DEFAULT_RELAY_BLOCK_TIMEOUT_MS);
    ensure(
      DEFAULT_RELAY_NAMESPACE === 'default' && DEFAULT_RELAY_LEASE_DURATION_MS === 30_000,
      'd'
    );

    tracker.callKey('resolveRelayDefaults', () => {
      const d = resolveRelayDefaults({ namespace: 'wk', leaseDuration: 9_000, inboxMaxLength: 80 });
      ensure(d.namespace === 'wk' && d.heartbeatInterval === 3_000 && d.lagThreshold === 40, 'def');
    });
    tracker.callKey('MetricNames', () => {
      ensure(
        Object.keys(MetricNames).length === 8 &&
          MetricNames.QueueJobsCount === 'bunqueue.queue.jobs',
        'MetricNames'
      );
    });
    tracker.callKey('TelemetryAttributes', () => {
      ensure(
        Object.keys(TelemetryAttributes).length === 37 &&
          TelemetryAttributes.QueueName === 'bunqueue.queue.name',
        'TelemetryAttributes'
      );
    });
    tracker.callKey('withDetachedContext', () => {
      let seen = '';
      const out = telemetry.contextManager.with({ traceId: 'req', spanId: 's1' }, () =>
        withDetachedContext(telemetry, () => {
          seen = telemetry.contextManager.active().traceId;
          return 'ok';
        })
      );
      ensure(out === 'ok' && seen === 'wk-root', 'withDetachedContext');
    });
    await tracker.invokeKey('trace', async () => {
      const val = await trace(telemetry, SpanKind.PRODUCER, qName, 'wk-op', qName, () => 7);
      ensure(val === 7 && spans.some((s) => s.name === `wk-op ${qName}` && s.ended), 'trace');
      let caught: unknown;
      try {
        await trace(telemetry, SpanKind.CONSUMER, qName, 'wk-cf', qName, () => {
          throw new DelayedError('later');
        });
      } catch (err) {
        caught = err;
      }
      ensure(
        caught instanceof DelayedError && spans[spans.length - 1]?.exceptions.length === 0,
        'cf'
      );
    });

    // 2. Queue v6 methods
    const j1 = await queue.add('a', { seq: 1 }, { durable: true });
    const j2 = await queue.add('b', { seq: 2 }, { durable: true });
    const j3 = await queue.add('c', { seq: 3 }, { delay: 60_000, durable: true });

    ensureEqual(
      await tracker.invoke('Queue', 'getRanges', () => queue.getRanges('wait', 0, -1, true)),
      [j1.id, j2.id],
      'Queue.getRanges'
    );
    await queue.pauseAsync();
    await queue.setGlobalConcurrencyAsync(5);
    const meta = await tracker.invoke('Queue', 'getMeta', () => queue.getMeta());
    ensure(meta.paused && meta.concurrency === 5 && meta.maxLenEvents === 200, 'Queue.getMeta');
    await queue.resumeAsync();
    await queue.removeGlobalConcurrencyAsync();

    await queue.setGlobalRateLimitAsync(4, 2_000);
    await tracker.invoke('Queue', 'removeRateLimitKey', () => queue.removeRateLimitKey());
    ensure((await queue.getGlobalRateLimit()) === null, 'Queue.removeRateLimitKey');

    await tracker.invoke('Queue', 'recordJobCountsMetric', () => queue.recordJobCountsMetric());
    ensure(
      gauges.some(
        (g) =>
          g.attributes?.['bunqueue.queue.name'] === qName &&
          g.attributes?.['bunqueue.queue.jobs.state'] === 'waiting' &&
          g.value === 2
      ),
      'Queue.recordJobCountsMetric'
    );
    ensure(
      (await tracker.invoke('Queue', 'trace', () =>
        queue.trace(SpanKind.INTERNAL, 'q-op', qName, () => 'q-ok')
      )) === 'q-ok',
      'Queue.trace'
    );
    const qe = tracker.call('Queue', 'getQueueEvents', () => queue.getQueueEvents());
    ensure(queue.getQueueEvents() === qe, 'Queue.getQueueEvents singleton');
    await qe.waitUntilReady();
    const seenWaiting: string[] = [];
    qe.on('waiting', (ev) => seenWaiting.push(ev.jobId));
    const j4 = await queue.add('d', { seq: 4 }, { durable: true });
    await eventually(
      () => seenWaiting.includes(j4.id),
      (ok) => ok === true,
      'getQueueEvents'
    );
    ensure(j3.id.length > 0, 'delayed job missing');

    // 3. Standalone JobScheduler (all 12 methods + isJobScheduler)
    tracker.callKey('isJobScheduler', () => {
      ensure(isJobScheduler(scheduler) && !isJobScheduler(queue) && !isJobScheduler(null), 'isJS');
    });
    await tracker.invoke('JobScheduler', 'waitUntilReady', () => scheduler.waitUntilReady());
    const upserted = await tracker.invoke('JobScheduler', 'upsertJobScheduler', () =>
      scheduler.upsertJobScheduler(
        'wk-daily',
        { pattern: '0 9 * * *', tz: 'UTC', limit: 3 },
        { name: 'wk-task', data: { plan: 'pro' } }
      )
    );
    ensure(upserted?.id === 'wk-daily', 'JobScheduler.upsertJobScheduler');
    await scheduler.upsertJobScheduler('wk-every', { every: 60_000 }, { name: 'ping', data: {} });
    ensureEqual(
      await tracker.invoke('JobScheduler', 'getJobScheduler', () =>
        scheduler.getJobScheduler('wk-daily')
      ),
      upserted,
      'JobScheduler.getJobScheduler'
    );
    ensureEqual(
      await tracker.invoke('JobScheduler', 'getScheduler', () =>
        scheduler.getScheduler('wk-daily')
      ),
      upserted,
      'JobScheduler.getScheduler'
    );
    ensure(
      await tracker.invoke('JobScheduler', 'isJobScheduler', () =>
        scheduler.isJobScheduler('wk-daily')
      ),
      'JobScheduler.isJobScheduler'
    );
    ensure(
      (
        await tracker.invoke('JobScheduler', 'getJobSchedulers', () =>
          scheduler.getJobSchedulers(0, -1, true)
        )
      ).length === 2,
      'JobScheduler.getJobSchedulers'
    );
    ensure(
      (await tracker.invoke('JobScheduler', 'getJobSchedulersCount', () =>
        scheduler.getJobSchedulersCount()
      )) === 2,
      'JobScheduler.getJobSchedulersCount'
    );
    ensure(
      (await tracker.invoke('JobScheduler', 'getSchedulersCount', () =>
        scheduler.getSchedulersCount()
      )) === 2,
      'JobScheduler.getSchedulersCount'
    );
    ensure(
      (await tracker.invoke('JobScheduler', 'trace', () =>
        scheduler.trace(SpanKind.INTERNAL, 'js-op', schedName, () => 'js-ok')
      )) === 'js-ok',
      'JobScheduler.trace'
    );
    ensure(
      await tracker.invoke('JobScheduler', 'removeJobScheduler', () =>
        scheduler.removeJobScheduler('wk-daily')
      ),
      'JobScheduler.removeJobScheduler'
    );
    await scheduler.removeJobScheduler('wk-every');
    await tracker.invoke('JobScheduler', 'close', () => scheduler.close());
    await tracker.invoke('JobScheduler', 'disconnect', () => discScheduler.disconnect());

    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await scheduler.close().catch(() => {});
    await discScheduler.close().catch(() => {});
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}
