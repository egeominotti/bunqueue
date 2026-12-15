/**
 * PostgreSQL 19 integration tests for BullMQ v6 Queue, JobScheduler, and QueueEventsProducer:
 * - Standalone JobScheduler + RepeatOpts.{startDate, endDate, tz, key} persisted across PG broker restart
 * - Queue.{getMeta, removeRateLimitKey, recordJobCountsMetric, getRanges, getQueueEvents} over PG TCP broker
 * - QueueEventsProducer.waitUntilReady() and custom event delivery over PG TCP broker
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import {
  Queue,
  QueueEvents,
  QueueEventsProducer,
  type Attributes,
  type Telemetry,
} from '../src/client';
import type { Gauge } from '../src/client/telemetry';
import { JobScheduler, isJobScheduler } from '../src/client/jobScheduler';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const ns = `test-pg-w2c-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 10_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(25);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)('PostgreSQL v6 Queue, JobScheduler & QueueEventsProducer', () => {
  test('JobScheduler persists RepeatOpts (startDate, endDate, tz, key, template) across PG broker restart', async () => {
    const ns = nextNamespace('scheduler-restart');
    const startMs = Date.now() + 120_000;
    const endMs = startMs + 48 * 3_600_000;

    const broker1 = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'w2c-sched-b1',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    await broker1.waitUntilReady();
    const srv1 = createTcpServer(broker1, { hostname: '127.0.0.1', port: 0 });
    const scheduler1 = new JobScheduler('pg-billing', {
      embedded: false,
      prefix: 'corp',
      connection: { host: '127.0.0.1', port: srv1.server.port, pingInterval: 0, poolSize: 2 },
    });

    let upsertedNext = 0;
    try {
      expect(isJobScheduler(scheduler1)).toBe(true);
      expect(scheduler1.qualifiedName).toBe('corp:pg-billing');
      await scheduler1.waitUntilReady();

      const created = await scheduler1.upsertJobScheduler(
        'pg-daily-invoice',
        {
          pattern: '0 8 * * *',
          tz: 'America/New_York',
          startDate: new Date(startMs),
          endDate: endMs,
          key: 'pg:invoice:key',
          limit: 12,
        },
        {
          name: 'emit-invoice',
          data: { currency: 'USD', tier: 'enterprise' },
          opts: { attempts: 4, priority: 3 },
        }
      );

      expect(created).not.toBeNull();
      expect(created!.id).toBe('pg-daily-invoice');
      expect(created!.key).toBe('pg:invoice:key');
      expect(created!.tz).toBe('America/New_York');
      expect(created!.startDate).toBe(startMs);
      expect(created!.endDate).toBe(endMs);
      expect(created!.next).toBeGreaterThanOrEqual(startMs);
      expect(created!.next).toBeLessThanOrEqual(endMs);
      expect(created!.limit).toBe(12);
      expect(created!.iterationCount).toBe(0);
      expect(created!.template?.data).toEqual({ currency: 'USD', tier: 'enterprise' });
      expect(created!.template?.opts?.attempts).toBe(4);
      expect(created!.template?.opts?.priority).toBe(3);
      upsertedNext = created!.next;
    } finally {
      await scheduler1.close();
      srv1.stop();
      await broker1.shutdownPostgres();
    }

    // Restart a fresh broker on the exact same PG namespace and verify persistence
    const broker2 = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'w2c-sched-b2',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    await broker2.waitUntilReady();
    const srv2 = createTcpServer(broker2, { hostname: '127.0.0.1', port: 0 });
    const scheduler2 = new JobScheduler('pg-billing', {
      embedded: false,
      prefix: 'corp',
      connection: { host: '127.0.0.1', port: srv2.server.port, pingInterval: 0, poolSize: 2 },
    });

    try {
      await scheduler2.waitUntilReady();
      const restored = await scheduler2.getScheduler<{ currency: string; tier: string }>(
        'pg-daily-invoice'
      );
      expect(restored).not.toBeNull();
      expect(restored!.id).toBe('pg-daily-invoice');
      expect(restored!.key).toBe('pg:invoice:key');
      expect(restored!.name).toBe('emit-invoice');
      expect(restored!.pattern).toBe('0 8 * * *');
      expect(restored!.tz).toBe('America/New_York');
      expect(restored!.startDate).toBe(startMs);
      expect(restored!.endDate).toBe(endMs);
      expect(restored!.limit).toBe(12);
      expect(restored!.iterationCount).toBe(0);
      expect(restored!.next).toBe(upsertedNext);
      expect(restored!.template?.data).toEqual({ currency: 'USD', tier: 'enterprise' });
      expect(restored!.template?.opts?.attempts).toBe(4);
      expect(restored!.template?.opts?.priority).toBe(3);

      expect(await scheduler2.getSchedulersCount()).toBe(1);
      expect(await scheduler2.isJobScheduler('pg-daily-invoice')).toBe(true);
      expect(await scheduler2.removeJobScheduler('pg-daily-invoice')).toBe(true);
      expect(await scheduler2.getSchedulersCount()).toBe(0);
    } finally {
      await scheduler2.close();
      srv2.stop();
      await broker2.shutdownPostgres();
    }
  }, 30_000);

  test('Queue v6 methods (getMeta, removeRateLimitKey, recordJobCountsMetric, getRanges, getQueueEvents) and QueueEventsProducer.waitUntilReady on PG TCP broker', async () => {
    const ns = nextNamespace('queue-ops');
    const broker = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'w2c-ops-b1',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    await broker.waitUntilReady();
    const srv = createTcpServer(broker, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, pingInterval: 0, poolSize: 2 };

    const gaugePoints: Array<{ name: string; value: number; attributes?: Attributes }> = [];
    const telemetry: Telemetry = {
      tracer: {
        startSpan: () => ({
          setSpanOnContext: (c) => c,
          setAttribute: () => {},
          setAttributes: () => {},
          addEvent: () => {},
          recordException: () => {},
          end: () => {},
        }),
      },
      contextManager: {
        active: () => ({}),
        with: (_ctx, fn) => fn(),
        fromMetadata: (ctx) => ctx,
      },
      meter: {
        createCounter: () => ({ add: () => {} }),
        createHistogram: () => ({ record: () => {} }),
        createGauge: (name): Gauge => ({
          record: (value, attributes) => {
            gaugePoints.push({ name, value, attributes });
          },
        }),
      },
    };

    const queue = new Queue<{ step: number }>('pg-orders', {
      embedded: false,
      prefix: 'pgapp',
      connection: conn,
      autoBatch: { enabled: false },
      streams: { events: { maxLen: 500 } },
      telemetry,
    });
    const producer = new QueueEventsProducer('pg-orders', {
      embedded: false,
      prefix: 'pgapp',
      connection: conn,
    });
    const externalEvents = new QueueEvents('pg-orders', {
      embedded: false,
      prefix: 'pgapp',
      connection: conn,
    });

    try {
      await Promise.all([
        queue.waitUntilReady(),
        producer.waitUntilReady(),
        externalEvents.waitUntilReady(),
      ]);

      expect(queue.qualifiedName).toBe('pgapp:pg-orders');

      // Lazy QueueEvents from Queue
      const lazyEvents = queue.getQueueEvents();
      await lazyEvents.waitUntilReady();
      const waitingSeen: string[] = [];
      lazyEvents.on('waiting', (data) => waitingSeen.push(data.jobId));

      const j1 = await queue.add('a', { step: 1 });
      const j2 = await queue.add('b', { step: 2 });
      const j3 = await queue.add('c', { step: 3 }, { delay: 60_000 });

      await waitUntil(
        () => waitingSeen.includes(j1.id) && waitingSeen.includes(j2.id),
        'lazy QueueEvents receives waiting events'
      );

      // getRanges
      expect(await queue.getRanges('waiting', 0, -1, true)).toEqual([j1.id, j2.id]);
      expect(await queue.getRanges('waiting', 0, 0, true)).toEqual([j1.id]);
      expect(await queue.getRanges(['waiting', 'delayed'], 0, -1, true)).toEqual([
        j1.id,
        j2.id,
        j3.id,
      ]);

      // getMeta
      await queue.pauseAsync();
      await queue.setGlobalConcurrencyAsync(4);
      const meta = await queue.getMeta();
      expect(meta.paused).toBe(true);
      expect(meta.concurrency).toBe(4);
      expect(meta.maxLenEvents).toBe(500);
      expect(meta.version).toMatch(/^bunqueue:/);
      await queue.resumeAsync();

      // removeRateLimitKey
      await queue.setGlobalRateLimitAsync(10, 1_000);
      expect(await queue.getGlobalRateLimit()).toEqual({ max: 10, duration: 1_000 });
      await queue.removeRateLimitKey();
      expect(await queue.getGlobalRateLimit()).toBeNull();

      // recordJobCountsMetric
      await queue.recordJobCountsMetric();
      const waitingGauge = gaugePoints.find(
        (g) =>
          g.attributes?.['bunqueue.queue.name'] === 'pg-orders' &&
          g.attributes?.['bunqueue.queue.jobs.state'] === 'waiting'
      );
      const delayedGauge = gaugePoints.find(
        (g) =>
          g.attributes?.['bunqueue.queue.name'] === 'pg-orders' &&
          g.attributes?.['bunqueue.queue.jobs.state'] === 'delayed'
      );
      expect(waitingGauge?.value).toBe(2);
      expect(delayedGauge?.value).toBe(1);

      // QueueEventsProducer custom event over PG TCP broker
      const customSeen: Array<{ eventName?: string; ok?: boolean }> = [];
      externalEvents.on('pg:notice', (data) =>
        customSeen.push(data as { eventName?: string; ok?: boolean })
      );
      await producer.publishEvent({ eventName: 'pg:notice', ok: true });
      await waitUntil(() => customSeen.length === 1, 'PG custom event delivered');
      expect(customSeen[0].ok).toBe(true);

      await producer.close();
      await expect(producer.waitUntilReady()).rejects.toThrow(/closed/i);
    } finally {
      externalEvents.close();
      await producer.close();
      await queue.disconnect();
      srv.stop();
      await broker.shutdownPostgres();
    }
  }, 30_000);
});
