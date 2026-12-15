/** Workerd certification route: Queue DLQ, stall config, schedulers, QueueEventsProducer. */

import { Queue, QueueEventsProducer, SpanKind, TcpConnectionPool } from 'bunqueue-client';
import {
  ackWireJob,
  ensure,
  eventually,
  failWireJob,
  pullWireJob,
  queueOpts,
  tcpConn,
  uniq,
} from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

async function createFailed(
  queue: Queue<{ value: number }>,
  wire: TcpConnectionPool,
  label: string
): Promise<string> {
  const job = await queue.add(label, { value: 1 }, { attempts: 1, durable: true });
  const pulled = await pullWireJob(wire, queue.name, `wk-${label}`);
  ensure(pulled.id === job.id, `pulled unexpected job for ${label}`);
  await failWireJob(wire, pulled.id, pulled.token, `expected ${label} failure`);
  return job.id;
}

async function createCompleted(
  queue: Queue<{ value: number }>,
  wire: TcpConnectionPool,
  label: string
): Promise<string> {
  const job = await queue.add(label, { value: 1 }, { durable: true });
  const pulled = await pullWireJob(wire, queue.name, `wk-${label}`);
  ensure(pulled.id === job.id, `pulled unexpected job for ${label}`);
  await ackWireJob(wire, pulled.id, pulled.token, 'done');
  return job.id;
}

export async function certQueueDlqCron(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-queue-dlq-cron');
  const queue = new Queue<{ value: number }>(uniq('qdlq'), queueOpts(env));
  const wire = new TcpConnectionPool(tcpConn(env));
  const eventsProdA = new QueueEventsProducer(queue.name, queueOpts(env));
  const eventsProdB = new QueueEventsProducer(queue.name, queueOpts(env));

  try {
    // DLQ config + inspection
    const inspectId = await createFailed(queue, wire, 'inspect');
    tracker.call('Queue', 'setDlqConfig', () =>
      queue.setDlqConfig({ maxEntries: 50, maxAge: null })
    );
    await eventually(
      () => queue.getDlqConfigAsync(),
      (cfg) => cfg.maxEntries === 50,
      'setDlqConfig not applied'
    );
    await tracker.invoke('Queue', 'setDlqConfigAsync', () =>
      queue.setDlqConfigAsync({ autoRetry: false, maxAutoRetries: 4 })
    );
    const dlqCfg = await tracker.invoke('Queue', 'getDlqConfigAsync', () =>
      queue.getDlqConfigAsync()
    );
    ensure(dlqCfg.maxAutoRetries === 4 && dlqCfg.maxEntries === 50, 'DLQ config mismatch');

    const entries = await tracker.invoke('Queue', 'getDlqAsync', () =>
      queue.getDlqAsync({ reason: 'max_attempts_exceeded' })
    );
    ensure(
      entries.some((e) => e.job.id === inspectId),
      'getDlqAsync missed failed job'
    );
    const dlqJobs = await tracker.invoke('Queue', 'getDlqJobsAsync', () =>
      queue.getDlqJobsAsync(10)
    );
    ensure(
      dlqJobs.some((j) => j.id === inspectId),
      'getDlqJobsAsync missed failed job'
    );
    const dlqStats = await tracker.invoke('Queue', 'getDlqStatsAsync', () =>
      queue.getDlqStatsAsync()
    );
    ensure(dlqStats.total === 1, `getDlqStatsAsync total=${dlqStats.total}`);

    // Remove DLQ job (sync-named async + explicit async)
    ensure(
      await tracker.invoke('Queue', 'removeDlqJob', () => queue.removeDlqJob(inspectId)),
      'removeDlqJob false'
    );
    const remAsyncId = await createFailed(queue, wire, 'rem-async');
    ensure(
      await tracker.invoke('Queue', 'removeDlqJobAsync', () => queue.removeDlqJobAsync(remAsyncId)),
      'removeDlqJobAsync false'
    );
    ensure(!(await queue.removeDlqJobAsync(remAsyncId)), 'removeDlqJobAsync not idempotent');

    // Retry DLQ (sync + async + filter sync + filter async)
    const retrySyncId = await createFailed(queue, wire, 'retry-sync');
    tracker.call('Queue', 'retryDlq', () => queue.retryDlq(retrySyncId));
    await eventually(
      () => queue.getJobState(retrySyncId),
      (s) => s === 'waiting',
      'retryDlq failed'
    );
    await queue.removeAsync(retrySyncId);

    const retryAsyncId = await createFailed(queue, wire, 'retry-async');
    const retried = await tracker.invoke('Queue', 'retryDlqAsync', () =>
      queue.retryDlqAsync(retryAsyncId)
    );
    ensure(retried === 1 && (await queue.getJobState(retryAsyncId)) === 'waiting', 'retryDlqAsync');
    await queue.removeAsync(retryAsyncId);

    const filterSyncId = await createFailed(queue, wire, 'filter-sync');
    tracker.call('Queue', 'retryDlqByFilter', () =>
      queue.retryDlqByFilter({ reason: 'max_attempts_exceeded', limit: 1 })
    );
    await eventually(
      () => queue.getJobState(filterSyncId),
      (s) => s === 'waiting',
      'retryDlqByFilter failed'
    );
    await queue.removeAsync(filterSyncId);

    const filterAsyncId = await createFailed(queue, wire, 'filter-async');
    const filterCount = await tracker.invoke('Queue', 'retryDlqByFilterAsync', () =>
      queue.retryDlqByFilterAsync({ reason: 'max_attempts_exceeded', limit: 1 })
    );
    ensure(filterCount === 1, `retryDlqByFilterAsync returned ${filterCount}`);
    await queue.removeAsync(filterAsyncId);

    // Purge DLQ (sync + async)
    await createFailed(queue, wire, 'purge-sync');
    tracker.call('Queue', 'purgeDlq', () => queue.purgeDlq());
    await eventually(
      () => queue.getDlqStatsAsync(),
      (s) => s.total === 0,
      'purgeDlq failed'
    );
    await createFailed(queue, wire, 'purge-async');
    const purged = await tracker.invoke('Queue', 'purgeDlqAsync', () => queue.purgeDlqAsync());
    ensure(purged === 1, `purgeDlqAsync returned ${purged}`);

    // Retry completed (sync + async)
    const compSyncId = await createCompleted(queue, wire, 'comp-sync');
    tracker.call('Queue', 'retryCompleted', () => queue.retryCompleted(compSyncId));
    await eventually(
      () => queue.getJobState(compSyncId),
      (s) => s === 'waiting',
      'retryCompleted failed'
    );
    await queue.removeAsync(compSyncId);

    const compAsyncId = await createCompleted(queue, wire, 'comp-async');
    const compRetried = await tracker.invoke('Queue', 'retryCompletedAsync', () =>
      queue.retryCompletedAsync(compAsyncId)
    );
    ensure(compRetried === 1, `retryCompletedAsync returned ${compRetried}`);
    await queue.removeAsync(compAsyncId);

    // Stall config
    tracker.call('Queue', 'setStallConfig', () =>
      queue.setStallConfig({ enabled: true, maxStalls: 7, gracePeriod: 250 })
    );
    await eventually(
      () => queue.getStallConfigAsync(),
      (s) => s.maxStalls === 7,
      'setStallConfig not applied'
    );
    await tracker.invoke('Queue', 'setStallConfigAsync', () =>
      queue.setStallConfigAsync({ maxStalls: 5, stallInterval: 2_000 })
    );
    const stall = await tracker.invoke('Queue', 'getStallConfigAsync', () =>
      queue.getStallConfigAsync()
    );
    ensure(stall.maxStalls === 5 && stall.stallInterval === 2_000, 'stall config mismatch');

    // Job schedulers
    const intervalId = uniq('int');
    const patternId = uniq('pat');
    const interval = await tracker.invoke('Queue', 'upsertJobScheduler', () =>
      queue.upsertJobScheduler(
        intervalId,
        { every: 60_000, limit: 2 },
        { name: 'interval-task', data: { value: 1 }, opts: { priority: 4 } }
      )
    );
    ensure(interval?.id === intervalId && interval.every === 60_000, 'upsertJobScheduler bad');
    await queue.upsertJobScheduler(
      patternId,
      { pattern: '0 * * * *', timezone: 'UTC' },
      { name: 'pattern-task', data: { value: 2 } }
    );
    const fetchedSched = await tracker.invoke('Queue', 'getJobScheduler', () =>
      queue.getJobScheduler(intervalId)
    );
    ensure(fetchedSched?.id === intervalId && fetchedSched.limit === 2, 'getJobScheduler bad');
    const schedulers = await tracker.invoke('Queue', 'getJobSchedulers', () =>
      queue.getJobSchedulers(0, -1, true)
    );
    ensure(
      schedulers.some((s) => s.id === intervalId) && schedulers.some((s) => s.id === patternId),
      'getJobSchedulers missed scheduler'
    );
    const schedCount = await tracker.invoke('Queue', 'getJobSchedulersCount', () =>
      queue.getJobSchedulersCount()
    );
    ensure(schedCount === 2, `getJobSchedulersCount returned ${schedCount}`);
    const removedSched = await tracker.invoke('Queue', 'removeJobScheduler', () =>
      queue.removeJobScheduler(intervalId)
    );
    ensure(removedSched && (await queue.getJobScheduler(intervalId)) === null, 'removeScheduler');
    await queue.removeJobScheduler(patternId);

    // QueueEventsProducer
    await tracker.invoke('QueueEventsProducer', 'waitUntilReady', () =>
      eventsProdA.waitUntilReady()
    );
    const qepTraced = await tracker.invoke('QueueEventsProducer', 'trace', () =>
      eventsProdA.trace(SpanKind.PRODUCER, 'wk-publish-op', queue.name, () => 'wk-qep-ok')
    );
    ensure(qepTraced === 'wk-qep-ok', 'QueueEventsProducer.trace returned unexpected value');
    await tracker.invoke('QueueEventsProducer', 'publishEvent', () =>
      eventsProdA.publishEvent({ eventName: 'wk-custom-event', ok: true })
    );
    await tracker.invoke('QueueEventsProducer', 'close', () => eventsProdA.close());
    await tracker.invoke('QueueEventsProducer', 'disconnect', () => eventsProdB.disconnect());

    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await eventsProdA.close().catch(() => {});
    await eventsProdB.close().catch(() => {});
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
    wire.close();
  }
}
