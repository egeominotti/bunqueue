/** Workerd certification route: all 41 workerd-applicable Bunqueue methods. */

import { Bunqueue, TcpConnectionPool } from 'bunqueue-client';
import {
  ackWireJob,
  ensure,
  eventually,
  failWireJob,
  pullWireJob,
  tcpConn,
  uniq,
} from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

async function failOnApp(
  app: Bunqueue<{ value: number }, { ok: boolean }>,
  wire: TcpConnectionPool,
  label: string
): Promise<string> {
  const job = await app.add(label, { value: 1 }, { attempts: 1, durable: true });
  const pulled = await pullWireJob(wire, app.name, `wk-bq-${label}`);
  ensure(pulled.id === job.id, `pulled wrong job for ${label}`);
  await failWireJob(wire, pulled.id, pulled.token, `bq ${label} fail`);
  return job.id;
}

export async function certBunqueue(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-bunqueue');
  const app = new Bunqueue<{ value: number }, { ok: boolean }>(uniq('bq'), {
    embedded: false,
    connection: tcpConn(env),
    autorun: false,
    pollTimeout: 50,
    processor: async () => ({ ok: true }),
    ttl: { defaultTtl: 60_000 },
    circuitBreaker: { threshold: 3, resetTimeout: 1_000 },
  });
  const wire = new TcpConnectionPool(tcpConn(env));

  try {
    let closingEvents = 0;
    let closedEvents = 0;
    const onClosing = () => {
      closingEvents += 1;
    };
    tracker.call('Bunqueue', 'on', () => app.on('closing', onClosing));
    tracker.call('Bunqueue', 'once', () =>
      app.once('closed', () => {
        closedEvents += 1;
      })
    );
    tracker.call('Bunqueue', 'off', () => app.off('closing', onClosing));
    app.on('closing', onClosing);

    await tracker.invoke('Bunqueue', 'waitUntilReady', () => app.waitUntilReady());
    ensure(
      tracker.call('Bunqueue', 'getHealth', () => app.getHealth()) !== null,
      'Bunqueue.getHealth returned null over TCP'
    );

    const first = await tracker.invoke('Bunqueue', 'add', () =>
      app.add('source', { value: 5 }, { durable: true })
    );
    const bulk = await tracker.invoke('Bunqueue', 'addBulk', () =>
      app.addBulk([
        { name: 'b1', data: { value: 2 }, opts: { durable: true } },
        { name: 'b2', data: { value: 3 }, opts: { durable: true } },
      ])
    );
    ensure(bulk.length === 2, 'Bunqueue.addBulk mismatch');
    ensure(
      (await tracker.invoke('Bunqueue', 'countAsync', () => app.countAsync())) === 3,
      'Bunqueue.countAsync mismatch'
    );
    const fetched = await tracker.invoke('Bunqueue', 'getJob', () => app.getJob(first.id));
    ensure(fetched?.id === first.id, 'Bunqueue.getJob mismatch');

    const counts = await tracker.invoke('Bunqueue', 'getJobCounts', async () => app.getJobCounts());
    ensure(typeof counts.waiting === 'number', 'Bunqueue.getJobCounts invalid');
    const asyncCounts = await tracker.invoke('Bunqueue', 'getJobCountsAsync', () =>
      app.getJobCountsAsync()
    );
    ensure(asyncCounts.waiting === 3, `getJobCountsAsync waiting=${asyncCounts.waiting}`);

    // Stream chunk on active job + ACK via wire, then read via Bunqueue.getJobStream
    const pulled = await pullWireJob(wire, app.name, 'wk-bq-stream');
    const activeJob = await app.getJob(pulled.id);
    ensure(activeJob !== null, 'activeJob not readable');
    activeJob.token = pulled.token;
    await activeJob.stream('bq-chunk', { event: 'token' });
    await ackWireJob(wire, pulled.id, pulled.token, { ok: true });
    const streamSnap = await tracker.invoke('Bunqueue', 'getJobStream', () =>
      app.getJobStream(pulled.id)
    );
    ensure(
      streamSnap.closed && streamSnap.chunks[0]?.data === 'bq-chunk',
      'Bunqueue.getJobStream missed chunk'
    );
    await app.queue.obliterateAsync();

    // Crons
    const cronId = uniq('bqcron');
    const everyId = uniq('bqevery');
    const cron = await tracker.invoke('Bunqueue', 'cron', () =>
      app.cron(cronId, '0 0 1 1 *', { value: 1 }, { limit: 2 })
    );
    const every = await tracker.invoke('Bunqueue', 'every', () =>
      app.every(everyId, 60_000, { value: 2 }, { limit: 3 })
    );
    ensure(cron?.id === cronId && every?.id === everyId, 'Bunqueue schedulers mismatch');
    const crons = await tracker.invoke('Bunqueue', 'listCrons', () => app.listCrons());
    ensure(
      crons.some((c) => c.id === cronId),
      'Bunqueue.listCrons missing cron'
    );
    ensure(
      await tracker.invoke('Bunqueue', 'removeCron', () => app.removeCron(cronId)),
      'Bunqueue.removeCron false'
    );
    await app.removeCron(everyId);

    // Circuit breaker & TTL & global rate limit
    ensure(
      tracker.call('Bunqueue', 'getCircuitState', () => app.getCircuitState()) === 'closed',
      'circuit not closed'
    );
    tracker.call('Bunqueue', 'resetCircuit', () => app.resetCircuit());
    tracker.call('Bunqueue', 'setDefaultTtl', () => app.setDefaultTtl(120_000));
    tracker.call('Bunqueue', 'setNameTtl', () => app.setNameTtl('source', 120_000));

    tracker.call('Bunqueue', 'setGlobalRateLimit', () => app.setGlobalRateLimit(5, 2_000));
    await eventually(
      () => app.queue.getGlobalRateLimit(),
      (v) => v?.max === 5,
      'Bunqueue.setGlobalRateLimit not applied'
    );
    tracker.call('Bunqueue', 'removeGlobalRateLimit', () => app.removeGlobalRateLimit());
    await eventually(
      () => app.queue.getGlobalRateLimit(),
      (v) => v === null,
      'Bunqueue.removeGlobalRateLimit not applied'
    );
    await tracker.invoke('Bunqueue', 'setGlobalRateLimitAsync', () =>
      app.setGlobalRateLimitAsync(7, 3_000)
    );
    ensure((await app.queue.getGlobalRateLimit())?.max === 7, 'setGlobalRateLimitAsync bad');
    await tracker.invoke('Bunqueue', 'removeGlobalRateLimitAsync', () =>
      app.removeGlobalRateLimitAsync()
    );
    ensure((await app.queue.getGlobalRateLimit()) === null, 'removeGlobalRateLimitAsync bad');

    // DLQ config, read, retry, purge
    tracker.call('Bunqueue', 'setDlqConfig', () => app.setDlqConfig({ maxEntries: 20 }));
    await eventually(
      () => app.queue.getDlqConfigAsync(),
      (cfg) => cfg.maxEntries === 20,
      'Bunqueue.setDlqConfig not applied'
    );
    await tracker.invoke('Bunqueue', 'setDlqConfigAsync', () =>
      app.setDlqConfigAsync({ maxAutoRetries: 3 })
    );
    const dlqCfg = await tracker.invoke('Bunqueue', 'getDlqConfigAsync', () =>
      app.getDlqConfigAsync()
    );
    ensure(dlqCfg.maxEntries === 20 && dlqCfg.maxAutoRetries === 3, 'Bunqueue DLQ config bad');

    const doomedId = await failOnApp(app, wire, 'doomed');
    const dlqEntries = await tracker.invoke('Bunqueue', 'getDlqAsync', () => app.getDlqAsync());
    ensure(
      dlqEntries.some((e) => e.job.id === doomedId),
      'Bunqueue.getDlqAsync missed job'
    );
    const dlqStats = await tracker.invoke('Bunqueue', 'getDlqStatsAsync', () =>
      app.getDlqStatsAsync()
    );
    ensure(dlqStats.total === 1, `Bunqueue.getDlqStatsAsync total=${dlqStats.total}`);

    tracker.call('Bunqueue', 'retryDlq', () => app.retryDlq(doomedId));
    await eventually(
      () => app.queue.getJobState(doomedId),
      (s) => s === 'waiting',
      'Bunqueue.retryDlq failed'
    );
    const p2 = await pullWireJob(wire, app.name, 'wk-bq-fail2');
    await failWireJob(wire, p2.id, p2.token, 'fail2');
    const retried = await tracker.invoke('Bunqueue', 'retryDlqAsync', () =>
      app.retryDlqAsync(doomedId)
    );
    ensure(retried === 1, `Bunqueue.retryDlqAsync returned ${retried}`);

    const p3 = await pullWireJob(wire, app.name, 'wk-bq-fail3');
    await failWireJob(wire, p3.id, p3.token, 'fail3');
    tracker.call('Bunqueue', 'purgeDlq', () => app.purgeDlq());
    await eventually(
      () => app.getDlqAsync(),
      (list) => list.length === 0,
      'Bunqueue.purgeDlq failed'
    );
    await failOnApp(app, wire, 'purge-async');
    const purged = await tracker.invoke('Bunqueue', 'purgeDlqAsync', () => app.purgeDlqAsync());
    ensure(purged === 1, `Bunqueue.purgeDlqAsync returned ${purged}`);

    await app.queue.obliterateAsync();

    // Pause / resume / running state on an empty queue right before close
    ensure(!tracker.call('Bunqueue', 'isRunning', () => app.isRunning()), 'autorun:false ran');
    app.worker.run();
    tracker.call('Bunqueue', 'pause', () => app.pause());
    ensure(
      tracker.call('Bunqueue', 'isPaused', () => app.isPaused()),
      'Bunqueue.pause failed'
    );
    await eventually(
      () => app.queue.isPausedAsync(),
      (p) => p === true,
      'Bunqueue.pause did not pause queue'
    );
    tracker.call('Bunqueue', 'resume', () => app.resume());
    await eventually(
      () => app.queue.isPausedAsync(),
      (p) => p === false,
      'Bunqueue.resume did not resume queue'
    );
    await tracker.invoke('Bunqueue', 'pauseAsync', () => app.pauseAsync());
    ensure(await app.queue.isPausedAsync(), 'Bunqueue.pauseAsync failed');
    await tracker.invoke('Bunqueue', 'resumeAsync', () => app.resumeAsync());
    ensure(!(await app.queue.isPausedAsync()), 'Bunqueue.resumeAsync failed');

    await tracker.invoke('Bunqueue', 'close', () => app.close());
    ensure(
      tracker.call('Bunqueue', 'isClosed', () => app.isClosed()),
      'Bunqueue.isClosed false after close'
    );
    ensure(closingEvents === 1 && closedEvents === 1, 'Bunqueue close lifecycle events missed');
    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await app.close(true).catch(() => {});
    wire.close();
  }
}
