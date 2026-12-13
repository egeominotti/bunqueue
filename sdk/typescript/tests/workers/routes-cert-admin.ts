/** Workerd certification route: all 32 BrokerAdmin methods over TCP. */

import { BrokerAdmin, Queue } from 'bunqueue-client';
import { ensure, queueOpts, tcpConn, uniq } from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

export async function certAdmin(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-admin');
  const conn = tcpConn(env);
  const queueName = uniq('adm');
  const cronName = uniq('adm-cron');
  const customId = uniq('adm-cid');
  const missingId = uniq('adm-miss');

  let embeddedRejected = false;
  try {
    new BrokerAdmin({ embedded: true } as never);
  } catch (err) {
    embeddedRejected = /TCP-only/i.test(err instanceof Error ? err.message : String(err));
  }
  ensure(embeddedRejected, 'BrokerAdmin must reject embedded: true');

  const admin = new BrokerAdmin({ connection: conn });
  const secondary = new BrokerAdmin({ connection: conn });
  const queue = new Queue<{ step: number }>(queueName, queueOpts(env));

  try {
    await tracker.invoke('BrokerAdmin', 'connect', () => admin.connect());
    await tracker.invoke('BrokerAdmin', 'waitUntilReady', () => admin.waitUntilReady());
    ensure(await tracker.invoke('BrokerAdmin', 'ping', () => admin.ping()), 'ping failed');

    const hello = await tracker.invoke('BrokerAdmin', 'hello', () => admin.hello());
    ensure(
      hello.protocolVersion >= 1 &&
        Array.isArray(hello.capabilities) &&
        hello.server === 'bunqueue',
      `hello unexpected: ${JSON.stringify(hello)}`
    );

    const stats = await tracker.invoke('BrokerAdmin', 'getStats', () => admin.getStats());
    ensure(typeof stats.waiting === 'number' && typeof stats.uptime === 'number', 'getStats bad');

    const metrics = await tracker.invoke('BrokerAdmin', 'getMetrics', () => admin.getMetrics());
    ensure(
      typeof metrics.totalPushed === 'number' && typeof metrics.activeConnections === 'number',
      'getMetrics bad'
    );

    const prom = await tracker.invoke('BrokerAdmin', 'getPrometheusMetrics', () =>
      admin.getPrometheusMetrics()
    );
    ensure(typeof prom === 'string' && prom.length > 0, 'getPrometheusMetrics empty');

    const storage = await tracker.invoke('BrokerAdmin', 'getStorageStatus', () =>
      admin.getStorageStatus()
    );
    ensure(typeof storage.diskFull === 'boolean', 'getStorageStatus bad');
    await tracker.invoke('BrokerAdmin', 'compactMemory', () => admin.compactMemory());

    await queue.setGlobalRateLimitAsync(25, 2_000);
    await queue.setGlobalConcurrencyAsync(6);
    const job = await queue.add('inspect', { step: 1 }, { jobId: customId, durable: true });
    await queue.addJobLog(job.id, 'admin-log-entry');

    const queues = await tracker.invoke('BrokerAdmin', 'listQueues', () => admin.listQueues());
    ensure(queues.includes(queueName), `listQueues missing ${queueName}`);

    const limits = await tracker.invoke('BrokerAdmin', 'getQueueLimits', () =>
      admin.getQueueLimits(queueName)
    );
    ensure(limits.concurrencyLimit === 6 && limits.rateLimit?.max === 25, 'getQueueLimits bad');

    const qMetrics = await tracker.invoke('BrokerAdmin', 'getQueueMetrics', () =>
      admin.getQueueMetrics(queueName, 'completed')
    );
    ensure(Array.isArray(qMetrics.data) && typeof qMetrics.meta.count === 'number', 'qMetrics bad');

    const workers = await tracker.invoke('BrokerAdmin', 'listWorkers', () => admin.listWorkers());
    ensure(
      Array.isArray(workers.workers) && typeof workers.stats.total === 'number',
      'listWorkers bad'
    );

    // Crons CRUD
    const cron = await tracker.invoke('BrokerAdmin', 'addCron', () =>
      admin.addCron({ name: cronName, queue: queueName, repeatEvery: 60_000, data: { ok: true } })
    );
    ensure(cron.name === cronName && cron.queue === queueName, 'addCron mismatch');
    const crons = await tracker.invoke('BrokerAdmin', 'listCrons', () => admin.listCrons());
    ensure(
      crons.some((c) => c.name === cronName),
      'listCrons missing cron'
    );
    const fetchedCron = await tracker.invoke('BrokerAdmin', 'getCron', () =>
      admin.getCron(cronName)
    );
    ensure(fetchedCron?.name === cronName && (await admin.getCron(missingId)) === null, 'getCron');
    const delCron = await tracker.invoke('BrokerAdmin', 'deleteCron', () =>
      admin.deleteCron(cronName)
    );
    ensure(delCron === true && (await admin.deleteCron(cronName)) === false, 'deleteCron bad');

    // Webhooks CRUD
    const hook = await tracker.invoke('BrokerAdmin', 'addWebhook', () =>
      admin.addWebhook({
        url: 'https://example.com/wk-admin-hook',
        events: ['job.completed'],
        queue: queueName,
      })
    );
    ensure(typeof hook.webhookId === 'string', 'addWebhook bad');
    const hooks = await tracker.invoke('BrokerAdmin', 'listWebhooks', () => admin.listWebhooks());
    ensure(
      hooks.webhooks.some((w) => w.id === hook.webhookId) && hooks.stats.total >= 1,
      'listWebhooks bad'
    );
    const toggled = await tracker.invoke('BrokerAdmin', 'setWebhookEnabled', () =>
      admin.setWebhookEnabled(hook.webhookId, false)
    );
    ensure(
      toggled === true && (await admin.setWebhookEnabled(missingId, true)) === false,
      'toggle'
    );
    const removed = await tracker.invoke('BrokerAdmin', 'removeWebhook', () =>
      admin.removeWebhook(hook.webhookId)
    );
    ensure(removed === true && (await admin.removeWebhook(hook.webhookId)) === false, 'removeHook');

    // Dashboard snapshots
    const overview = await tracker.invoke('BrokerAdmin', 'getDashboardOverview', () =>
      admin.getDashboardOverview()
    );
    ensure(typeof overview.timestamp === 'number', 'getDashboardOverview bad');
    const dashQueues = await tracker.invoke('BrokerAdmin', 'getDashboardQueues', () =>
      admin.getDashboardQueues()
    );
    ensure(
      dashQueues.queues.some((q) => q.name === queueName),
      'getDashboardQueues missing'
    );
    const dashDetail = await tracker.invoke('BrokerAdmin', 'getDashboardQueue', () =>
      admin.getDashboardQueue(queueName, { includeJobs: true, jobsLimit: 10 })
    );
    ensure(
      dashDetail.name === queueName && (dashDetail.jobs?.waiting.length ?? 0) >= 1,
      'getDashboardQueue missing waiting job'
    );

    // Job inspection, logs, progress
    const snap = await tracker.invoke('BrokerAdmin', 'getJob', () => admin.getJob(job.id));
    ensure(snap?.id === job.id && (await admin.getJob(missingId)) === null, 'getJob bad');
    const byCustom = await tracker.invoke('BrokerAdmin', 'getJobByCustomId', () =>
      admin.getJobByCustomId(customId)
    );
    ensure(
      byCustom?.id === job.id && (await admin.getJobByCustomId(missingId)) === null,
      'getJobByCustomId bad'
    );
    const state = await tracker.invoke('BrokerAdmin', 'getJobState', () =>
      admin.getJobState(job.id)
    );
    ensure(state === 'waiting', `getJobState expected waiting, got ${state}`);

    const logs = await tracker.invoke('BrokerAdmin', 'getJobLogs', () => admin.getJobLogs(job.id));
    ensure(
      logs.count >= 1 && logs.logs.some((l) => l.includes('admin-log-entry')),
      'getJobLogs missing'
    );
    await tracker.invoke('BrokerAdmin', 'clearJobLogs', () => admin.clearJobLogs(job.id));
    ensure((await admin.getJobLogs(job.id)).logs.length === 0, 'clearJobLogs failed');

    const pulled = await admin.connection.call<{ job?: { id: string } }>({
      cmd: 'PULL',
      queue: queueName,
      timeout: 0,
    });
    ensure(pulled.job?.id === job.id, 'PULL failed for getProgress');
    await admin.connection.call({
      cmd: 'Progress',
      id: job.id,
      progress: 65,
      message: 'admin-halfway',
    });
    const prog = await tracker.invoke('BrokerAdmin', 'getProgress', () =>
      admin.getProgress(job.id)
    );
    ensure(prog.progress === 65 && prog.message === 'admin-halfway', 'getProgress bad');
    await admin.connection.call({ cmd: 'ACK', id: job.id, result: { done: true } });

    await secondary.waitUntilReady();
    tracker.call('BrokerAdmin', 'disconnect', () => secondary.disconnect());
    tracker.call('BrokerAdmin', 'close', () => admin.close());
    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
    secondary.close();
    admin.close();
  }
}
