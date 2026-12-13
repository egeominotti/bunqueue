/** Workerd certification route: Queue limits, groups, workers, metrics, and QueueGroup. */

import { Queue, QueueGroup, TcpConnectionPool } from 'bunqueue-client';
import {
  ackWireJob,
  ensure,
  ensureEqual,
  eventually,
  pullWireJob,
  queueOpts,
  tcpConn,
  uniq,
} from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

export async function certQueueGroupsLimits(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-queue-groups-limits');
  const queue = new Queue<{ value: number }>(uniq('qgl-lim'), queueOpts(env));
  const groupQueue = new Queue<{ value: number }>(uniq('qgl-grp'), queueOpts(env));
  const group = new QueueGroup(uniq('qgl-ns'));
  const first = tracker.call('QueueGroup', 'getQueue', () =>
    group.getQueue<{ value: number }>('first', queueOpts(env))
  );
  const second = group.getQueue<{ value: number }>('second', queueOpts(env));
  const wire = new TcpConnectionPool(tcpConn(env));
  const workerId = uniq('worker');
  let registeredWorker = false;

  try {
    // Global concurrency + isMaxed
    tracker.call('Queue', 'setGlobalConcurrency', () => queue.setGlobalConcurrency(2));
    await eventually(
      () => queue.getGlobalConcurrency(),
      (v) => v === 2,
      'setGlobalConcurrency not applied'
    );
    ensure(
      (await tracker.invoke('Queue', 'getGlobalConcurrency', () =>
        queue.getGlobalConcurrency()
      )) === 2,
      'getGlobalConcurrency mismatch'
    );
    tracker.call('Queue', 'removeGlobalConcurrency', () => queue.removeGlobalConcurrency());
    await eventually(
      () => queue.getGlobalConcurrency(),
      (v) => v === null,
      'removeGlobalConcurrency not applied'
    );
    await tracker.invoke('Queue', 'setGlobalConcurrencyAsync', () =>
      queue.setGlobalConcurrencyAsync(1)
    );

    const active = await queue.add('active', { value: 1 }, { durable: true });
    const activePull = await pullWireJob(wire, queue.name, 'wk-maxed');
    ensure(activePull.id === active.id, 'maxed job mismatch');
    const maxed = await tracker.invoke('Queue', 'isMaxed', () => queue.isMaxed());
    ensure(maxed === true, 'isMaxed returned false at concurrency cap');
    await tracker.invoke('Queue', 'removeGlobalConcurrencyAsync', () =>
      queue.removeGlobalConcurrencyAsync()
    );
    ensure((await queue.getGlobalConcurrency()) === null, 'removeGlobalConcurrencyAsync failed');
    await ackWireJob(wire, activePull.id, activePull.token, { ok: true });

    // Global rate limit + rateLimit/getRateLimitTtl
    tracker.call('Queue', 'setGlobalRateLimit', () => queue.setGlobalRateLimit(3, 60_000));
    await eventually(
      () => queue.getGlobalRateLimit(),
      (v) => v?.max === 3,
      'setGlobalRateLimit not applied'
    );
    ensureEqual(
      await tracker.invoke('Queue', 'getGlobalRateLimit', () => queue.getGlobalRateLimit()),
      { max: 3, duration: 60_000 },
      'getGlobalRateLimit mismatch'
    );
    tracker.call('Queue', 'removeGlobalRateLimit', () => queue.removeGlobalRateLimit());
    await eventually(
      () => queue.getGlobalRateLimit(),
      (v) => v === null,
      'removeGlobalRateLimit not applied'
    );
    await tracker.invoke('Queue', 'setGlobalRateLimitAsync', () =>
      queue.setGlobalRateLimitAsync(2, 30_000)
    );
    ensureEqual(await queue.getGlobalRateLimit(), { max: 2, duration: 30_000 }, 'rateLimitAsync');
    await tracker.invoke('Queue', 'removeGlobalRateLimitAsync', () =>
      queue.removeGlobalRateLimitAsync()
    );

    await tracker.invoke('Queue', 'rateLimit', () => queue.rateLimit(2_000));
    const ttl = await tracker.invoke('Queue', 'getRateLimitTtl', () => queue.getRateLimitTtl());
    ensure(ttl > 0 && ttl <= 2_000, `getRateLimitTtl returned ${ttl}`);
    await queue.removeGlobalRateLimitAsync();

    // Workers registration + getWorkers/getWorkersCount + getMetrics
    const reg = await wire.send({
      cmd: 'RegisterWorker',
      name: 'wk-cert-worker',
      queues: [queue.name],
      concurrency: 1,
      workerId,
    });
    ensure(reg.ok === true, `RegisterWorker failed: ${JSON.stringify(reg)}`);
    registeredWorker = true;
    const workers = await tracker.invoke('Queue', 'getWorkers', () => queue.getWorkers());
    ensure(
      workers.some((w) => w.queues?.includes(queue.name)),
      'getWorkers missed worker'
    );
    const workerCount = await tracker.invoke('Queue', 'getWorkersCount', () =>
      queue.getWorkersCount()
    );
    ensure(workerCount >= 1, `getWorkersCount returned ${workerCount}`);
    const metrics = await tracker.invoke('Queue', 'getMetrics', () =>
      queue.getMetrics('completed', 0, -1)
    );
    ensure(metrics.meta.count >= 1, `getMetrics returned ${metrics.meta.count}`);

    // Job groups on groupQueue
    await groupQueue.addBulk([
      { name: 'A1', data: { value: 1 }, opts: { group: { id: 'A' }, durable: true } },
      { name: 'A2', data: { value: 2 }, opts: { group: { id: 'A' }, durable: true } },
      { name: 'B1', data: { value: 3 }, opts: { group: { id: 'B' }, durable: true } },
    ]);
    ensure(
      (await tracker.invoke('Queue', 'getGroupJobsCount', () =>
        groupQueue.getGroupJobsCount('A')
      )) === 2,
      'getGroupJobsCount mismatch'
    );
    ensure(
      (await tracker.invoke('Queue', 'getGroupsJobsCount', () =>
        groupQueue.getGroupsJobsCount(1)
      )) === 3,
      'getGroupsJobsCount mismatch'
    );
    const groupJobs = await tracker.invoke('Queue', 'getGroupJobs', () =>
      groupQueue.getGroupJobs('A')
    );
    ensure(groupJobs.length === 2, `getGroupJobs returned ${groupJobs.length}`);
    const prioForGroup = await tracker.invoke('Queue', 'getCountsPerPriorityForGroup', () =>
      groupQueue.getCountsPerPriorityForGroup('A')
    );
    ensure(prioForGroup[0] === 2, 'getCountsPerPriorityForGroup mismatch');

    ensure(
      await tracker.invoke('Queue', 'pauseGroup', () => groupQueue.pauseGroup('A')),
      'pauseGroup false'
    );
    ensure(
      await tracker.invoke('Queue', 'isGroupPaused', () => groupQueue.isGroupPaused('A')),
      'isGroupPaused false'
    );
    ensure(
      await tracker.invoke('Queue', 'resumeGroup', () => groupQueue.resumeGroup('A')),
      'resumeGroup false'
    );

    await tracker.invoke('Queue', 'setGroupRateLimit', () =>
      groupQueue.setGroupRateLimit('A', 1, 60_000)
    );
    ensureEqual(
      await tracker.invoke('Queue', 'getGroupRateLimit', () => groupQueue.getGroupRateLimit('A')),
      { max: 1, duration: 60_000 },
      'getGroupRateLimit mismatch'
    );
    await tracker.invoke('Queue', 'setGroupConcurrency', () =>
      groupQueue.setGroupConcurrency('A', 1)
    );
    ensure(
      (await tracker.invoke('Queue', 'getGroupConcurrency', () =>
        groupQueue.getGroupConcurrency('A')
      )) === 1,
      'getGroupConcurrency mismatch'
    );

    const groupPull = await pullWireJob(wire, groupQueue.name, 'wk-grp', {
      group: { concurrency: 2, limit: { max: 2, duration: 60_000 } },
    });
    const groupActive = await tracker.invoke('Queue', 'getGroupActiveCount', () =>
      groupQueue.getGroupActiveCount('A')
    );
    ensure(groupActive === 1, `getGroupActiveCount returned ${groupActive}`);
    const groupTtl = await tracker.invoke('Queue', 'getGroupRateLimitTtl', () =>
      groupQueue.getGroupRateLimitTtl('A', 1)
    );
    ensure(groupTtl > 0 && groupTtl <= 60_000, `getGroupRateLimitTtl returned ${groupTtl}`);
    await ackWireJob(wire, groupPull.id, groupPull.token);

    ensure(
      (await tracker.invoke('Queue', 'removeGroupRateLimit', () =>
        groupQueue.removeGroupRateLimit('A')
      )) === 1,
      'removeGroupRateLimit mismatch'
    );
    ensure(
      (await tracker.invoke('Queue', 'removeGroupConcurrency', () =>
        groupQueue.removeGroupConcurrency('A')
      )) === 1,
      'removeGroupConcurrency mismatch'
    );

    // QueueGroup async methods
    await first.add('g1', { value: 1 }, { delay: 60_000, durable: true });
    await second.add('g2', { value: 2 }, { delay: 60_000, durable: true });
    const names = await tracker.invoke('QueueGroup', 'listQueuesAsync', () =>
      group.listQueuesAsync()
    );
    ensure(names.includes('first') && names.includes('second'), 'listQueuesAsync incomplete');
    await tracker.invoke('QueueGroup', 'pauseAllAsync', () => group.pauseAllAsync());
    ensure((await first.isPausedAsync()) && (await second.isPausedAsync()), 'pauseAllAsync');
    await tracker.invoke('QueueGroup', 'resumeAllAsync', () => group.resumeAllAsync());
    ensure(!(await first.isPausedAsync()), 'resumeAllAsync');
    const drained = await tracker.invoke('QueueGroup', 'drainAllAsync', () =>
      group.drainAllAsync()
    );
    ensure(drained >= 1, `drainAllAsync returned ${drained}`);
    await second.add('g3', { value: 3 }, { delay: 60_000, durable: true });
    await tracker.invoke('QueueGroup', 'obliterateAllAsync', () => group.obliterateAllAsync());
    ensure((await second.countAsync()) === 0, 'obliterateAllAsync failed');

    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    if (registeredWorker) {
      await wire.send({ cmd: 'UnregisterWorker', workerId }).catch(() => {});
    }
    await queue.obliterateAsync().catch(() => {});
    await groupQueue.obliterateAsync().catch(() => {});
    await first.disconnect().catch(() => {});
    await second.disconnect().catch(() => {});
    await queue.disconnect().catch(() => {});
    await groupQueue.disconnect().catch(() => {});
    wire.close();
  }
}
