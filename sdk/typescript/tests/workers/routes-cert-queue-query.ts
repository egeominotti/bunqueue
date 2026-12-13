/** Workerd certification route: Queue query, counts, dedup/debounce, stream, prometheus. */

import { Queue, TcpConnectionPool } from 'bunqueue-client';
import {
  ackWireJob,
  ensure,
  failWireJob,
  pullWireJob,
  queueOpts,
  tcpConn,
  uniq,
} from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

export async function certQueueQuery(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-queue-query');
  const queryQueue = new Queue<{ kind: string }>(uniq('qq'), queueOpts(env));
  const stateQueue = new Queue<{ kind: string }>(uniq('qs'), queueOpts(env));
  const wire = new TcpConnectionPool(tcpConn(env));
  let activePulled: { id: string; token: string } | null = null;

  try {
    const waiting = await tracker.invoke('Queue', 'add', () =>
      queryQueue.add('waiting', { kind: 'waiting' }, { durable: true })
    );
    const bulk = await tracker.invoke('Queue', 'addBulk', () =>
      queryQueue.addBulk([
        { name: 'prioritized', data: { kind: 'priority' }, opts: { priority: 10, durable: true } },
        { name: 'delayed', data: { kind: 'delay' }, opts: { delay: 60_000, durable: true } },
      ])
    );
    ensure(bulk.length === 2, 'addBulk did not return both jobs');

    const fetched = await tracker.invoke('Queue', 'getJob', () => queryQueue.getJob(waiting.id));
    ensure(fetched?.data.kind === 'waiting', 'getJob payload mismatch');
    const state = await tracker.invoke('Queue', 'getJobState', () =>
      queryQueue.getJobState(waiting.id)
    );
    ensure(state === 'waiting', `getJobState returned ${state}`);

    const allJobs = await tracker.invoke('Queue', 'getJobsAsync', () =>
      queryQueue.getJobsAsync({ end: -1 })
    );
    ensure(allJobs.length === 3, `getJobsAsync returned ${allJobs.length}`);

    const waitingAsync = await tracker.invoke('Queue', 'getWaitingAsync', () =>
      queryQueue.getWaitingAsync(0, -1)
    );
    ensure(
      waitingAsync.some((j) => j.id === waiting.id),
      'getWaitingAsync missed waiting job'
    );

    const delayedAsync = await tracker.invoke('Queue', 'getDelayedAsync', () =>
      queryQueue.getDelayedAsync(0, -1)
    );
    ensure(
      delayedAsync.some((j) => j.id === bulk[1].id),
      'getDelayedAsync missed delayed job'
    );

    const prioritized = await tracker.invoke('Queue', 'getPrioritized', () =>
      queryQueue.getPrioritized(0, -1)
    );
    ensure(
      prioritized.some((j) => j.id === bulk[0].id),
      'getPrioritized missed prioritized job'
    );
    const prioCount = await tracker.invoke('Queue', 'getPrioritizedCount', () =>
      queryQueue.getPrioritizedCount()
    );
    ensure(prioCount === 1, `getPrioritizedCount returned ${prioCount}`);

    // Create completed (with stream chunk), failed, and active jobs on stateQueue via wire PULL.
    const completed = await stateQueue.add('complete', { kind: 'complete' }, { durable: true });
    const compPull = await pullWireJob(wire, stateQueue.name, 'wk-qq-comp');
    const compJob = await stateQueue.getJob(compPull.id);
    ensure(compJob !== null, 'completed fixture not readable');
    compJob.token = compPull.token;
    await compJob.stream('q-chunk', { event: 'token' });
    await ackWireJob(wire, compPull.id, compPull.token, { kind: 'complete' });

    const streamSnap = await tracker.invoke('Queue', 'getJobStream', () =>
      stateQueue.getJobStream(completed.id)
    );
    ensure(
      streamSnap.closed &&
        streamSnap.chunks.length === 1 &&
        streamSnap.chunks[0]?.data === 'q-chunk',
      'Queue.getJobStream did not return streamed chunk'
    );

    const failed = await stateQueue.add('fail', { kind: 'fail' }, { attempts: 1, durable: true });
    const failPull = await pullWireJob(wire, stateQueue.name, 'wk-qq-fail');
    await failWireJob(wire, failPull.id, failPull.token, 'workerd query failure');

    const active = await stateQueue.add('active', { kind: 'active' }, { durable: true });
    activePulled = await pullWireJob(wire, stateQueue.name, 'wk-qq-active');
    ensure(activePulled.id === active.id, 'active job mismatch');

    const activeAsync = await tracker.invoke('Queue', 'getActiveAsync', () =>
      stateQueue.getActiveAsync(0, -1)
    );
    ensure(
      activeAsync.some((j) => j.id === active.id),
      'getActiveAsync missed active job'
    );
    const completedAsync = await tracker.invoke('Queue', 'getCompletedAsync', () =>
      stateQueue.getCompletedAsync(0, -1)
    );
    ensure(
      completedAsync.some((j) => j.id === completed.id),
      'getCompletedAsync missed completed job'
    );
    const failedAsync = await tracker.invoke('Queue', 'getFailedAsync', () =>
      stateQueue.getFailedAsync(0, -1)
    );
    ensure(
      failedAsync.some((j) => j.id === failed.id),
      'getFailedAsync missed failed job'
    );

    const counts = await tracker.invoke('Queue', 'getJobCounts', async () =>
      stateQueue.getJobCounts()
    );
    ensure(counts.active === 1 && counts.completed >= 1 && counts.failed >= 1, 'bad job counts');
    const asyncCounts = await tracker.invoke('Queue', 'getJobCountsAsync', () =>
      stateQueue.getJobCountsAsync()
    );
    ensure(asyncCounts.active === 1, 'getJobCountsAsync missed active');
    const byTypes = await tracker.invoke('Queue', 'getJobCountByTypes', () =>
      stateQueue.getJobCountByTypes('active', 'completed', 'failed')
    );
    ensure(byTypes >= 3, `getJobCountByTypes returned ${byTypes}`);

    const prom = await tracker.invoke('Queue', 'exportPrometheusMetrics', () =>
      stateQueue.exportPrometheusMetrics({ env: 'workerd' })
    );
    ensure(prom.includes('bullmq_job_count'), 'exportPrometheusMetrics missing metric');

    // Debounce & deduplication helpers
    const debKey = uniq('deb');
    const debJob = await queryQueue.add(
      'deb',
      { kind: 'deb' },
      { deduplication: { id: debKey }, durable: true }
    );
    const debId = await tracker.invoke('Queue', 'getDebounceJobId', () =>
      queryQueue.getDebounceJobId(debKey)
    );
    ensure(debId === debJob.id, 'getDebounceJobId mismatch');
    const debRemoved = await tracker.invoke('Queue', 'removeDebounceKey', () =>
      queryQueue.removeDebounceKey(debKey)
    );
    ensure(debRemoved === 1, 'removeDebounceKey returned non-1');
    await queryQueue.removeAsync(debJob.id);

    const dedupKey = uniq('dedup');
    const dedupJob = await queryQueue.add(
      'dedup',
      { kind: 'dedup' },
      { deduplication: { id: dedupKey }, durable: true }
    );
    const ownerId = await tracker.invoke('Queue', 'getDeduplicationJobId', () =>
      queryQueue.getDeduplicationJobId(dedupKey)
    );
    ensure(ownerId === dedupJob.id, 'getDeduplicationJobId mismatch');
    const dedupRemoved = await tracker.invoke('Queue', 'removeDeduplicationKey', () =>
      queryQueue.removeDeduplicationKey(dedupKey)
    );
    ensure(dedupRemoved === 1, 'removeDeduplicationKey returned non-1');
    await queryQueue.removeAsync(dedupJob.id);

    const countAsync = await tracker.invoke('Queue', 'countAsync', () => queryQueue.countAsync());
    ensure(countAsync === 3, `countAsync returned ${countAsync}`);
    const prioCounts = await tracker.invoke('Queue', 'getCountsPerPriorityAsync', () =>
      queryQueue.getCountsPerPriorityAsync()
    );
    ensure(prioCounts[10] === 1, 'getCountsPerPriorityAsync missed priority 10');

    const countChecks: Array<[string, () => Promise<number>, (v: number) => boolean]> = [
      ['getWaitingCount', () => queryQueue.getWaitingCount(), (v) => v >= 1],
      ['getDelayedCount', () => queryQueue.getDelayedCount(), (v) => v === 1],
      ['getActiveCount', () => stateQueue.getActiveCount(), (v) => v === 1],
      ['getCompletedCount', () => stateQueue.getCompletedCount(), (v) => v >= 1],
      ['getFailedCount', () => stateQueue.getFailedCount(), (v) => v >= 1],
    ];
    for (const [method, op, valid] of countChecks) {
      const value = await tracker.invoke('Queue', method, op);
      ensure(valid(value), `${method} returned ${value}`);
    }

    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    if (activePulled) {
      await ackWireJob(wire, activePulled.id, activePulled.token).catch(() => {});
    }
    await queryQueue.obliterateAsync().catch(() => {});
    await stateQueue.obliterateAsync().catch(() => {});
    await queryQueue.disconnect().catch(() => {});
    await stateQueue.disconnect().catch(() => {});
    wire.close();
  }
}
