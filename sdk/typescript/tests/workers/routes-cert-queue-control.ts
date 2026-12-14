/** Workerd certification route: Queue control, mutations, events, lifecycle, clean, trim. */

import { Queue, TcpConnectionPool } from 'bunqueue-client';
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

export async function certQueueControl(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-queue-control');
  const queue = new Queue<{ value: number }>(uniq('qc-mut'), queueOpts(env));
  const control = new Queue<{ value: number }>(uniq('qc-ctl'), queueOpts(env));
  const closeQueue = new Queue(uniq('qc-close'), queueOpts(env));
  const disconnectQueue = new Queue(uniq('qc-disc'), queueOpts(env));
  const wire = new TcpConnectionPool(tcpConn(env));

  try {
    await tracker.invoke('Queue', 'waitUntilReady', () => queue.waitUntilReady());
    const version = await tracker.invoke('Queue', 'getVersion', () => queue.getVersion());
    ensure(
      typeof version === 'string' && /^bunqueue:\d+\.\d+\.\d+/.test(version),
      `Queue.getVersion returned unexpected value: ${String(version)}`
    );
    const health = tracker.call('Queue', 'getHealth', () => queue.getHealth());
    ensure(health !== null, 'Queue.getHealth returned null over TCP');

    const mutable = await queue.add('mutable', { value: 1 }, { durable: true });
    await tracker.invoke('Queue', 'addJobLog', () => queue.addJobLog(mutable.id, 'first log'));
    let logs = await tracker.invoke('Queue', 'getJobLogs', () => queue.getJobLogs(mutable.id));
    ensure(
      logs.logs.some((line) => line.includes('first log')),
      'getJobLogs missed entry'
    );
    await tracker.invoke('Queue', 'clearJobLogs', () => queue.clearJobLogs(mutable.id));
    logs = await queue.getJobLogs(mutable.id);
    ensure(logs.count === 0, 'clearJobLogs did not clear');

    await tracker.invoke('Queue', 'updateJobData', () =>
      queue.updateJobData(mutable.id, { value: 2 })
    );
    ensure((await queue.getJob(mutable.id))?.data.value === 2, 'updateJobData failed');
    await tracker.invoke('Queue', 'changeJobPriority', () =>
      queue.changeJobPriority(mutable.id, { priority: 42, lifo: true })
    );
    ensure((await queue.getJob(mutable.id))?.priority === 42, 'changeJobPriority failed');
    await tracker.invoke('Queue', 'changeJobDelay', () => queue.changeJobDelay(mutable.id, 60_000));
    ensure((await queue.getJobState(mutable.id)) === 'delayed', 'changeJobDelay failed');
    await tracker.invoke('Queue', 'promoteJob', () => queue.promoteJob(mutable.id));
    ensure((await queue.getJobState(mutable.id)) !== 'delayed', 'promoteJob failed');

    const delayed = await queue.addBulk(
      [1, 2].map((value) => ({
        name: 'delayed',
        data: { value },
        opts: { delay: 60_000, durable: true },
      }))
    );
    const promoted = await tracker.invoke('Queue', 'promoteJobs', () =>
      queue.promoteJobs({ count: 2 })
    );
    ensure(promoted === 2, `promoteJobs returned ${promoted}`);
    for (const j of delayed) ensure((await queue.getJobState(j.id)) !== 'delayed', 'still delayed');

    // Sync remove + async removeAsync
    const remSync = await queue.add('rem-sync', { value: 3 }, { durable: true });
    tracker.call('Queue', 'remove', () => queue.remove(remSync.id));
    await eventually(
      () => queue.getJobState(remSync.id),
      (s) => s === 'unknown',
      'remove did not delete job'
    );
    const remAsync = await queue.add('rem-async', { value: 4 }, { durable: true });
    await tracker.invoke('Queue', 'removeAsync', () => queue.removeAsync(remAsync.id));
    ensure((await queue.getJobState(remAsync.id)) === 'unknown', 'removeAsync failed');
    await queue.obliterateAsync();

    // extendJobLock + retryJob + retryJobs + cleanAsync + trimEvents
    const locked = await queue.add('locked', { value: 5 }, { attempts: 1, durable: true });
    const lockPull = await pullWireJob(wire, queue.name, 'wk-lock');
    ensure(lockPull.id === locked.id, 'locked job mismatch');
    const extended = await tracker.invoke('Queue', 'extendJobLock', () =>
      queue.extendJobLock(locked.id, lockPull.token, 30_000)
    );
    ensure(extended === 30_000, `extendJobLock returned ${extended}`);
    await tracker.invoke('Queue', 'updateJobProgress', () =>
      queue.updateJobProgress(locked.id, 65)
    );
    const progNum = await wire.send({ cmd: 'GetProgress', id: locked.id });
    ensure(
      progNum.ok === true && progNum.progress === 65,
      `Queue.updateJobProgress(65) failed: ${JSON.stringify(progNum)}`
    );
    await queue.updateJobProgress(locked.id, { phase: 'active-phase' });
    const progObj = await wire.send({ cmd: 'GetProgress', id: locked.id });
    ensure(
      progObj.ok === true &&
        progObj.progress === 0 &&
        progObj.message === JSON.stringify({ phase: 'active-phase' }),
      `Queue.updateJobProgress(object) failed: ${JSON.stringify(progObj)}`
    );
    await failWireJob(wire, lockPull.id, lockPull.token, 'retry-trigger');
    ensure((await queue.getJobState(locked.id)) === 'failed', 'job did not fail');

    await tracker.invoke('Queue', 'retryJob', () => queue.retryJob(locked.id));
    ensure((await queue.getJobState(locked.id)) === 'waiting', 'retryJob did not requeue');
    const compPull = await pullWireJob(wire, queue.name, 'wk-retry');
    await ackWireJob(wire, compPull.id, compPull.token, 'ok');
    ensure((await queue.getJobState(locked.id)) === 'completed', 'job did not complete');

    await tracker.invoke('Queue', 'retryJobs', () =>
      queue.retryJobs({ state: 'completed', count: 1 })
    );
    await eventually(
      () => queue.getJobState(locked.id),
      (s) => s === 'waiting',
      'retryJobs did not requeue completed job'
    );
    const cleanPull = await pullWireJob(wire, queue.name, 'wk-clean');
    await ackWireJob(wire, cleanPull.id, cleanPull.token, 'cleaned');

    const cleaned = await tracker.invoke('Queue', 'cleanAsync', () =>
      queue.cleanAsync(0, 100, 'completed')
    );
    ensure(cleaned.includes(locked.id), 'cleanAsync missed completed job');

    const trimmed = await tracker.invoke('Queue', 'trimEvents', () => queue.trimEvents(1));
    ensure(trimmed > 0, `trimEvents returned ${trimmed}`);
    ensure((await queue.trimEvents(1)) === 0, 'trimEvents was not idempotent');

    // Events + pause/resume + drain + obliterate
    let pausedCount = 0;
    let resumedOnce = false;
    const onPaused = () => {
      pausedCount += 1;
    };
    tracker.call('Queue', 'on', () => control.on('paused', onPaused));
    tracker.call('Queue', 'once', () =>
      control.once('resumed', () => {
        resumedOnce = true;
      })
    );
    tracker.call('Queue', 'pause', () => control.pause());
    ensure(pausedCount === 1, 'paused listener did not fire');
    tracker.call('Queue', 'off', () => control.off('paused', onPaused));
    await eventually(
      () => control.isPausedAsync(),
      (p) => p === true,
      'pause not applied'
    );
    tracker.call('Queue', 'resume', () => control.resume());
    ensure(resumedOnce, 'resumed once listener did not fire');
    await eventually(
      () => control.isPausedAsync(),
      (p) => p === false,
      'resume not applied'
    );

    await tracker.invoke('Queue', 'pauseAsync', () => control.pauseAsync());
    const pausedAsync = await tracker.invoke('Queue', 'isPausedAsync', () =>
      control.isPausedAsync()
    );
    ensure(pausedAsync === true, 'isPausedAsync returned false');
    await tracker.invoke('Queue', 'resumeAsync', () => control.resumeAsync());

    await control.add('d1', { value: 1 }, { durable: true });
    tracker.call('Queue', 'drain', () => control.drain());
    await eventually(
      () => control.countAsync(),
      (c) => c === 0,
      'drain did not clear queue'
    );
    await control.add('d2', { value: 2 }, { durable: true });
    const drained = await tracker.invoke('Queue', 'drainAsync', () => control.drainAsync());
    ensure(drained === 1, `drainAsync returned ${drained}`);

    await control.add('o1', { value: 3 }, { durable: true });
    tracker.call('Queue', 'obliterate', () => control.obliterate());
    await eventually(
      () => control.countAsync(),
      (c) => c === 0,
      'obliterate did not clear queue'
    );
    await control.add('o2', { value: 4 }, { durable: true });
    await tracker.invoke('Queue', 'obliterateAsync', () => control.obliterateAsync());
    ensure((await control.countAsync()) === 0, 'obliterateAsync did not clear queue');

    tracker.call('Queue', 'close', () => closeQueue.close());
    await tracker.invoke('Queue', 'disconnect', () => disconnectQueue.disconnect());
    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await control.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
    await control.disconnect().catch(() => {});
    closeQueue.close();
    await disconnectQueue.disconnect().catch(() => {});
    wire.close();
  }
}
