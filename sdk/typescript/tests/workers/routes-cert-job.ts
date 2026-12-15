/** Workerd certification route: Job static helpers & core lifecycle/mutation methods. */

import { Job, Queue, TcpConnectionPool } from 'bunqueue-client';
import {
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

export async function certJob(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-job');
  const queue = new Queue<{ value: number }>(uniq('job-mut'), queueOpts(env));
  const wire = new TcpConnectionPool(tcpConn(env));

  try {
    // 6 static Job methods
    const created = await tracker.invoke('Job', 'create', () =>
      Job.create(queue, 'static-one', { value: 1 }, { durable: true, group: { id: 'wk-grp' } })
    );
    ensure(created.data.value === 1 && created.id.length > 0, 'Job.create failed');

    const bulk = await tracker.invoke('Job', 'createBulk', () =>
      Job.createBulk(queue, [
        { name: 'b1', data: { value: 2 }, opts: { durable: true } },
        { name: 'b2', data: { value: 3 }, opts: { durable: true } },
      ])
    );
    ensure(bulk.length === 2, 'Job.createBulk failed');

    const loaded = await tracker.invoke('Job', 'fromId', () => Job.fromId(queue, created.id));
    ensure(loaded?.id === created.id && loaded.data.value === 1, 'Job.fromId mismatch');
    ensure((await Job.fromId(queue, 'missing-static-id')) === undefined, 'Job.fromId miss');

    const json = tracker.call('Job', 'toJSON', () => created.toJSON());
    ensure(json.id === created.id && json.data.value === 1, 'Job.toJSON mismatch');
    const raw = tracker.call('Job', 'asJSON', () => created.asJSON());
    ensure(JSON.parse(raw.data).value === 1, 'Job.asJSON mismatch');
    const sandbox = tracker.call('Job', 'asJSONSandbox', () => created.asJSONSandbox());
    ensure(
      sandbox.id === created.id &&
        sandbox.queueName === queue.name &&
        sandbox.prefix === 'bull' &&
        sandbox.gid === 'wk-grp' &&
        sandbox.data.value === 1,
      'Job.asJSONSandbox mismatch'
    );

    const revived = tracker.call('Job', 'fromJSON', () =>
      Job.fromJSON<{ value: number }>(queue, raw, created.id)
    );
    ensure(revived.id === created.id && revived.data.value === 1, 'Job.fromJSON mismatch');

    const cloned = tracker.call('Job', 'fromJob', () => Job.fromJob(queue, created));
    ensure(
      cloned !== created &&
        cloned.id === created.id &&
        cloned.data.value === 1 &&
        cloned.gid === 'wk-grp' &&
        cloned.queueName === queue.name,
      'Job.fromJob mismatch'
    );

    tracker.call('Job', 'optsFromJSON', () => {
      const parsed = Job.optsFromJSON('{"attempts":3,"fpof":true,"kl":5}');
      ensure(parsed.attempts === 3 && parsed.failParentOnFailure && parsed.keepLogs === 5, 'opts');
    });
    const staticAdd = await Job.addJob(queue, 'static-add', { value: 7 }, { durable: true });
    const flowEntry = tracker.call('Job', 'toFlowEntry', () =>
      staticAdd.toFlowEntry({ id: 'p-1', queue: 'bull:p' })
    );
    ensure(flowEntry.jobId === staticAdd.id && flowEntry.queueName === queue.name, 'toFlowEntry');
    await staticAdd.remove();
    const bound = new Job(queue, 'bound-add', { value: 8 }, { durable: true });
    const boundId = await tracker.invoke('Job', 'addJob', () => bound.addJob());
    ensure(boundId.length > 0 && bound.id === boundId, 'Job.addJob');
    await bound.remove();

    tracker.call('Job', 'setBatch', () => created.setBatch([created, bulk[1]]));
    const batch = tracker.call('Job', 'getBatch', () => created.getBatch());
    ensure(
      batch.length === 2 && batch[0]?.id === created.id && batch[1]?.id === bulk[1].id,
      'Job.setBatch/getBatch mismatch'
    );
    batch.pop();
    ensure(created.getBatch().length === 2, 'Job.getBatch did not return defensive copy');

    await tracker.invoke('Job', 'addJobLog', () =>
      Job.addJobLog(queue, created.id, 'static-log-line')
    );
    const staticLogs = await queue.getJobLogs(created.id);
    ensure(
      staticLogs.logs.some((l) => l.includes('static-log-line')),
      'Job.addJobLog missing'
    );

    // Instance mutations, logs, priority, delay, promote, state, remove
    await tracker.invoke('Job', 'updateData', () => created.updateData({ value: 20 }));
    ensure((await queue.getJob(created.id))?.data.value === 20, 'Job.updateData failed');
    await tracker.invoke('Job', 'log', () => created.log('instance-log-line'));
    ensure((await queue.getJobLogs(created.id)).count >= 2, 'Job.log did not persist');
    await tracker.invoke('Job', 'clearLogs', () => created.clearLogs());
    ensure((await queue.getJobLogs(created.id)).count === 0, 'Job.clearLogs did not clear');

    ensure(await tracker.invoke('Job', 'isWaiting', () => created.isWaiting()), 'isWaiting false');
    await tracker.invoke('Job', 'changePriority', () => created.changePriority({ priority: 17 }));
    ensure((await queue.getJob(created.id))?.priority === 17, 'Job.changePriority failed');
    await created.changePriority({ priority: 0 });

    await tracker.invoke('Job', 'changeDelay', () => created.changeDelay(60_000));
    ensure(await tracker.invoke('Job', 'isDelayed', () => created.isDelayed()), 'isDelayed false');
    await tracker.invoke('Job', 'promote', () => created.promote());
    ensure(
      (await tracker.invoke('Job', 'getState', () => created.getState())) === 'waiting',
      'Job.getState after promote was not waiting'
    );

    const removable = bulk[0];
    await tracker.invoke('Job', 'remove', () => removable.remove());
    ensure((await queue.getJobState(removable.id)) === 'unknown', 'Job.remove failed');
    await queue.obliterateAsync();

    // Failed state + retry + discard + deduplication
    const toFail = await queue.add('to-fail', { value: 4 }, { attempts: 1, durable: true });
    const pulled = await pullWireJob(wire, queue.name, 'wk-job-fail');
    await failWireJob(wire, pulled.id, pulled.token, 'job-fail-test');
    const failedJob = await queue.getJob(toFail.id);
    ensure(failedJob !== null, 'failed job not readable');
    ensure(await tracker.invoke('Job', 'isFailed', () => failedJob.isFailed()), 'isFailed false');
    await tracker.invoke('Job', 'retry', () => failedJob.retry());
    ensure(await failedJob.isWaiting(), 'Job.retry did not return to waiting');
    await queue.removeAsync(toFail.id);

    const discarded = await queue.add('discard', { value: 5 }, { durable: true });
    tracker.call('Job', 'discard', () => discarded.discard());
    await eventually(
      () => queue.getJobState(discarded.id),
      (s) => s === 'failed',
      'Job.discard did not move job to failed'
    );

    const dedupId = uniq('dedup');
    const dedupJob = await queue.add(
      'dedup',
      { value: 6 },
      { durable: true, deduplication: { id: dedupId } }
    );
    ensure(
      await tracker.invoke('Job', 'removeDeduplicationKey', () =>
        dedupJob.removeDeduplicationKey()
      ),
      'Job.removeDeduplicationKey returned false'
    );
    ensure((await queue.getDeduplicationJobId(dedupId)) === null, 'dedup key remained');

    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
    wire.close();
  }
}
