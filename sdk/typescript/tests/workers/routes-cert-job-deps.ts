/** Workerd certification route: Job active lease, stream, manual moves, and dependencies. */

import { FlowProducer, Queue, TcpConnectionPool } from 'bunqueue-client';
import {
  ackWireJob,
  ensure,
  ensureEqual,
  pullWireJob,
  queueOpts,
  tcpConn,
  uniq,
} from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

export async function certJobDeps(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-job-deps');
  const queue = new Queue<{ value: number }>(uniq('job-act'), queueOpts(env));
  const depQueue = new Queue<{ value: number }>(uniq('job-dep'), queueOpts(env));
  const detachQueue = new Queue<{ value: number }>(uniq('job-det'), queueOpts(env));
  const producer = new FlowProducer(queueOpts(env));
  const wire = new TcpConnectionPool(tcpConn(env));

  try {
    // Active + extendLock + stream + moveToCompleted + isCompleted
    const jComp = await queue.add('comp', { value: 6 }, { attempts: 1, durable: true });
    const pComp = await pullWireJob(wire, queue.name, 'wk-jd-comp');
    const activeJob = await queue.getJob(jComp.id);
    ensure(activeJob !== null, 'activeJob not readable');
    activeJob.token = pComp.token;
    ensure(await tracker.invoke('Job', 'isActive', () => activeJob.isActive()), 'isActive false');

    const extended = await tracker.invoke('Job', 'extendLock', () =>
      activeJob.extendLock(pComp.token, 45_000)
    );
    ensure(extended === 45_000, `Job.extendLock returned ${extended}`);

    await tracker.invoke('Job', 'updateProgress', () => activeJob.updateProgress(40, 'phase-1'));
    const jobProg = await wire.send({ cmd: 'GetProgress', id: activeJob.id });
    ensure(
      jobProg.ok === true && jobProg.progress === 40 && jobProg.message === 'phase-1',
      `Job.updateProgress failed: ${JSON.stringify(jobProg)}`
    );

    const receipt = await tracker.invoke('Job', 'stream', () =>
      activeJob.stream('wk-contract-token', { event: 'token' })
    );
    ensure(receipt.seq === 1, `Job.stream returned seq ${receipt.seq}`);

    await tracker.invoke('Job', 'moveToCompleted', () =>
      activeJob.moveToCompleted({ answer: 42 }, pComp.token)
    );
    ensure(
      await tracker.invoke('Job', 'isCompleted', () => activeJob.isCompleted()),
      'isCompleted false'
    );

    // moveToFailed + getFailedChildrenValues + getIgnoredChildrenFailures
    const jFail = await queue.add('fail', { value: 7 }, { attempts: 1, durable: true });
    const pFail = await pullWireJob(wire, queue.name, 'wk-jd-fail');
    const failJob = await queue.getJob(jFail.id);
    ensure(failJob !== null, 'failJob not readable');
    await tracker.invoke('Job', 'moveToFailed', () =>
      failJob.moveToFailed(new Error('explicit job failure'), pFail.token)
    );
    ensure(await failJob.isFailed(), 'Job.moveToFailed did not fail job');
    ensureEqual(
      await tracker.invoke('Job', 'getFailedChildrenValues', () =>
        failJob.getFailedChildrenValues()
      ),
      {},
      'unexpected failed children'
    );
    ensureEqual(
      await tracker.invoke('Job', 'getIgnoredChildrenFailures', () =>
        failJob.getIgnoredChildrenFailures()
      ),
      {},
      'unexpected ignored failures'
    );

    // moveToWait
    const jWait = await queue.add('wait', { value: 8 }, { attempts: 1, durable: true });
    const pWait = await pullWireJob(wire, queue.name, 'wk-jd-wait');
    const waitJob = await queue.getJob(jWait.id);
    ensure(waitJob !== null, 'waitJob not readable');
    ensure(
      await tracker.invoke('Job', 'moveToWait', () => waitJob.moveToWait(pWait.token)),
      'Job.moveToWait returned false'
    );
    ensure(await waitJob.isWaiting(), 'Job.moveToWait did not restore waiting');
    await queue.removeAsync(jWait.id);

    // moveToDelayed
    const jDel = await queue.add('del', { value: 9 }, { attempts: 1, durable: true });
    const pDel = await pullWireJob(wire, queue.name, 'wk-jd-del');
    const delJob = await queue.getJob(jDel.id);
    ensure(delJob !== null, 'delJob not readable');
    await tracker.invoke('Job', 'moveToDelayed', () =>
      delJob.moveToDelayed(Date.now() + 60_000, pDel.token)
    );
    ensure(await delJob.isDelayed(), 'Job.moveToDelayed did not delay job');

    // moveToWaitingChildren + isWaitingChildren
    const jPark = await queue.add('park', { value: 10 }, { attempts: 1, durable: true });
    const pPark = await pullWireJob(wire, queue.name, 'wk-jd-park');
    const parkJob = await queue.getJob(jPark.id);
    ensure(parkJob !== null, 'parkJob not readable');
    ensure(
      await tracker.invoke('Job', 'moveToWaitingChildren', () =>
        parkJob.moveToWaitingChildren(pPark.token)
      ),
      'Job.moveToWaitingChildren returned false'
    );
    ensure(
      await tracker.invoke('Job', 'isWaitingChildren', () => parkJob.isWaitingChildren()),
      'isWaitingChildren false'
    );

    // Parent/children dependencies: getChildrenValues, getDependencies, getDependenciesCount, removeUnprocessedChildren
    const depFlow = await producer.add({
      name: 'parent',
      queueName: depQueue.name,
      data: { value: 13 },
      opts: { priority: 20, durable: true },
      children: [
        {
          name: 'child-done',
          queueName: depQueue.name,
          data: { value: 11 },
          opts: { durable: true },
        },
        {
          name: 'child-wait',
          queueName: depQueue.name,
          data: { value: 12 },
          opts: { durable: true },
        },
      ],
    });
    const childIds = (depFlow.children ?? []).map((c) => c.job.id);
    ensure(childIds.length === 2, 'depFlow missing children');
    const donePull = await pullWireJob(wire, depQueue.name, 'wk-jd-child');
    const waitingChildId = childIds.find((id) => id !== donePull.id);
    ensure(waitingChildId !== undefined, 'waitingChildId missing');
    await ackWireJob(wire, donePull.id, donePull.token, { child: 'done' });

    const parentJob = await depQueue.getJob(depFlow.job.id);
    ensure(parentJob !== null, 'parentJob not readable');
    const children = await tracker.invoke('Job', 'getChildrenValues', () =>
      parentJob.getChildrenValues<{ child: string }>()
    );
    ensure(children[`${depQueue.name}:${donePull.id}`]?.child === 'done', 'child result absent');
    const deps = await tracker.invoke('Job', 'getDependencies', () =>
      parentJob.getDependencies({ processed: { count: 10 }, unprocessed: { count: 10 } })
    );
    ensure(deps.unprocessed.length === 1, 'unprocessed dependency absent');
    ensureEqual(
      await tracker.invoke('Job', 'getDependenciesCount', () => parentJob.getDependenciesCount()),
      { processed: 1, unprocessed: 1 },
      'getDependenciesCount mismatch'
    );
    await tracker.invoke('Job', 'removeUnprocessedChildren', () =>
      parentJob.removeUnprocessedChildren()
    );
    ensure(
      (await depQueue.getJobState(waitingChildId)) === 'unknown',
      'unprocessed child remained'
    );

    // removeChildDependency
    const detachFlow = await producer.add({
      name: 'parent-only',
      queueName: detachQueue.name,
      data: { value: 14 },
      opts: { durable: true },
      children: [
        {
          name: 'child-only',
          queueName: detachQueue.name,
          data: { value: 15 },
          opts: { durable: true },
        },
      ],
    });
    const detachChildId = detachFlow.children?.[0]?.job.id;
    ensure(detachChildId !== undefined, 'detachChildId missing');
    const childJob = await detachQueue.getJob(detachChildId);
    ensure(childJob !== null, 'childJob not readable');
    ensure(
      await tracker.invoke('Job', 'removeChildDependency', () => childJob.removeChildDependency()),
      'Job.removeChildDependency returned false'
    );

    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await depQueue.obliterateAsync().catch(() => {});
    await detachQueue.obliterateAsync().catch(() => {});
    await producer.close().catch(() => {});
    await queue.disconnect().catch(() => {});
    await depQueue.disconnect().catch(() => {});
    await detachQueue.disconnect().catch(() => {});
    wire.close();
  }
}
