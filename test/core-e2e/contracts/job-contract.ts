import { EventEmitter } from 'node:events';
import { CoreE2eHarness, type CoreE2eMode } from '../support/harness';
import { activateFailedJob, createFailedJob } from '../support/job-fixtures';
import { CoverageTracker, ensure, ensureEqual, eventually } from '../support/tracker';

export async function runJobContract(mode: CoreE2eMode): Promise<CoverageTracker> {
  const harness = await CoreE2eHarness.start(mode, 'job');
  const tracker = new CoverageTracker(mode, 'job-contract');

  try {
    const queue = harness.queue<{ value: number }>('mutations');
    const mutable = await queue.add('mutable', { value: 1 }, { durable: true });
    const json = tracker.call('Job', 'toJSON', () => mutable.toJSON());
    ensure(json.id === mutable.id && json.data.value === 1, 'toJSON did not preserve job data');
    const raw = tracker.call('Job', 'asJSON', () => mutable.asJSON());
    ensure(JSON.parse(raw.data).value === 1, 'asJSON did not serialize job data');
    const sandbox = tracker.call('Job', 'asJSONSandbox', () => mutable.asJSONSandbox());
    ensure(
      sandbox.id === mutable.id &&
        sandbox.name === 'mutable' &&
        sandbox.queueName === queue.name &&
        sandbox.prefix === 'bull' &&
        sandbox.data.value === 1,
      'asJSONSandbox did not preserve sandbox job shape'
    );
    const flowEntry = tracker.call('Job', 'toFlowEntry', () =>
      mutable.toFlowEntry({ id: 'parent-1', queue: 'bull:parent' })
    );
    ensure(
      flowEntry.jobId === mutable.id &&
        flowEntry.queueName === queue.name &&
        flowEntry.prefix === 'bull' &&
        JSON.parse(flowEntry.jobData.data).value === 1 &&
        flowEntry.parentKeyOpts?.id === 'parent-1',
      'Job.toFlowEntry did not preserve flow entry shape'
    );
    const bound = new harness.client.Job(queue, 'bound-add', { value: 77 }, { durable: true });
    const boundId = await tracker.invoke('Job', 'addJob', () => bound.addJob());
    ensure(boundId.length > 0 && bound.id === boundId, 'Job.addJob did not bind added id');
    ensure((await queue.getJob(boundId))?.data.value === 77, 'Job.addJob did not persist job');
    await bound.remove();
    const batchSibling = await queue.add('batch-sibling', { value: 99 }, { durable: true });
    tracker.call('Job', 'setBatch', () => mutable.setBatch([mutable, batchSibling]));
    const batch = tracker.call('Job', 'getBatch', () => mutable.getBatch());
    ensure(
      batch.length === 2 && batch[0]?.id === mutable.id && batch[1]?.id === batchSibling.id,
      'Job.setBatch/getBatch did not preserve batch jobs'
    );
    batch.pop();
    ensure(mutable.getBatch().length === 2, 'Job.getBatch did not return a defensive copy');
    await batchSibling.remove();
    await tracker.invoke('Job', 'updateData', () => mutable.updateData({ value: 2 }));
    await tracker.invoke('Job', 'updateProgress', () => mutable.updateProgress(40, 'phase one'));
    await tracker.invoke('Job', 'log', () => mutable.log('persisted job log'));
    ensure((await queue.getJobLogs(mutable.id)).count === 1, 'Job.log did not persist');
    await tracker.invoke('Job', 'clearLogs', () => mutable.clearLogs());
    ensure((await queue.getJobLogs(mutable.id)).count === 0, 'Job.clearLogs did not persist');
    ensure(
      await tracker.invoke('Job', 'isWaiting', () => mutable.isWaiting()),
      'job was not waiting'
    );
    await tracker.invoke('Job', 'changePriority', () => mutable.changePriority({ priority: 17 }));
    ensure((await queue.getJob(mutable.id))?.priority === 17, 'Job.changePriority did not persist');
    await mutable.changePriority({ priority: 0 });
    await tracker.invoke('Job', 'changeDelay', () => mutable.changeDelay(60_000));
    ensure(
      await tracker.invoke('Job', 'isDelayed', () => mutable.isDelayed()),
      'job was not delayed'
    );
    await tracker.invoke('Job', 'promote', () => mutable.promote());
    ensure(await mutable.isWaiting(), 'Job.promote did not restore waiting state');
    ensure(
      (await tracker.invoke('Job', 'getState', () => mutable.getState())) === 'waiting',
      'bad state'
    );
    await mutable.remove();

    const removable = await queue.add('remove', { value: 3 }, { durable: true });
    await tracker.invoke('Job', 'remove', () => removable.remove());
    ensure((await queue.getJobState(removable.id)) === 'unknown', 'Job.remove did not delete job');

    const failedQueue = harness.queue<{ value: number }>('failed-state');
    const failed = await createFailedJob(harness, failedQueue, { value: 4 });
    ensure(await tracker.invoke('Job', 'isFailed', () => failed.isFailed()), 'job was not failed');
    ensureEqual(
      await tracker.invoke('Job', 'getFailedChildrenValues', () =>
        failed.getFailedChildrenValues()
      ),
      {},
      'unexpected failed children'
    );
    ensureEqual(
      await tracker.invoke('Job', 'getIgnoredChildrenFailures', () =>
        failed.getIgnoredChildrenFailures()
      ),
      {},
      'unexpected ignored failures'
    );
    await tracker.invoke('Job', 'retry', () => failed.retry());
    ensure(await failed.isWaiting(), 'Job.retry did not restore waiting state');

    const discardQueue = harness.queue<{ value: number }>('discard');
    const discarded = await discardQueue.add('discard', { value: 5 }, { durable: true });
    tracker.call('Job', 'discard', () => discarded.discard());
    await eventually(
      () => discardQueue.getJobState(discarded.id),
      (state) => state === 'failed',
      'Job.discard did not move the job to failed'
    );

    const completedQueue = harness.queue<{ value: number }>('move-completed');
    const completed = await createFailedJob(harness, completedQueue, { value: 6 });
    const completedToken = await activateFailedJob(harness, completedQueue, completed.id);
    ensure(
      await tracker.invoke('Job', 'isActive', () => completed.isActive()),
      'job was not active'
    );
    const extended = await tracker.invoke('Job', 'extendLock', () =>
      completed.extendLock(completedToken, 45_000)
    );
    ensure(extended === 45_000, `Job.extendLock returned ${extended}`);
    const streamReceipt = await tracker.invoke('Job', 'stream', () =>
      completed.stream('contract-token', { event: 'token' })
    );
    ensure(streamReceipt.seq === 1, `Job.stream returned seq ${streamReceipt.seq}`);
    await tracker.invoke('Job', 'moveToCompleted', () =>
      completed.moveToCompleted({ answer: 42 }, completedToken)
    );
    const completion = await tracker.invoke('Job', 'waitUntilFinished', () =>
      completed.waitUntilFinished(new EventEmitter(), 5_000)
    );
    ensureEqual(completion, { answer: 42 }, 'waitUntilFinished result mismatch');
    ensure(
      await tracker.invoke('Job', 'isCompleted', () => completed.isCompleted()),
      'not completed'
    );

    const movedFailedQueue = harness.queue<{ value: number }>('move-failed');
    const movedFailed = await createFailedJob(harness, movedFailedQueue, { value: 7 });
    const failedToken = await activateFailedJob(harness, movedFailedQueue, movedFailed.id);
    await tracker.invoke('Job', 'moveToFailed', () =>
      movedFailed.moveToFailed(new Error('explicit transition'), failedToken)
    );
    ensure(await movedFailed.isFailed(), 'Job.moveToFailed did not fail job');

    const movedWaitQueue = harness.queue<{ value: number }>('move-wait');
    const movedWait = await createFailedJob(harness, movedWaitQueue, { value: 8 });
    ensure(
      await tracker.invoke('Job', 'moveToWait', () => movedWait.moveToWait()),
      'moveToWait false'
    );
    ensure(await movedWait.isWaiting(), 'Job.moveToWait did not restore waiting state');

    const movedDelayedQueue = harness.queue<{ value: number }>('move-delayed');
    const movedDelayed = await createFailedJob(harness, movedDelayedQueue, { value: 9 });
    const delayedToken = await activateFailedJob(harness, movedDelayedQueue, movedDelayed.id);
    await tracker.invoke('Job', 'moveToDelayed', () =>
      movedDelayed.moveToDelayed(Date.now() + 60_000, delayedToken)
    );
    ensure(await movedDelayed.isDelayed(), 'Job.moveToDelayed did not delay job');

    const waitingChildrenQueue = harness.queue<{ value: number }>('move-waiting-children');
    const waitingChildren = await createFailedJob(harness, waitingChildrenQueue, { value: 10 });
    const waitingToken = await activateFailedJob(harness, waitingChildrenQueue, waitingChildren.id);
    ensure(
      await tracker.invoke('Job', 'moveToWaitingChildren', () =>
        waitingChildren.moveToWaitingChildren(waitingToken)
      ),
      'moveToWaitingChildren returned false'
    );
    ensure(
      await tracker.invoke('Job', 'isWaitingChildren', () => waitingChildren.isWaitingChildren()),
      'job was not waiting-children'
    );

    const dependencyQueue = harness.queue<{ value: number }>('dependencies');
    const producer = harness.flow();
    const depFlow = await producer.add({
      name: 'parent',
      queueName: dependencyQueue.name,
      data: { value: 13 },
      opts: { priority: 20, durable: true },
      children: [
        {
          name: 'child-done',
          queueName: dependencyQueue.name,
          data: { value: 11 },
          opts: { durable: true },
        },
        {
          name: 'child-waiting',
          queueName: dependencyQueue.name,
          data: { value: 12 },
          opts: { durable: true },
        },
      ],
    });
    const childIds = (depFlow.children ?? []).map((child) => child.job.id);
    ensure(childIds.length === 2, 'dependency flow did not create two children');
    const childWorker = harness.worker<{ value: number }>(
      dependencyQueue.name,
      async () => undefined,
      { autorun: false, useLocks: true, lockDuration: 30_000 }
    );
    await childWorker.waitUntilReady();
    const pulledChild = await childWorker.getNextJob();
    ensure(
      pulledChild && childIds.includes(String(pulledChild.id)),
      'completed child was not pulled'
    );
    const doneChildId = String(pulledChild.id);
    const waitingChildId = childIds.find((id) => id !== doneChildId);
    ensure(waitingChildId, 'waiting child id missing');
    await dependencyQueue.moveJobToCompleted(doneChildId, { child: 'done' }, pulledChild.token);
    await childWorker.close();

    const parentJob = await dependencyQueue.getJob(depFlow.job.id);
    ensure(parentJob, 'dependency parent was not readable');
    const children = await tracker.invoke('Job', 'getChildrenValues', () =>
      parentJob.getChildrenValues<{ child: string }>()
    );
    ensure(
      children[`${dependencyQueue.name}:${doneChildId}`]?.child === 'done',
      'child result absent'
    );
    const dependencies = await tracker.invoke('Job', 'getDependencies', () =>
      parentJob.getDependencies({ processed: { count: 10 }, unprocessed: { count: 10 } })
    );
    ensure(dependencies.unprocessed.length === 1, 'unprocessed dependency absent');
    ensureEqual(
      await tracker.invoke('Job', 'getDependenciesCount', () => parentJob.getDependenciesCount()),
      { processed: 1, unprocessed: 1 },
      'dependency counts mismatch'
    );
    await tracker.invoke('Job', 'removeUnprocessedChildren', () =>
      parentJob.removeUnprocessedChildren()
    );
    ensure((await dependencyQueue.getJobState(waitingChildId)) === 'unknown', 'child remained');

    const detachQueue = harness.queue<{ value: number }>('detach-dependency');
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
    ensure(detachChildId, 'detach child was not created');
    const childJob = await detachQueue.getJob(detachChildId);
    ensure(childJob, 'child dependency was not readable');
    ensure(
      await tracker.invoke('Job', 'removeChildDependency', () => childJob.removeChildDependency()),
      'removeChildDependency returned false'
    );

    const dedupId = harness.unique('dedup-key');
    const dedup = await queue.add(
      'dedup',
      { value: 16 },
      { durable: true, deduplication: { id: dedupId } }
    );
    ensure(
      await tracker.invoke('Job', 'removeDeduplicationKey', () => dedup.removeDeduplicationKey()),
      'removeDeduplicationKey returned false'
    );
    ensure((await queue.getDeduplicationJobId(dedupId)) === null, 'deduplication key remained');
  } finally {
    await harness.close();
  }

  return tracker;
}
