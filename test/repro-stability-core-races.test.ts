/**
 * Wave 2 pure stability regressions — core queue races, counters, and timeout ACK guards.
 * Covers W2-01, W2-02, W2-03, W2-07, W2-15.
 */

import { describe, test, expect, afterEach } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { cleanup } from '../src/application/cleanupTasks';
import { checkJobTimeouts } from '../src/application/backgroundTasks';
import {
  moveActiveToWait,
  moveToWaitingChildren,
} from '../src/application/operations/jobStateTransitions';
import { discardJob, moveJobToDelayed } from '../src/application/operations/jobMoveOperations';
import type { BackgroundContext } from '../src/application/types';
import type { JobManagementContext } from '../src/application/operations/jobManagement';
import type { JobId } from '../src/domain/types/job';
import type { JobLocation } from '../src/domain/types/queue';
import { processingShardIndex, shardIndex } from '../src/shared/hash';

type InternalQm = {
  contextFactory: {
    getBackgroundContext(): BackgroundContext;
    getJobMgmtContext(): JobManagementContext;
  };
  jobIndex: Map<JobId, JobLocation>;
  shardLocks: Array<{ acquireWrite(): Promise<{ release(): void }> }>;
};

function internals(qm: QueueManager): InternalQm {
  return qm as unknown as InternalQm;
}

describe('Wave 2 Stability: Core races, counters, and timeout ACK', () => {
  const managers: QueueManager[] = [];

  function createQm(): QueueManager {
    const qm = new QueueManager();
    managers.push(qm);
    return qm;
  }

  afterEach(() => {
    while (managers.length > 0) {
      managers.pop()?.shutdown();
    }
  });

  test('W2-01: cleanOrphanedJobIndex preserves waitingDeps, waitingChildren and concurrently pulled jobs', async () => {
    const qm = createQm();
    const internal = internals(qm);
    const bgCtx = internal.contextFactory.getBackgroundContext();

    // 1. Job parked in waitingDeps (depends on an unfinished parent)
    const depParent = await qm.push('dep-q', { data: { role: 'parent' } });
    const waitingDep = await qm.push('dep-q', {
      data: { role: 'child' },
      dependsOn: [depParent.id],
    });

    // 2. Job parked in waitingChildren (moved from active)
    const flowParent = await qm.push('wc-q', { data: { role: 'flow-parent' } });
    const pulledParent = await qm.pull('wc-q', 0);
    expect(pulledParent?.id).toBe(flowParent.id);
    expect(
      await moveToWaitingChildren(flowParent.id, internal.contextFactory.getJobMgmtContext())
    ).toBe(true);

    // 3. Job in queue that transitions to processing while cleanup waits for its shard lock
    const raceJob = await qm.push('race-q', { data: { role: 'racer' } });

    // Seed >100,000 completed entries in jobIndex so cleanOrphanedJobIndex runs.
    for (let i = 0; i < 100_005; i++) {
      internal.jobIndex.set(`dummy-completed-${i}` as JobId, {
        type: 'completed',
        queueName: 'dummy-q',
      });
    }

    // Hold race-q's shard lock so cleanup Phase 1 snapshots raceJob as 'queue',
    // then transition raceJob to 'processing' before Phase 3 inspects it.
    const raceShardIdx = shardIndex('race-q');
    const lockGuard = await internal.shardLocks[raceShardIdx].acquireWrite();
    const cleanupPromise = cleanup(bgCtx);
    await Bun.sleep(20);
    // Simulate concurrent pull transitioning raceJob out of queue into processing
    const raceShard = bgCtx.shards[raceShardIdx];
    const removed = raceShard.getQueue('race-q').remove(raceJob.id);
    expect(removed).not.toBeNull();
    raceShard.decrementQueued(raceJob.id);
    const procIdx = processingShardIndex(raceJob.id);
    bgCtx.processingShards[procIdx].set(raceJob.id, removed!);
    internal.jobIndex.set(raceJob.id, {
      type: 'processing',
      shardIdx: procIdx,
      queueName: 'race-q',
    });
    lockGuard.release();

    await cleanupPromise;

    // None of the three live jobs may have been deleted from jobIndex!
    expect(internal.jobIndex.get(waitingDep.id)).toEqual({
      type: 'queue',
      shardIdx: shardIndex('dep-q'),
      queueName: 'dep-q',
    });
    expect(internal.jobIndex.get(flowParent.id)).toEqual({
      type: 'queue',
      shardIdx: shardIndex('wc-q'),
      queueName: 'wc-q',
    });
    expect(internal.jobIndex.get(raceJob.id)?.type).toBe('processing');
  });

  test('W2-02: obliterate racing with active move/discard never resurrects jobs', async () => {
    const cases: Array<{
      name: string;
      run: (id: JobId, ctx: JobManagementContext) => Promise<boolean>;
    }> = [
      { name: 'moveJobToDelayed', run: (id, ctx) => moveJobToDelayed(id, 5000, ctx) },
      { name: 'moveActiveToWait', run: (id, ctx) => moveActiveToWait(id, ctx) },
      { name: 'moveToWaitingChildren', run: (id, ctx) => moveToWaitingChildren(id, ctx) },
      { name: 'discardJob-active', run: (id, ctx) => discardJob(id, ctx) },
    ];

    for (const c of cases) {
      const qm = createQm();
      const queue = `oblit-${c.name}`;
      const job = await qm.push(queue, { data: { case: c.name } });
      const pulled = await qm.pull(queue, 0);
      expect(pulled?.id).toBe(job.id);

      const internal = internals(qm);
      const sIdx = shardIndex(queue);
      // Hold shard lock while the active transition claims from processingShards
      // and then waits to acquire shardLocks[sIdx].
      const lockGuard = await internal.shardLocks[sIdx].acquireWrite();
      const opPromise = c.run(job.id, internal.contextFactory.getJobMgmtContext());
      await Bun.sleep(15);
      // Obliterate runs while opPromise is waiting between processingLock and shardLock.
      qm.obliterate(queue);
      lockGuard.release();

      const moved = await opPromise;
      expect(moved).toBe(false);
      expect(internal.jobIndex.has(job.id)).toBe(false);
      expect(qm.getStats().waiting).toBe(0);
      expect(qm.getStats().delayed).toBe(0);
      expect(qm.getDlqCount(queue)).toBe(0);
      const targetShard = internal.contextFactory.getBackgroundContext().shards[sIdx];
      expect(targetShard.queues.has(queue)).toBe(false);
      expect(targetShard.waitingChildren.has(job.id)).toBe(false);
      expect(
        (targetShard as unknown as { waiterManager: { queues: Map<string, unknown> } })
          .waiterManager.queues.size
      ).toBe(0);
    }
  });

  test('W2-03: changeWaitingDelay updates delayed counters and wakes waiting pullers', async () => {
    const qm = createQm();
    const queue = 'change-delay-q';
    const shard = internals(qm).contextFactory.getBackgroundContext().shards[shardIndex(queue)];

    // 1. Waiting job -> delayed job must increment shard delayed tracking
    const job = await qm.push(queue, { data: { step: 1 } });
    expect(shard.getStats().delayedJobs).toBe(0);
    expect(qm.getStats().waiting).toBe(1);

    expect(await qm.changeDelay(job.id, 60_000)).toBe(true);
    expect(shard.getStats().delayedJobs).toBe(1);
    expect(qm.getStats().delayed).toBe(1);
    expect(qm.getStats().waiting).toBe(0);

    // 2. Start a long-polling puller; then set delay to 0.
    // Must update delayed tracking back to 0 AND wake the puller immediately.
    const started = Date.now();
    const pullPromise = qm.pull(queue, 2000);
    await Bun.sleep(40);
    expect(await qm.changeDelay(job.id, 0)).toBe(true);
    const pulled = await pullPromise;
    const elapsed = Date.now() - started;

    expect(pulled?.id).toBe(job.id);
    expect(elapsed).toBeLessThan(800);
    expect(shard.getStats().delayedJobs).toBe(0);
  });

  test('W2-07: failJob with zero backoff does not inflate shard delayed tracking', async () => {
    const qm = createQm();
    const queue = 'zero-backoff-q';
    const shard = internals(qm).contextFactory.getBackgroundContext().shards[shardIndex(queue)];

    const job = await qm.push(queue, { data: { x: 1 }, maxAttempts: 3, backoff: 0 });
    const pulled = await qm.pull(queue, 0);
    expect(pulled?.id).toBe(job.id);

    await qm.fail(job.id, 'transient');

    expect(shard.getStats().delayedJobs).toBe(0);
    expect(qm.getMemoryStats().delayedHeapTotal).toBe(0);
    expect(qm.getStats().waiting).toBe(1);
  });

  test('W2-15: tokenless late ACK after timeout does not phantom-complete retrying job', async () => {
    const qm = createQm();
    const queue = 'tokenless-timeout-q';

    const pushed = await qm.push(queue, {
      data: { v: 1 },
      timeout: 40,
      maxAttempts: 2,
      backoff: 5000,
    });
    // Pull WITHOUT lock token
    const pulled = await qm.pull(queue, 0);
    expect(pulled?.id).toBe(pushed.id);

    await Bun.sleep(80);
    await checkJobTimeouts(internals(qm).contextFactory.getBackgroundContext());
    expect(await qm.getJobState(pushed.id)).toBe('delayed');

    // Late tokenless ACK from timed-out worker must be ignored, NOT complete the retrying job.
    const outcome = await qm.ack(pushed.id, { stale: true });
    expect(outcome).toEqual({ applied: false, reason: 'already-finalized' });
    expect(await qm.getJobState(pushed.id)).toBe('delayed');
  });
});
