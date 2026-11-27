/**
 * Wave 2 pure stability regressions — waiter wake notifications and CronScheduler safety.
 * Covers W2-04, W2-05, W2-06.
 */

import { describe, test, expect, afterEach } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { handleStalledJob } from '../src/application/stallDetection';
import {
  checkExpiredLocks,
  releaseClientJobs,
  registerClientJob,
} from '../src/application/lockManager';
import { StallAction } from '../src/domain/types/stall';
import { CronScheduler } from '../src/infrastructure/scheduler/cronScheduler';
import type { BackgroundContext, LockContext } from '../src/application/types';
import type { CronJob } from '../src/domain/types/cron';

type InternalQm = {
  contextFactory: {
    getBackgroundContext(): BackgroundContext;
    getLockContext(): LockContext;
  };
};

function internals(qm: QueueManager): InternalQm {
  return qm as unknown as InternalQm;
}

function makeCron(overrides: Partial<CronJob> & { name: string }): CronJob {
  return {
    queue: 'q',
    data: {},
    schedule: null,
    repeatEvery: 60_000,
    priority: 0,
    timezone: null,
    nextRun: Date.now() - 100,
    executions: 0,
    maxLimit: null,
    skipMissedOnRestart: false,
    ...overrides,
  } as CronJob;
}

describe('Wave 2 Stability: Missing wakes and CronScheduler safety', () => {
  const managers: QueueManager[] = [];
  const schedulers: CronScheduler[] = [];

  function createQm(): QueueManager {
    const qm = new QueueManager();
    managers.push(qm);
    return qm;
  }

  function createScheduler(): CronScheduler {
    const s = new CronScheduler();
    schedulers.push(s);
    return s;
  }

  afterEach(() => {
    while (schedulers.length > 0) schedulers.pop()?.stop();
    while (managers.length > 0) managers.pop()?.shutdown();
  });

  test('W2-04a: stallDetection wakes waiting puller on retry and DLQ concurrency release', async () => {
    const qm = createQm();

    // Case 1: retryStalliedJob (backoff 0) wakes blocked puller immediately
    const qRetry = 'stall-wake-retry';
    const j1 = await qm.push(qRetry, { data: { n: 1 }, maxAttempts: 3, backoff: 0 });
    const p1 = await qm.pull(qRetry, 0);
    expect(p1?.id).toBe(j1.id);

    const startRetry = Date.now();
    const pullRetry = qm.pull(qRetry, 2000);
    await Bun.sleep(40);
    expect(
      await handleStalledJob(
        p1!,
        StallAction.Retry,
        internals(qm).contextFactory.getBackgroundContext()
      )
    ).toBe(true);
    const pulledRetry = await pullRetry;
    expect(pulledRetry?.id).toBe(j1.id);
    expect(Date.now() - startRetry).toBeLessThan(800);

    // Case 2: moveStalliedJobToDlq frees concurrency=1 slot and wakes puller waiting for job 2
    const qDlq = 'stall-wake-dlq';
    qm.setConcurrency(qDlq, 1);
    const a = await qm.push(qDlq, { data: { n: 'a' }, maxAttempts: 1 });
    const b = await qm.push(qDlq, { data: { n: 'b' }, maxAttempts: 1 });
    const pulledA = await qm.pull(qDlq, 0);
    expect(pulledA?.id).toBe(a.id);

    const startDlq = Date.now();
    const pullB = qm.pull(qDlq, 2000);
    await Bun.sleep(40);
    expect(
      await handleStalledJob(
        pulledA!,
        StallAction.MoveToDlq,
        internals(qm).contextFactory.getBackgroundContext()
      )
    ).toBe(true);
    const pulledB = await pullB;
    expect(pulledB?.id).toBe(b.id);
    expect(Date.now() - startDlq).toBeLessThan(800);
  });

  test('W2-04b: lockManager DLQ bound expiry wakes waiting puller when concurrency slot frees', async () => {
    const qm = createQm();
    const queue = 'lock-wake-dlq';
    qm.setConcurrency(queue, 1);

    const a = await qm.push(queue, { data: { n: 'a' }, maxAttempts: 1 });
    const b = await qm.push(queue, { data: { n: 'b' }, maxAttempts: 1 });
    const { job: pulledA } = await qm.pullWithLock(queue, 'w1', 0, 50);
    expect(pulledA?.id).toBe(a.id);

    const start = Date.now();
    const pullB = qm.pull(queue, 2000);
    await Bun.sleep(80);
    await checkExpiredLocks(internals(qm).contextFactory.getLockContext());
    const pulledB = await pullB;

    expect(pulledB?.id).toBe(b.id);
    expect(Date.now() - start).toBeLessThan(800);
  });

  test('W2-04c: clientTracking releaseClientJobs wakes waiting puller immediately', async () => {
    const qm = createQm();
    const queue = 'client-release-wake';

    const j = await qm.push(queue, { data: { n: 1 } });
    const pulled = await qm.pull(queue, 0);
    expect(pulled?.id).toBe(j.id);
    const lockCtx = internals(qm).contextFactory.getLockContext();
    registerClientJob('client-1', j.id, lockCtx);

    const start = Date.now();
    const pullNext = qm.pull(queue, 2000);
    await Bun.sleep(40);
    expect(await releaseClientJobs('client-1', lockCtx)).toBe(1);
    const rePulled = await pullNext;

    expect(rePulled?.id).toBe(j.id);
    expect(Date.now() - start).toBeLessThan(800);
  });

  test('W2-04d: dlqRetry wakes waiting puller immediately', async () => {
    const qm = createQm();
    const queue = 'dlq-retry-wake';

    const j = await qm.push(queue, { data: { n: 1 }, maxAttempts: 1 });
    const pulled = await qm.pull(queue, 0);
    expect(pulled?.id).toBe(j.id);
    await qm.fail(j.id, 'boom');
    expect(qm.getDlqCount(queue)).toBe(1);

    const start = Date.now();
    const pullNext = qm.pull(queue, 2000);
    await Bun.sleep(40);
    expect(qm.retryDlq(queue, j.id)).toBe(1);
    const retried = await pullNext;

    expect(retried?.id).toBe(j.id);
    expect(Date.now() - start).toBeLessThan(800);
  });

  test('W2-05: CronScheduler serializes concurrent tick() and avoids stale lastFiredAt poisoning after remove+add', async () => {
    const scheduler = createScheduler();
    let inFlight = 0;
    let maxConcurrency = 0;
    let releaseFirstPush!: () => void;
    const firstPushStarted = new Promise<void>((resolve) => {
      scheduler.setPushCallback(async (queue) => {
        inFlight++;
        maxConcurrency = Math.max(maxConcurrency, inFlight);
        if (queue === 'q1') {
          resolve();
          await new Promise<void>((r) => {
            releaseFirstPush = r;
          });
        }
        inFlight--;
      });
    });

    const now = Date.now();
    scheduler.load([
      makeCron({ name: 'cron-a', queue: 'q1', repeatEvery: 5000, nextRun: now - 200 }),
      makeCron({ name: 'cron-b', queue: 'q2', repeatEvery: 5000, nextRun: now - 100 }),
    ]);

    const runTick = () => (scheduler as unknown as { tick(): Promise<void> }).tick();

    const tick1 = runTick();
    await firstPushStarted;

    // Concurrent tick #2 must NOT execute cron-b in parallel with tick #1
    const tick2 = runTick();
    await Bun.sleep(20);
    expect(maxConcurrency).toBe(1);

    // While cron-a's pushJob is still in flight, remove cron-a
    expect(scheduler.remove('cron-a')).toBe(true);
    releaseFirstPush();
    await Promise.all([tick1, tick2]);

    // Re-add cron-a with immediately: true. Stale lastFiredAt from removed generation must NOT skip it!
    const pushedAgain: string[] = [];
    scheduler.setPushCallback(async (queue) => {
      pushedAgain.push(queue);
    });
    scheduler.add({
      name: 'cron-a',
      queue: 'q-new',
      data: {},
      repeatEvery: 60_000,
      immediately: true,
    });
    await runTick();
    expect(pushedAgain).toEqual(['q-new']);
  });

  test('W2-06: persistCron failure backs off even with mixed pass outcomes, and exhausted nextRun <= 0 stays out of heap', async () => {
    // Part A: persistCron failure keeps backoff even when a later cron succeeds in the same tick
    const spinScheduler = createScheduler();
    let failingPersistCalls = 0;
    let succeedingPersistCalls = 0;
    spinScheduler.setPushCallback(async () => {});
    spinScheduler.setPersistCallback((name) => {
      if (name === 'failing-persist') {
        failingPersistCalls++;
        throw new Error('SQLITE_FULL');
      }
      succeedingPersistCalls++;
    });
    const now = Date.now();
    spinScheduler.load([
      makeCron({ name: 'failing-persist', nextRun: now - 200 }),
      makeCron({ name: 'succeeding-persist', nextRun: now - 100 }),
    ]);
    spinScheduler.start();
    await Bun.sleep(150);
    spinScheduler.stop();
    // Backoff (1000ms) must survive the succeeding sibling in the same pass: only 1 attempt in 150ms.
    expect(failingPersistCalls).toBe(1);
    expect(succeedingPersistCalls).toBe(1);

    // Part B: non-positive nextRun (0 = no future occurrences) must not spin on next tick
    const exhaustedScheduler = createScheduler();
    let pushes = 0;
    exhaustedScheduler.setPushCallback(async () => {
      pushes++;
    });
    exhaustedScheduler.load([
      makeCron({
        name: 'feb-30-exhausted',
        schedule: '* * * * *',
        repeatEvery: null,
        nextRun: Date.now() - 100,
      }),
    ]);
    (exhaustedScheduler.get('feb-30-exhausted') as { schedule: string }).schedule = '0 0 30 2 *';
    const runTick = () => (exhaustedScheduler as unknown as { tick(): Promise<void> }).tick();
    await runTick();
    await runTick();
    expect(pushes).toBe(1);
    expect((exhaustedScheduler as unknown as { cronHeap: { size: number } }).cronHeap.size).toBe(0);

    // Part C: restart load() with persisted nextRun: 0 must not overwrite nextRun or enter cronHeap
    const restartScheduler = createScheduler();
    let restartPersists = 0;
    let restartPushes = 0;
    restartScheduler.setPersistCallback(() => {
      restartPersists++;
    });
    restartScheduler.setPushCallback(async () => {
      restartPushes++;
    });
    restartScheduler.load([
      makeCron({ name: 'exhausted-no-skip', nextRun: 0, skipMissedOnRestart: false }),
      makeCron({ name: 'exhausted-skip', nextRun: 0, skipMissedOnRestart: true }),
    ]);
    await (restartScheduler as unknown as { tick(): Promise<void> }).tick();
    expect(restartPersists).toBe(0);
    expect(restartPushes).toBe(0);
    expect((restartScheduler as unknown as { cronHeap: { size: number } }).cronHeap.size).toBe(0);
    expect(restartScheduler.get('exhausted-skip')?.nextRun).toBe(0);
  });
});
