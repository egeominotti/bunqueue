import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { WaiterManager } from '../src/domain/queue/waiterManager';

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) await cleanups.pop()!();
});

function createManager(): QueueManager {
  const qm = new QueueManager();
  cleanups.push(() => qm.shutdown());
  return qm;
}

describe('minWaitMs and minWaiting core engine invariants', () => {
  test('minWaitMs skips fresh jobs without poisoning markExhausted and wakes via nextRunAt', async () => {
    const qm = createManager();
    const job = await qm.push('age-q', { data: { n: 1 } });

    const early = await qm.pull('age-q', 0, undefined, undefined, { minWaitMs: 250 });
    expect(early).toBeNull();

    const fast = await qm.pull('age-q', 0);
    expect(fast?.id).toBe(job.id);

    const job2 = await qm.push('age-q', { data: { n: 2 } });
    const startedAt = performance.now();
    const matured = await qm.pull('age-q', 1500, undefined, undefined, { minWaitMs: 160 });
    const elapsed = performance.now() - startedAt;
    expect(matured?.id).toBe(job2.id);
    expect(elapsed).toBeGreaterThanOrEqual(130);
    expect(elapsed).toBeLessThan(900);
  });

  test('minWaitMs measures from runAt for delayed and promoted jobs', async () => {
    const qm = createManager();
    const t0 = performance.now();
    const delayed = await qm.push('delay-q', { data: { kind: 'delayed' }, delay: 120 });

    const pulled = await qm.pull('delay-q', 1500, undefined, undefined, { minWaitMs: 150 });
    expect(pulled?.id).toBe(delayed.id);
    expect(performance.now() - t0).toBeGreaterThanOrEqual(230);

    const toPromote = await qm.push('promo-q', { data: { kind: 'promo' }, delay: 10_000 });
    await Bun.sleep(160);
    await qm.promote(toPromote.id);
    expect(await qm.pull('promo-q', 0, undefined, undefined, { minWaitMs: 120 })).toBeNull();
    const afterAge = await qm.pull('promo-q', 1000, undefined, undefined, { minWaitMs: 120 });
    expect(afterAge?.id).toBe(toPromote.id);
  });

  test('WaiterManager wakes immediate waiter before deferred waiter even when deferred parked first', async () => {
    const qm = createManager();
    const order: string[] = [];

    const slowPromise = qm
      .pull('fair-q', 350, undefined, undefined, { minWaitMs: 500 })
      .then((job) => {
        order.push(`slow:${job ? 'got' : 'null'}`);
        return job;
      });
    await Bun.sleep(25);

    const fastStart = performance.now();
    const fastPromise = qm.pull('fair-q', 1500).then((job) => {
      order.push(`fast:${job ? 'got' : 'null'}`);
      return { job, elapsed: performance.now() - fastStart };
    });
    await Bun.sleep(25);

    const pushed = await qm.push('fair-q', { data: { v: 'first' } });
    const fastRes = await fastPromise;
    const slowRes = await slowPromise;

    expect(fastRes.job?.id).toBe(pushed.id);
    expect(fastRes.elapsed).toBeLessThan(200);
    expect(slowRes).toBeNull();
    expect(order[0]).toBe('fast:got');
  });

  test('minWaiting counts only ready non-expired jobs and combines with minWaitMs via AND', async () => {
    const qm = createManager();
    await qm.push('depth-q', { data: { n: 1 } });
    await qm.push('depth-q', { data: { n: 2 } });
    await qm.push('depth-q', { data: { n: 3 }, delay: 5000 });
    await qm.push('depth-q', { data: { n: 4 }, delay: 5000 });

    expect(await qm.pull('depth-q', 0, undefined, undefined, { minWaiting: 3 })).toBeNull();
    expect(await qm.pullBatch('depth-q', 2, 0, undefined, undefined, { minWaiting: 3 })).toEqual(
      []
    );

    await qm.push('depth-q', { data: { n: 5 } });
    expect(
      await qm.pullBatch('depth-q', 2, 0, undefined, undefined, { minWaiting: 3, minWaitMs: 250 })
    ).toEqual([]);

    await Bun.sleep(150);
    const batch = await qm.pullBatch('depth-q', 2, 0, undefined, undefined, {
      minWaiting: 3,
      minWaitMs: 120,
    });
    expect(batch.length).toBe(2);
    expect(await qm.pull('depth-q', 0, undefined, undefined, { minWaiting: 3 })).toBeNull();
  });

  test('FIFO group queue preserves per-group head ordering under minWaitMs', async () => {
    const qm = createManager();
    const oldB = await qm.push('grp-q', { data: { g: 'B', n: 1 }, groupId: 'B' });
    await Bun.sleep(160);
    await qm.push('grp-q', { data: { g: 'A', n: 1 }, groupId: 'A', priority: 0 });
    await qm.push('grp-q', { data: { g: 'A', n: 2 }, groupId: 'A', priority: 1 });

    const claimed = await qm.pull('grp-q', 0, undefined, { concurrency: 2 }, { minWaitMs: 120 });
    expect(claimed?.id).toBe(oldB.id);
    expect(await qm.pull('grp-q', 0, undefined, { concurrency: 2 }, { minWaitMs: 120 })).toBeNull();
    const fastA = await qm.pull('grp-q', 0, undefined, { concurrency: 2 });
    expect(fastA?.data).toEqual({ g: 'A', n: 1 });
  });

  test('WaiterManager sinceEpoch prevents one deferred waiter from stealing another wakeup (TLC counterexample)', async () => {
    const wm = new WaiterManager();
    const epochBeforePush = wm.getNotifyEpoch();
    wm.notify('race-q');
    const epochAfterPush = wm.getNotifyEpoch();

    const waiterB = wm.waitForJob('race-q', 400, undefined, true, epochAfterPush);
    const t0 = performance.now();
    await wm.waitForJob('race-q', 400, undefined, true, epochBeforePush);
    expect(performance.now() - t0).toBeLessThan(100);
    wm.clear();
    await waiterB;
  });
});
