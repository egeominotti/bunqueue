/**
 * Wave 2 pure stability regressions — cleanup, leaks, defensive limits, and TTLMap.
 * Covers W2-08, W2-09, W2-10, W2-11, W2-13, W2-14.
 */

import { describe, test, expect, afterEach, setSystemTime } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { recoverOrphanedProcessingEntries } from '../src/application/orphanRecovery';
import { RateLimiter } from '../src/domain/types/queue';
import { TTLMap } from '../src/shared/ttlMap';
import { shardIndex } from '../src/shared/hash';
import type { BackgroundContext } from '../src/application/types';
import type { JobId } from '../src/domain/types/job';

type InternalQm = {
  contextFactory: {
    getBackgroundContext(): BackgroundContext;
  };
  customIdMap: { has(k: string): boolean; size: number };
  dependencyResults: { has(id: JobId): boolean; hasConsumers(id: JobId): boolean };
};

function internals(qm: QueueManager): InternalQm {
  return qm as unknown as InternalQm;
}

describe('Wave 2 Stability: Cleanup, leaks, clock-safety, and TTLMap', () => {
  const managers: QueueManager[] = [];
  const ttlMaps: TTLMap<string, unknown>[] = [];

  function createQm(): QueueManager {
    const qm = new QueueManager();
    managers.push(qm);
    return qm;
  }

  afterEach(() => {
    setSystemTime();
    while (ttlMaps.length > 0) ttlMaps.pop()?.stop();
    while (managers.length > 0) managers.pop()?.shutdown();
  });

  test('W2-08: cleanQueue waiting is not starved by orphaned temporalIndex entries', async () => {
    const qm = createQm();
    const queue = 'clean-starve-q';

    // Push 5 jobs and pull+ack them so they leave orphaned temporalIndex entries.
    for (let i = 0; i < 5; i++) {
      await qm.push(queue, { data: { old: i } });
      const pulled = await qm.pull(queue, 0);
      await qm.ack(pulled!.id);
    }

    // Push 3 new waiting jobs and wait past graceMs=10
    const liveIds: JobId[] = [];
    for (let i = 0; i < 3; i++) {
      const j = await qm.push(queue, { data: { live: i } });
      liveIds.push(j.id);
    }
    await Bun.sleep(20);

    // Cleaning with limit=3 must prune dead temporalIndex entries and remove all 3 live waiting jobs.
    const removed = qm.clean(queue, 10, 'waiting', 3);
    expect(removed.sort()).toEqual(liveIds.sort());
    expect(qm.count(queue)).toBe(0);
  });

  test('W2-09: drain, clean, TTL expiry and cancel release uniqueKey, customIdMap and dependencyResults', async () => {
    const qm = createQm();
    const internal = internals(qm);

    // (a) drainQueue releases uniqueKey & customIdMap
    const jDrain = await qm.push('drain-q', {
      data: { n: 1 },
      uniqueKey: 'uk-drain',
      customId: 'cid-drain',
    });
    expect(qm.drain('drain-q')).toBe(1);
    expect(internal.customIdMap.has('cid-drain')).toBe(false);
    const jDrain2 = await qm.push('drain-q', { data: { n: 2 }, uniqueKey: 'uk-drain' });
    expect(jDrain2.id).not.toBe(jDrain.id);

    // (b) cleanWaitingLike releases uniqueKey & customIdMap
    const jClean = await qm.push('clean-uk-q', {
      data: { n: 1 },
      uniqueKey: 'uk-clean',
      customId: 'cid-clean',
    });
    await Bun.sleep(15);
    expect(qm.clean('clean-uk-q', 5, 'waiting', 10)).toEqual([jClean.id]);
    expect(internal.customIdMap.has('cid-clean')).toBe(false);
    const jClean2 = await qm.push('clean-uk-q', { data: { n: 2 }, uniqueKey: 'uk-clean' });
    expect(jClean2.id).not.toBe(jClean.id);

    // (c) TTL expiry in pull releases uniqueKey, customIdMap, and dependencyResults consumer pin
    const parent = await qm.push('ttl-q', { data: { role: 'p' } });
    const pulledP = await qm.pull('ttl-q', 0);
    await qm.ack(pulledP!.id, { payload: 'big-result' });
    const jTtl = await qm.push('ttl-q', {
      data: { role: 'c' },
      dependsOn: [parent.id],
      ttl: 20,
      uniqueKey: 'uk-ttl',
      customId: 'cid-ttl',
    });
    expect(internal.dependencyResults.has(parent.id)).toBe(true);
    expect(internal.dependencyResults.hasConsumers(parent.id)).toBe(true);
    await Bun.sleep(40);
    expect(await qm.pull('ttl-q', 0)).toBeNull();
    expect(internal.customIdMap.has('cid-ttl')).toBe(false);
    expect(internal.dependencyResults.has(parent.id)).toBe(false);
    expect(internal.dependencyResults.hasConsumers(parent.id)).toBe(false);
    const jTtl2 = await qm.push('ttl-q', { data: { role: 'c2' }, uniqueKey: 'uk-ttl' });
    expect(jTtl2.id).not.toBe(jTtl.id);

    // (d) cancelJob releases customIdMap
    const jCancel = await qm.push('cancel-cid-q', { data: { n: 1 }, customId: 'cid-cancel' });
    expect(await qm.cancel(jCancel.id)).toBe(true);
    expect(internal.customIdMap.has('cid-cancel')).toBe(false);
  });

  test('W2-10: obliterate clears WaiterManager queue state and prevents unbounded Map growth', async () => {
    const qm = createQm();
    const bgCtx = internals(qm).contextFactory.getBackgroundContext();

    for (let i = 0; i < 50; i++) {
      const q = `ephemeral-waiter-q-${i}`;
      await qm.push(q, { data: { i } });
      qm.obliterate(q);
    }

    let waiterQueueEntries = 0;
    for (const shard of bgCtx.shards) {
      const wm = (shard as unknown as { waiterManager: { queues: Map<string, unknown> } })
        .waiterManager;
      waiterQueueEntries += wm.queues.size;
    }
    expect(waiterQueueEntries).toBe(0);

    // Active shard waiter on an obliterated queue must resolve and be removed from the map
    const target = 'oblit-active-waiter';
    const targetShard = bgCtx.shards[shardIndex(target)];
    const start = Date.now();
    const waitPromise = targetShard.waitForJob(target, 2000);
    await Bun.sleep(40);
    qm.obliterate(target);
    await waitPromise;
    expect(Date.now() - start).toBeLessThan(800);
    expect(
      (targetShard as unknown as { waiterManager: { queues: Map<string, unknown> } }).waiterManager
        .queues.size
    ).toBe(0);
  });

  test('W2-11: RateLimiter.refill handles backward clock jumps without negative token debt', () => {
    const t0 = 1_750_000_000_000;
    setSystemTime(new Date(t0));
    const limiter = new RateLimiter(5, 5);
    expect(limiter.tryAcquire()).toBe(true); // 4 tokens left

    // Clock jumps backward by 60 seconds (NTP step)
    setSystemTime(new Date(t0 - 60_000));
    expect(limiter.getTokens()).toBeGreaterThanOrEqual(4);
    expect(limiter.tryAcquire()).toBe(true);
    expect(limiter.getTtl()).toBe(0);
  });

  test('W2-13: orphanRecovery recovers force-released jobs whose startedAt was reset to 0', async () => {
    const qm = createQm();
    const queue = 'orphan-zero-q';
    const job = await qm.push(queue, { data: { n: 1 }, maxAttempts: 3, backoff: 0 });
    const pulled = await qm.pull(queue, 0);
    expect(pulled?.id).toBe(job.id);

    // Mirrors forceReleaseClientJobs: resets startedAt = 0 and lastHeartbeat = 0.
    pulled!.startedAt = 0;
    pulled!.lastHeartbeat = 0;

    const bgCtx = internals(qm).contextFactory.getBackgroundContext();
    await recoverOrphanedProcessingEntries(bgCtx, Date.now());

    // Job must be recovered back to queue, not stuck in processing forever.
    const shard = bgCtx.shards[shardIndex(queue)];
    expect(shard.getQueue(queue).has(job.id)).toBe(true);
    expect(qm.getStats().active).toBe(0);
  });

  test('W2-14: TTLMap.has handles stored undefined values and compacts stale heap entries during churn', () => {
    const map = new TTLMap<string, unknown>(60_000, 60_000);
    ttlMaps.push(map);

    // Storing undefined as a legitimate value
    map.set('undef-key', undefined);
    expect(map.has('undef-key')).toBe(true);

    // Overwriting/deleting the same keys in a tight loop before the 60s cleanup timer fires
    for (let i = 0; i < 2000; i++) {
      map.set('hot-key', i);
    }
    expect(map.size).toBe(2);
    expect(map.heapSize).toBeLessThan(250);
  });
});
