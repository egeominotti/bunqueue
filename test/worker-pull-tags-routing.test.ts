import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import {
  assertPullFilterOptions,
  hasPullFilter,
  jobMatchesPullTags,
  normalizePullFilter,
  validatePullFilterOptions,
} from '../src/domain/types/pullFilter';

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) fn();
  }
});

describe('stateless capability/tag routing on PULL/PULLB (core engine)', () => {
  test('validates tags bounds, deduplicates, and normalizes empty arrays to undefined', () => {
    expect(validatePullFilterOptions({ tags: ['gpu:h100', 'region:eu'] })).toBeNull();
    expect(validatePullFilterOptions({ tags: [] })).toBeNull();
    expect(validatePullFilterOptions({ tags: 'gpu:h100' })).toMatch(/tags/i);
    expect(validatePullFilterOptions({ tags: [''] })).toMatch(/tags/i);
    expect(validatePullFilterOptions({ tags: [123] })).toMatch(/tags/i);
    expect(validatePullFilterOptions({ tags: ['bad\0tag'] })).toMatch(/tags/i);
    expect(validatePullFilterOptions({ tags: ['x'.repeat(257)] })).toMatch(/tags/i);
    expect(
      validatePullFilterOptions({
        tags: Array.from({ length: 65 }, (_, i) => `t:${i}`),
      })
    ).toMatch(/tags/i);

    expect(() => assertPullFilterOptions({ tags: 'not-an-array' as unknown as string[] })).toThrow(
      TypeError
    );
    expect(() => assertPullFilterOptions({ tags: [''] })).toThrow(RangeError);

    expect(normalizePullFilter({ tags: [] })).toBeUndefined();
    expect(hasPullFilter({ tags: [] })).toBe(false);
    expect(hasPullFilter({ tags: ['gpu:h100'] })).toBe(true);
    expect(normalizePullFilter({ tags: ['gpu:h100', 'region:eu', 'gpu:h100'] })).toEqual({
      tags: ['gpu:h100', 'region:eu'],
    });
  });

  test('routes heterogeneous capability workers via ALL (@>) containment while unfiltered workers catch all', async () => {
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());

    const jH100Eu = await qm.push('llm', {
      name: 'infer',
      data: { id: 'h100-eu' },
      tags: ['gpu:h100', 'region:eu', 'model:llama3'],
    });
    const jA100Eu = await qm.push('llm', {
      name: 'infer',
      data: { id: 'a100-eu' },
      tags: ['gpu:a100', 'region:eu'],
    });
    const jUntagged = await qm.push('llm', {
      name: 'infer',
      data: { id: 'plain' },
    });

    // H100+EU worker claims only jH100Eu; second immediate pull returns null without exhausting queue
    const p1 = await qm.pull('llm', 0, undefined, undefined, { tags: ['gpu:h100', 'region:eu'] });
    expect(p1?.id).toBe(jH100Eu.id);
    const p2 = await qm.pull('llm', 0, undefined, undefined, { tags: ['gpu:h100', 'region:eu'] });
    expect(p2).toBeNull();

    // A100 worker still claims jA100Eu even after H100 worker returned null (markExhausted guarded)
    const p3 = await qm.pull('llm', 0, undefined, undefined, { tags: ['gpu:a100'] });
    expect(p3?.id).toBe(jA100Eu.id);

    // Unfiltered worker claims remaining untagged job
    const p4 = await qm.pull('llm', 0);
    expect(p4?.id).toBe(jUntagged.id);
  });

  test('composes tags with minWaiting, minWaitMs, and weighted rate limits via AND', async () => {
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());

    // Push 3 US jobs and 1 EU job: EU worker with minWaiting: 2 must NOT activate on US backlog
    await qm.push('q-compose', { name: 'us1', data: {}, tags: ['region:us'] });
    await qm.push('q-compose', { name: 'us2', data: {}, tags: ['region:us'] });
    await qm.push('q-compose', { name: 'us3', data: {}, tags: ['region:us'] });
    const eu1 = await qm.push('q-compose', {
      name: 'eu1',
      data: {},
      tags: ['region:eu'],
      weight: 600,
    });

    expect(
      await qm.pull('q-compose', 0, undefined, undefined, {
        tags: ['region:eu'],
        minWaiting: 2,
      })
    ).toBeNull();

    // Add 2nd EU job -> now 2 ready EU jobs exist, minWaiting: 2 satisfied!
    const eu2 = await qm.push('q-compose', {
      name: 'eu2',
      data: {},
      tags: ['region:eu'],
      weight: 600,
    });
    qm.setRateLimit('q-compose', 1000, 60_000);
    const batch = await qm.pullBatch('q-compose', 5, 0, undefined, undefined, {
      tags: ['region:eu'],
      minWaiting: 2,
    });
    expect(batch.map((j) => j.id)).toEqual([eu1.id]);

    // And minWaitMs composes with tags
    qm.clearRateLimit('q-compose');
    expect(
      await qm.pull('q-compose', 0, undefined, undefined, {
        tags: ['region:eu'],
        minWaitMs: 5_000,
      })
    ).toBeNull();
    const gotEu2 = await qm.pull('q-compose', 0, undefined, undefined, { tags: ['region:eu'] });
    expect(gotEu2?.id).toBe(eu2.id);
  });

  test('wakes heterogeneous long-poll tag workers without cross-capability starvation', async () => {
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());

    const h100Wait = qm.pull('q-wait', 500, undefined, undefined, { tags: ['gpu:h100'] });
    const a100Wait = qm.pull('q-wait', 2_000, undefined, undefined, { tags: ['gpu:a100'] });
    await Bun.sleep(25);

    // Push ONLY an a100 job: even though h100Wait parked first, a100Wait MUST wake immediately!
    const t0 = performance.now();
    const a100Job = await qm.push('q-wait', {
      name: 'run-a100',
      data: {},
      tags: ['gpu:a100'],
    });
    const claimed = await a100Wait;
    expect(claimed?.id).toBe(a100Job.id);
    expect(performance.now() - t0).toBeLessThan(400);
    expect(await h100Wait).toBeNull();
  });

  test('preserves strict intra-group FIFO head ordering and SQLite restart persistence', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-tags-sqlite-'));
    const dataPath = join(dir, 'queue.db');
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));

    const qm1 = new QueueManager({ dataPath });
    let gA1Id = '';
    let gB1Id = '';
    try {
      // Group A head is A100, second job is H100 -> H100 worker MUST NOT leapfrog Group A head!
      const gA1 = await qm1.push('grp-tags', {
        name: 'a1',
        data: {},
        groupId: 'tenant-a',
        tags: ['gpu:a100'],
      });
      await qm1.push('grp-tags', {
        name: 'a2',
        data: {},
        groupId: 'tenant-a',
        tags: ['gpu:h100'],
      });
      // Group B head is H100 -> H100 worker claims Group B cleanly
      const gB1 = await qm1.push('grp-tags', {
        name: 'b1',
        data: {},
        groupId: 'tenant-b',
        tags: ['gpu:h100'],
      });
      gA1Id = String(gA1.id);
      gB1Id = String(gB1.id);
    } finally {
      qm1.shutdown();
    }

    const qm2 = new QueueManager({ dataPath });
    try {
      const h100First = await qm2.pull('grp-tags', 0, undefined, undefined, { tags: ['gpu:h100'] });
      expect(String(h100First?.id)).toBe(gB1Id);

      // Group A's head is still A100, so H100 worker must NOT leapfrog to a2
      const h100Second = await qm2.pull('grp-tags', 0, undefined, undefined, {
        tags: ['gpu:h100'],
      });
      expect(h100Second).toBeNull();

      // Once A100 worker claims a1, a2 becomes head of tenant-a and H100 worker claims it
      const a100First = await qm2.pull('grp-tags', 0, undefined, undefined, { tags: ['gpu:a100'] });
      expect(String(a100First?.id)).toBe(gA1Id);
      const h100Third = await qm2.pull('grp-tags', 0, undefined, undefined, { tags: ['gpu:h100'] });
      expect(h100Third?.name).toBe('a2');
    } finally {
      qm2.shutdown();
    }
  });

  test('handles duplicate pullFilter.tags, caller-array mutation, delayed-only idleRunAt bypass, and grouped plain-lane tags+minWaitMs', async () => {
    // SEVERE #1: duplicate tags must still match single-tag jobs in direct jobMatchesPullTags and QueueManager pulls
    expect(jobMatchesPullTags({ tags: ['gpu:h100'] }, ['gpu:h100', 'gpu:h100'])).toBe(true);

    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());

    const j1 = await qm.push('dup-tags', { name: 'single', data: {}, tags: ['gpu:h100'] });
    const pulledDup = await qm.pull('dup-tags', 0, undefined, undefined, {
      tags: ['gpu:h100', 'gpu:h100'],
    });
    expect(pulledDup?.id).toBe(j1.id);

    const j2 = await qm.push('dup-tags', { name: 'single-b', data: {}, tags: ['gpu:h100'] });
    const batchDup = await qm.pullBatch('dup-tags', 5, 0, undefined, undefined, {
      tags: ['gpu:h100', 'gpu:h100'],
      minWaiting: 1,
    });
    expect(batchDup.map((j) => j.id)).toEqual([j2.id]);

    // Caller mutating pullFilter.tags array after starting long-poll must not alter the snapshotted filter
    const callerTags = ['gpu:h100'];
    const waitPull = qm.pull('mut-tags', 800, undefined, undefined, { tags: callerTags });
    callerTags.push('region:us');
    callerTags[0] = 'gpu:a100';
    await Bun.sleep(20);
    const jH100 = await qm.push('mut-tags', { name: 'h100', data: {}, tags: ['gpu:h100'] });
    const claimedMut = await waitPull;
    expect(claimedMut?.id).toBe(jH100.id);

    // MEDIUM #6a: delayed-only queue where earlier non-matching delayed job precedes later matching delayed job
    await qm.push('delay-tags', {
      name: 'early-a100',
      data: {},
      delay: 60,
      tags: ['gpu:a100'],
    });
    const lateH100 = await qm.push('delay-tags', {
      name: 'late-h100',
      data: {},
      delay: 140,
      tags: ['gpu:h100'],
    });
    // Exhaust empty/future fast path first, then long-poll for gpu:h100
    expect(await qm.pull('delay-tags', 0, undefined, undefined, { tags: ['gpu:h100'] })).toBeNull();
    const delayedClaim = await qm.pull('delay-tags', 800, undefined, undefined, {
      tags: ['gpu:h100'],
    });
    expect(delayedClaim?.id).toBe(lateH100.id);

    // MEDIUM #6b: grouped queue with BOTH plain jobs and grouped jobs under tags + minWaitMs (peekFilteredPlain)
    await qm.push('grp-plain-tags', {
      name: 'g-a100',
      data: {},
      groupId: 'g1',
      tags: ['gpu:a100'],
    });
    const plainA100 = await qm.push('grp-plain-tags', {
      name: 'plain-a100',
      data: {},
      priority: 10,
      tags: ['gpu:a100'],
    });
    const plainH100 = await qm.push('grp-plain-tags', {
      name: 'plain-h100',
      data: {},
      priority: 5,
      tags: ['gpu:h100'],
    });
    // Fresh plainH100 blocked by minWaitMs=120 without demoting ready plainA100
    expect(
      await qm.pull('grp-plain-tags', 0, undefined, undefined, {
        tags: ['gpu:h100'],
        minWaitMs: 120,
      })
    ).toBeNull();
    // Unfiltered/a100 worker can still claim plainA100 immediately (proving it was restored, not demoted)
    const claimedPlainA100 = await qm.pull('grp-plain-tags', 0, undefined, undefined, {
      tags: ['gpu:a100'],
    });
    expect(claimedPlainA100?.id).toBe(plainA100.id);
    await Bun.sleep(150);
    const agedPlainH100 = await qm.pull('grp-plain-tags', 0, undefined, undefined, {
      tags: ['gpu:h100'],
      minWaitMs: 120,
    });
    expect(agedPlainH100?.id).toBe(plainH100.id);
  });
});
