import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { SCHEMA_VERSION } from '../src/infrastructure/persistence/schema';

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) await cleanups.pop()!();
});

function createManager(dataPath?: string): QueueManager {
  const qm = new QueueManager(dataPath ? { dataPath } : undefined);
  cleanups.push(() => qm.shutdown());
  return qm;
}

describe('weighted rate limiting (weight / TPM) core engine', () => {
  test('validates weight bounds and omits default weight 1 on Job records', async () => {
    const qm = createManager();
    const badWeights = [
      0,
      -1,
      -500,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.MAX_SAFE_INTEGER + 1,
      '5' as unknown as number,
    ];

    for (const weight of badWeights) {
      await expect(qm.push('val-w', { data: { n: 1 }, weight })).rejects.toThrow(/weight/);
      await expect(qm.pushBatch('val-w', [{ data: { n: 1 }, weight }])).rejects.toThrow(/weight/);
    }

    const defaultJob = await qm.push('val-w', { data: { n: 1 } });
    const unitJob = await qm.push('val-w', { data: { n: 2 }, weight: 1 });
    const heavyJob = await qm.push('val-w', { data: { n: 3 }, weight: 4096 });
    const maxJob = await qm.push('val-w', { data: { n: 4 }, weight: Number.MAX_SAFE_INTEGER });

    expect('weight' in defaultJob).toBe(false);
    expect('weight' in unitJob).toBe(false);
    expect(heavyJob.weight).toBe(4096);
    expect(maxJob.weight).toBe(Number.MAX_SAFE_INTEGER);
  });

  test('enforces weighted queue rate limit in strict head-of-line order', async () => {
    const qm = createManager();
    qm.setRateLimit('tpm-q', 1000, 60_000);

    const j1 = await qm.push('tpm-q', { data: { id: 1 }, priority: 10, weight: 600 });
    const j2 = await qm.push('tpm-q', { data: { id: 2 }, priority: 9, weight: 600 });
    await qm.push('tpm-q', { data: { id: 3 }, priority: 8, weight: 300 });

    const batch = await qm.pullBatch('tpm-q', 5, 0);
    expect(batch.map((j) => j.id)).toEqual([j1.id]);

    // 400 tokens remain, j2 requires 600 -> must NOT skip ahead to j3 (300)
    expect(await qm.pull('tpm-q', 0)).toBeNull();

    // Raise limit to 2000 so j2 and j3 become claimable
    qm.setRateLimit('tpm-q', 2000, 60_000);
    const next = await qm.pull('tpm-q', 0);
    expect(next?.id).toBe(j2.id);
  });

  test('admits oversize job once bucket refills full and wakes long-poll automatically', async () => {
    const qm = createManager();
    qm.setRateLimit('oversize-q', 100, 150);

    const small = await qm.push('oversize-q', { data: { k: 'small' }, weight: 40 });
    const huge = await qm.push('oversize-q', { data: { k: 'huge' }, weight: 250 });
    const tail = await qm.push('oversize-q', { data: { k: 'tail' }, weight: 10 });

    expect((await qm.pull('oversize-q', 0))?.id).toBe(small.id);
    // Bucket has ~60/100 tokens -> oversize job must wait until full (100/100)
    expect(await qm.pull('oversize-q', 0)).toBeNull();

    const t0 = performance.now();
    const claimedHuge = await qm.pull('oversize-q', 1500);
    const elapsed = performance.now() - t0;
    expect(claimedHuge?.id).toBe(huge.id);
    expect(elapsed).toBeLessThan(800);

    // Oversize job drained the full bucket -> tail must wait immediately after
    expect(await qm.pull('oversize-q', 0)).toBeNull();
    const claimedTail = await qm.pull('oversize-q', 1000);
    expect(claimedTail?.id).toBe(tail.id);
  });

  test('enforces weighted per-group fixed window with cross-group fairness and oversize admission', async () => {
    const qm = createManager();
    const limit = { max: 1000, duration: 500 };

    const a1 = await qm.push('grp-tpm', { data: { g: 'A', n: 1 }, groupId: 'A', weight: 600 });
    const a2 = await qm.push('grp-tpm', { data: { g: 'A', n: 2 }, groupId: 'A', weight: 600 });
    const b1 = await qm.push('grp-tpm', { data: { g: 'B', n: 1 }, groupId: 'B', weight: 300 });

    const first = await qm.pull('grp-tpm', 0, undefined, { limit });
    expect(first?.id).toBe(a1.id);

    // Group A only has 400 budget left (a2 needs 600) -> scheduler skips cleanly to Group B
    const second = await qm.pull('grp-tpm', 0, undefined, { limit });
    expect(second?.id).toBe(b1.id);

    // Neither A (400 < 600) nor B (empty) has eligible work until window resets
    expect(await qm.pull('grp-tpm', 0, undefined, { limit })).toBeNull();

    // Oversize job in a fresh group C is admitted once on empty window, then blocks follow-ups
    const c1 = await qm.push('grp-tpm', { data: { g: 'C', n: 1 }, groupId: 'C', weight: 2500 });
    await qm.push('grp-tpm', { data: { g: 'C', n: 2 }, groupId: 'C', weight: 10 });
    expect((await qm.pull('grp-tpm', 0, undefined, { limit }))?.id).toBe(c1.id);
    expect(await qm.pull('grp-tpm', 0, undefined, { limit })).toBeNull();

    // Long-poll wakes when Group A's 500ms window resets and claims a2
    const afterReset = await qm.pull('grp-tpm', 1200, undefined, { limit });
    expect(afterReset?.id).toBe(a2.id);
  });

  test('persists job weight in SQLite extended_options without requiring extra job columns', async () => {
    expect(SCHEMA_VERSION).toBeGreaterThanOrEqual(37);
    const dir = mkdtempSync(join(tmpdir(), 'bunqueue-weight-sqlite-'));
    const dataPath = join(dir, 'queue.db');
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));

    const qm1 = new QueueManager({ dataPath });
    let heavy: Awaited<ReturnType<QueueManager['push']>>;
    let light: Awaited<ReturnType<QueueManager['push']>>;
    try {
      heavy = await qm1.push('persist-w', { data: { tokens: 4000 }, weight: 4000, durable: true });
      light = await qm1.push('persist-w', { data: { tokens: 1 }, durable: true });
    } finally {
      await qm1.shutdown();
    }

    const qm2 = createManager(dataPath);
    qm2.setRateLimit('persist-w', 5000, 60_000);

    const recoveredHeavy = await qm2.getJob(heavy.id);
    const recoveredLight = await qm2.getJob(light.id);
    expect(recoveredHeavy?.weight).toBe(4000);
    expect('weight' in (recoveredLight ?? {})).toBe(false);

    // 4000 + 1 <= 5000 -> both fit, then a 1500-weight job does not fit (999 left)
    await qm2.push('persist-w', { data: { tokens: 1500 }, weight: 1500, durable: true });
    const batch = await qm2.pullBatch('persist-w', 5, 0);
    expect(batch.map((j) => j.id)).toEqual([heavy.id, light.id]);
    expect(await qm2.pull('persist-w', 0)).toBeNull();
  });
});
