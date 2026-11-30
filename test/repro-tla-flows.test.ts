/**
 * TLA+ Wave 3 regression tests: Parent-Child Flows & Dependency Promotion (SQLite/Memory).
 * Covers P4-2, P4-3, P4-4, and P4-5. (P4-1 lives in test/repro-postgres-tla.test.ts.)
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { jobId } from '../src/domain/types/job';

const tempDirs: string[] = [];
const managers: QueueManager[] = [];

function makeTempDb(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-tla-${prefix}-`));
  tempDirs.push(dir);
  return join(dir, 'flows.db');
}

function createManager(
  dataPath: string,
  extra: ConstructorParameters<typeof QueueManager>[0] = {}
): QueueManager {
  const qm = new QueueManager({
    dataPath,
    stallCheckMs: 60_000,
    cleanupIntervalMs: 60_000,
    ...extra,
  });
  managers.push(qm);
  return qm;
}

async function waitUntil(predicate: () => Promise<boolean> | boolean, timeoutMs = 2_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await Bun.sleep(10);
  }
  throw new Error(`waitUntil timed out after ${timeoutMs}ms`);
}

afterEach(() => {
  while (managers.length > 0) managers.pop()!.shutdown();
  while (tempDirs.length > 0) rmSync(tempDirs.pop()!, { recursive: true, force: true });
});

describe('TLA+ Wave 3: Parent-Child Flows & Dependency Promotion', () => {
  test('P4-2: acceptParentedJob re-pins completed sibling deps so LRU eviction never wedges parent', async () => {
    const dbPath = makeTempDb('p4-2-accept');
    const qm = createManager(dbPath, { maxCompletedJobs: 3 });

    const c1Id = jobId('c1-pin');
    const pId = jobId('p-pin');
    await qm.pushFlow({
      jobs: [
        {
          id: c1Id,
          queue: 'children',
          input: {
            customId: 'c1-pin',
            data: { __parentId: 'p-pin', __parentQueue: 'parents' },
            parentId: pId,
            removeOnComplete: true,
          },
        },
        {
          id: pId,
          queue: 'parents',
          input: {
            customId: 'p-pin',
            data: { __childrenIds: ['c1-pin'] },
            dependsOn: [c1Id],
            childrenIds: [c1Id],
          },
        },
      ],
    });

    const pulledC1 = await qm.pull('children', 0);
    await qm.ack(pulledC1!.id, 'r1');
    await waitUntil(async () => (await qm.getJobState(pId)) === 'waiting');

    // Link new child C2 to P -> P re-enters waiting-children and MUST re-pin C1
    const c2 = await qm.push('children', {
      data: { __parentId: 'p-pin', __parentQueue: 'parents' },
      parentId: pId,
      removeOnComplete: true,
    });
    expect(await qm.getJobState(pId)).toBe('waiting-children');

    // Complete 6 unrelated removeOnComplete jobs to force unpinned LRU eviction
    for (let i = 0; i < 6; i++) {
      await qm.push('other', { data: { i }, removeOnComplete: true });
      const o = await qm.pull('other', 0);
      await qm.ack(o!.id, i);
    }

    const pulledC2 = await qm.pull('children', 0);
    expect(pulledC2?.id).toBe(c2.id);
    await qm.ack(pulledC2!.id, 'r2');

    await waitUntil(async () => (await qm.getJobState(pId)) === 'waiting');
    expect(await qm.getJobState(pId)).toBe('waiting');
  });

  test('P4-2: updateJobParent re-pins completed sibling deps across LRU eviction and restart', async () => {
    const dbPath = makeTempDb('p4-2-update');
    const qm = createManager(dbPath, { maxCompletedJobs: 3 });

    const c1Id = jobId('c1-upd');
    const pId = jobId('p-upd');
    await qm.pushFlow({
      jobs: [
        {
          id: c1Id,
          queue: 'children',
          input: {
            customId: 'c1-upd',
            data: { __parentId: 'p-upd', __parentQueue: 'parents' },
            parentId: pId,
            removeOnComplete: true,
          },
        },
        {
          id: pId,
          queue: 'parents',
          input: {
            customId: 'p-upd',
            data: { __childrenIds: ['c1-upd'] },
            dependsOn: [c1Id],
            childrenIds: [c1Id],
          },
        },
      ],
    });

    const pulledC1 = await qm.pull('children', 0);
    await qm.ack(pulledC1!.id, 'r1');
    await waitUntil(async () => (await qm.getJobState(pId)) === 'waiting');

    const c2 = await qm.push('children', {
      data: { role: 'late-child' },
      removeOnComplete: true,
      durable: true,
    });
    await qm.updateJobParent(c2.id, pId);
    expect(await qm.getJobState(pId)).toBe('waiting-children');

    for (let i = 0; i < 6; i++) {
      await qm.push('other', { data: { i }, removeOnComplete: true });
      const o = await qm.pull('other', 0);
      await qm.ack(o!.id, i);
    }

    const pulledC2 = await qm.pull('children', 0);
    await qm.ack(pulledC2!.id, 'r2');
    await waitUntil(async () => (await qm.getJobState(pId)) === 'waiting');
    expect(await qm.getJobState(pId)).toBe('waiting');
  });

  test('P4-3: stale flow_failures outbox from cancelled parent never kills a reused flow on restart', async () => {
    const dbPath = makeTempDb('p4-3');
    const qm1 = createManager(dbPath);
    const pId = jobId('flow-parent-reuse');
    const c1Id = jobId('flow-child-1');

    await qm1.pushFlow({
      jobs: [
        {
          id: c1Id,
          queue: 'children',
          input: {
            customId: 'flow-child-1',
            data: { __parentId: 'flow-parent-reuse', __parentQueue: 'parents' },
            parentId: pId,
            failParentOnFailure: true,
            maxAttempts: 1,
          },
        },
        {
          id: pId,
          queue: 'parents',
          input: {
            customId: 'flow-parent-reuse',
            data: { gen: 1, __childrenIds: ['flow-child-1'] },
            dependsOn: [c1Id],
            childrenIds: [c1Id],
          },
        },
      ],
    });

    const pulledC1 = await qm1.pull('children', 0);
    expect(await qm1.cancel(pId)).toBe(true);
    await qm1.fail(pulledC1!.id, 'gen1-child-failed');

    const c2Id = jobId('flow-child-2');
    await qm1.pushFlow({
      jobs: [
        {
          id: c2Id,
          queue: 'children',
          input: {
            customId: 'flow-child-2',
            data: { __parentId: 'flow-parent-reuse', __parentQueue: 'parents' },
            parentId: pId,
          },
        },
        {
          id: pId,
          queue: 'parents',
          input: {
            customId: 'flow-parent-reuse',
            data: { gen: 2, __childrenIds: ['flow-child-2'] },
            dependsOn: [c2Id],
            childrenIds: [c2Id],
          },
        },
      ],
    });
    expect(await qm1.getJobState(pId)).toBe('waiting-children');
    qm1.shutdown();
    managers.pop();

    const qm2 = createManager(dbPath);
    expect(await qm2.getJobState(pId)).toBe('waiting-children');
    expect(qm2.getDlq('parents')).toHaveLength(0);
  });

  test('P4-4: pushBatch forward dependency on reused completed customId blocks parent until new child completes', async () => {
    const dbPath = makeTempDb('p4-4');
    const qm = createManager(dbPath);

    const oldC = await qm.push('p4-4', { data: { gen: 1 }, customId: 'c-reused' });
    const pOld = await qm.pull('p4-4', 0);
    await qm.ack(pOld!.id, 'old-res');

    const [pId, newCId] = await qm.pushBatch('p4-4', [
      { data: { role: 'parent' }, dependsOn: [oldC.id] },
      { data: { role: 'new-child', gen: 2 }, customId: 'c-reused' },
    ]);

    expect(await qm.getJobState(pId)).toBe('waiting-children');
    expect(await qm.getJobState(newCId)).toBe('waiting');

    const firstPulled = await qm.pull('p4-4', 0);
    expect(firstPulled?.id).toBe(newCId);
    expect(await qm.pull('p4-4', 0)).toBeNull();

    await qm.ack(firstPulled!.id, 'gen2-res');
    await waitUntil(async () => (await qm.getJobState(pId)) === 'waiting');
    const secondPulled = await qm.pull('p4-4', 0);
    expect(secondPulled?.id).toBe(pId);
  });

  test('P4-4: pushBatch multi-dep consumer referencing reused completed customId admits cleanly', async () => {
    const dbPath = makeTempDb('p4-4-multi');
    const qm = createManager(dbPath);

    const oldC = await qm.push('p4-4-m', { data: { gen: 1 }, customId: 'c-reused-m' });
    const pOld = await qm.pull('p4-4-m', 0);
    await qm.ack(pOld!.id, 'old-res');

    const other = await qm.push('p4-4-m', { data: { role: 'other' }, delay: 60_000 });
    const [pId, newCId] = await qm.pushBatch('p4-4-m', [
      { data: { role: 'parent' }, dependsOn: [oldC.id, other.id] },
      { data: { role: 'new-child', gen: 2 }, customId: 'c-reused-m' },
    ]);

    expect(await qm.getJobState(pId)).toBe('waiting-children');
    expect(await qm.getJobState(newCId)).toBe('waiting');
  });

  test('P4-5: removeUnprocessedChildren removes pending children, promotes parent, and survives restart', async () => {
    const dbPath = makeTempDb('p4-5-promote');
    const qm1 = createManager(dbPath);
    const cId = jobId('c-rem');
    const pId = jobId('p-rem');

    await qm1.pushFlow({
      jobs: [
        {
          id: cId,
          queue: 'children',
          input: {
            customId: 'c-rem',
            data: { __parentId: 'p-rem', __parentQueue: 'parents' },
            parentId: pId,
          },
        },
        {
          id: pId,
          queue: 'parents',
          input: {
            customId: 'p-rem',
            data: { __childrenIds: ['c-rem'] },
            dependsOn: [cId],
            childrenIds: [cId],
          },
        },
      ],
    });

    await qm1.removeUnprocessedChildren(pId);
    expect(await qm1.getJobState(cId)).toBe('unknown');
    expect(await qm1.getJobState(pId)).toBe('waiting');
    const pJob = await qm1.getJob(pId);
    expect(pJob?.dependsOn).toEqual([]);
    expect(pJob?.childrenIds).toEqual([]);
    qm1.shutdown();
    managers.pop();

    const qm2 = createManager(dbPath);
    expect(await qm2.getJobState(cId)).toBe('unknown');
    expect(await qm2.getJobState(pId)).toBe('waiting');
    const pulled = await qm2.pull('parents', 0);
    expect(pulled?.id).toBe(pId);
  });

  test('P4-5: removeUnprocessedChildren detaches shared children depended on by external consumers', async () => {
    const dbPath = makeTempDb('p4-5-shared');
    const qm = createManager(dbPath);
    const sharedId = jobId('c-shared');
    const pId = jobId('p-shared');

    await qm.pushFlow({
      jobs: [
        {
          id: sharedId,
          queue: 'children',
          input: {
            customId: 'c-shared',
            data: { __parentId: 'p-shared', __parentQueue: 'parents' },
            parentId: pId,
          },
        },
        {
          id: pId,
          queue: 'parents',
          input: {
            customId: 'p-shared',
            data: { __childrenIds: ['c-shared'] },
            dependsOn: [sharedId],
            childrenIds: [sharedId],
          },
        },
      ],
    });

    const external = await qm.push('ext', {
      data: { role: 'external' },
      dependsOn: [sharedId],
    });

    await qm.removeUnprocessedChildren(pId);
    // Parent promoted; shared child detached (NOT deleted) so external consumer is not stranded
    expect(await qm.getJobState(pId)).toBe('waiting');
    expect(await qm.getJobState(sharedId)).toBe('waiting');
    expect((await qm.getJob(sharedId))?.parentId).toBeNull();
    expect(await qm.getJobState(external.id)).toBe('waiting-children');

    const pulledShared = await qm.pull('children', 0);
    await qm.ack(pulledShared!.id, 'shared-done');
    await waitUntil(async () => (await qm.getJobState(external.id)) === 'waiting');
    expect(await qm.getJobState(external.id)).toBe('waiting');
  });
});
