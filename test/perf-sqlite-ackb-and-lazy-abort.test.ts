import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue, Worker } from '../src/client';
import { DeliveryAbortRegistry, LazyAbortHandle } from '../src/client/worker/lazyAbort';
import { jobId } from '../src/domain/types/job';
import { DependencyCompletionStore } from '../src/infrastructure/persistence/dependencyCompletionStore';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';

describe('P0/P1 profiling optimizations regression suite', () => {
  test('DependencyCompletionStore.commitBatch preserves pinned rows, prunes unpinned, and removes jobs/results', () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-dep-batch-'));
    try {
      const dbPath = join(dir, 'q.sqlite');
      const storage = new SqliteStorage({ path: dbPath });
      const db = (
        storage as unknown as { db: ConstructorParameters<typeof DependencyCompletionStore>[0] }
      ).db;
      const store = new DependencyCompletionStore(db);

      const now = Date.now();
      // Batch of 5 records with retentionLimit=2: record 0 pinned, records 1..4 unpinned
      store.commitBatch(
        [
          { jobId: jobId('dep-0'), queue: 'q1', completedAt: now, pinned: true },
          { jobId: jobId('dep-1'), queue: 'q1', completedAt: now, pinned: false },
          { jobId: jobId('dep-2'), queue: 'q1', completedAt: now, pinned: false },
          { jobId: jobId('dep-3'), queue: 'q1', completedAt: now, pinned: false },
          { jobId: jobId('dep-4'), queue: 'q1', completedAt: now, pinned: false },
        ],
        2
      );

      const loaded = store.load();
      const ids = loaded.map((r) => String(r.jobId));
      // dep-0 must survive because pinned=true; dep-3 and dep-4 survive as the newest 2
      expect(ids).toEqual(['dep-0', 'dep-3', 'dep-4']);
      expect(loaded[0].pinned).toBe(true);
      expect(loaded[1].pinned).toBe(false);
      expect(loaded[2].pinned).toBe(false);

      // Re-committing dep-0 with pinned=false must keep pinned=true (MAX) and match scalar commit
      const secondBatch = [
        { jobId: jobId('dep-0'), queue: 'q1', completedAt: now + 10, pinned: false },
        { jobId: jobId('dep-5'), queue: 'q1', completedAt: now + 10, pinned: false },
      ];
      store.commitBatch(secondBatch, 2);
      const after = store.load();
      expect(after.map((r) => String(r.jobId))).toEqual(['dep-0', 'dep-5']);
      expect(after[0].pinned).toBe(true);

      // Verify exact equivalence against scalar commit() on an identical fresh SQLite DB
      const scalarStorage = new SqliteStorage({ path: join(dir, 'q-scalar.sqlite') });
      const scalarDb = (
        scalarStorage as unknown as {
          db: ConstructorParameters<typeof DependencyCompletionStore>[0];
        }
      ).db;
      const scalarStore = new DependencyCompletionStore(scalarDb);
      for (const r of [
        { jobId: jobId('dep-0'), queue: 'q1', completedAt: now, pinned: true },
        { jobId: jobId('dep-1'), queue: 'q1', completedAt: now, pinned: false },
        { jobId: jobId('dep-2'), queue: 'q1', completedAt: now, pinned: false },
        { jobId: jobId('dep-3'), queue: 'q1', completedAt: now, pinned: false },
        { jobId: jobId('dep-4'), queue: 'q1', completedAt: now, pinned: false },
        ...secondBatch,
      ]) {
        scalarStore.commit(r, 2);
      }
      expect(after).toEqual(scalarStore.load());
      scalarStorage.close();

      storage.close();

      // Calling commitRemovedCompletionsBatch on a closed DB must throw without clearing writeBuffer pending entries
      const wb = (
        storage as unknown as {
          writeBuffer: { add: (j: unknown) => void; hasPending: (id: string) => boolean };
        }
      ).writeBuffer;
      const pendingId = jobId('pending-keep-1');
      wb.add({
        id: pendingId,
        queue: 'q1',
        name: 'p',
        data: {},
        priority: 0,
        createdAt: now,
        runAt: now,
        attempts: 0,
        maxAttempts: 3,
        backoff: 1000,
        ttl: null,
        timeout: null,
        uniqueKey: null,
        customId: null,
        dependsOn: [],
        parentId: null,
        childrenIds: [],
        tags: [],
        lifo: false,
        groupId: null,
        removeOnComplete: true,
        removeOnFail: false,
        failParentOnFailure: false,
        removeDependencyOnFailure: false,
        continueParentOnFailure: false,
        ignoreDependencyOnFailure: false,
        stallTimeout: null,
        timeline: [],
      });
      expect(wb.hasPending(String(pendingId))).toBe(true);
      expect(() =>
        storage.commitRemovedCompletionsBatch(
          [
            { jobId: pendingId, queue: 'q1', completedAt: now, pinned: false },
            { jobId: jobId('pending-keep-2'), queue: 'q1', completedAt: now, pinned: false },
          ],
          10
        )
      ).toThrow();
      expect(wb.hasPending(String(pendingId))).toBe(true);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('SQLite WAL ACKB batch with mixed removeOnComplete and KeepJobs count persists accurately across restart', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-ackb-batch-'));
    try {
      const dbPath = join(dir, 'q.sqlite');
      const qm1 = new QueueManager({ dataPath: dbPath });
      const ids = await qm1.pushBatch(
        'batch-q',
        Array.from({ length: 12 }, (_, i) => ({
          name: `job-${i}`,
          data: { i },
          removeOnComplete: i < 8 ? true : { count: 2 },
        }))
      );
      const pulled = await qm1.pullBatchWithLock(
        'batch-q',
        12,
        'w1',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'worker-alpha'
      );
      expect(pulled.jobs.length).toBe(12);
      await qm1.ackBatchWithResults(
        pulled.jobs.map((j, idx) => ({
          id: j.id,
          result: { out: idx },
          token: pulled.tokens[idx],
        }))
      );

      // First 8 removed immediately; remaining 4 pruned to newest 2
      const counts = qm1.getQueueJobCounts('batch-q');
      expect(counts.waiting).toBe(0);
      expect(counts.active).toBe(0);
      expect(counts.completed).toBe(2);
      expect(qm1.getStats().totalCompleted).toBe(12n);
      qm1.shutdown();

      // Cold restart: verify SQLite persisted only the 2 retained completed jobs and dependency completions
      const qm2 = new QueueManager({ dataPath: dbPath });
      const counts2 = qm2.getQueueJobCounts('batch-q');
      expect(counts2.completed).toBe(2);
      expect(await qm2.getJob(ids[0])).toBeNull();
      const retainedJob = await qm2.getJob(ids[11]);
      expect(retainedJob).not.toBeNull();
      expect(retainedJob?.processedBy).toBe('worker-alpha');
      qm2.shutdown();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('LazyAbortHandle & DeliveryAbortRegistry materialize signal on demand and honor first-call-wins pre-abort', () => {
    const handle = new LazyAbortHandle();
    expect(handle.aborted).toBe(false);
    const err1 = new Error('cancelled early');
    const err2 = new Error('second cancel must be ignored');
    handle.abort(err1);
    handle.abort(err2);
    expect(handle.aborted).toBe(true);
    expect(handle.reason).toBe(err1);
    // Reading .signal after double pre-abort materializes an already-aborted AbortSignal with the first reason
    const signal = handle.signal;
    expect(signal.aborted).toBe(true);
    expect(signal.reason).toBe(err1);
    handle.abort(err2);
    expect(signal.reason).toBe(err1);

    const reg = new DeliveryAbortRegistry();
    const h1 = reg.create('job-1');
    const h2 = reg.create('job-1');
    expect(reg.abortJob('job-1', 'stop')).toBe(true);
    expect(h1.aborted).toBe(true);
    expect(h2.aborted).toBe(true);
    expect(h1.signal.aborted).toBe(true);
    reg.release('job-1', h1);
    reg.release('job-1', h2);
    expect(reg.abortJob('job-1', 'again')).toBe(false);
  });

  test('Worker with lazy abort delivers signal on demand and cancels active jobs cleanly', async () => {
    const q = new Queue<{ kind: string }>('lazy-abort-worker', { embedded: true });
    await q.add('plain', { kind: 'plain' }, { removeOnComplete: true });
    await q.add('sig', { kind: 'sig' }, { removeOnComplete: true });

    let plainDone = false;
    let signalSeen = false;
    let abortedSeen = false;
    const worker = new Worker<{ kind: string }>(
      'lazy-abort-worker',
      async (job, ctx) => {
        if (job.data.kind === 'plain') {
          plainDone = true;
          return { ok: 1 };
        }
        const sig = ctx?.signal;
        signalSeen = sig instanceof AbortSignal && !sig.aborted;
        return await new Promise((resolve, reject) => {
          sig?.addEventListener(
            'abort',
            () => {
              abortedSeen = true;
              reject(sig.reason ?? new Error('aborted'));
            },
            { once: true }
          );
          setTimeout(() => resolve({ ok: 2 }), 5_000);
        });
      },
      { embedded: true, concurrency: 2 }
    );

    const deadline = Date.now() + 5_000;
    while ((!plainDone || !signalSeen) && Date.now() < deadline) await Bun.sleep(10);
    expect(plainDone).toBe(true);
    expect(signalSeen).toBe(true);
    worker.cancelAllJobs('test cancel');
    const deadline2 = Date.now() + 5_000;
    while (!abortedSeen && Date.now() < deadline2) await Bun.sleep(10);
    expect(abortedSeen).toBe(true);

    await worker.close(true);
    q.close();
  });
});
