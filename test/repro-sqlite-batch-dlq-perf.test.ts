import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Database } from 'bun:sqlite';
import { QueueManager } from '../src/application/queueManager';
import type { SqliteStorage } from '../src/infrastructure/persistence/sqlite';

const tempDirs: string[] = [];

function createTempDbPath(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-sqlite-batch-dlq-'));
  tempDirs.push(dir);
  return join(dir, 'test.db');
}

function getStorage(manager: QueueManager): SqliteStorage {
  return (manager as unknown as { storage: SqliteStorage }).storage;
}

function getDb(storage: SqliteStorage): Database {
  return (storage as unknown as { db: Database }).db;
}

function countTransactions<T>(storage: SqliteStorage, fn: () => T): { result: T; txCount: number } {
  const db = getDb(storage);
  const originalTransaction = db.transaction.bind(db);
  let txCount = 0;
  (db as unknown as { transaction: Database['transaction'] }).transaction = ((
    callback: (...args: unknown[]) => unknown
  ) => {
    const wrapped = originalTransaction((...args: unknown[]) => {
      txCount++;
      return callback(...args);
    });
    return wrapped;
  }) as Database['transaction'];
  try {
    const result = fn();
    return { result, txCount };
  } finally {
    (db as unknown as { transaction: Database['transaction'] }).transaction = originalTransaction;
  }
}

async function countTransactionsAsync<T>(
  storage: SqliteStorage,
  fn: () => Promise<T>
): Promise<{ result: T; txCount: number }> {
  const db = getDb(storage);
  const originalTransaction = db.transaction.bind(db);
  let txCount = 0;
  (db as unknown as { transaction: Database['transaction'] }).transaction = ((
    callback: (...args: unknown[]) => unknown
  ) => {
    const wrapped = originalTransaction((...args: unknown[]) => {
      txCount++;
      return callback(...args);
    });
    return wrapped;
  }) as Database['transaction'];
  try {
    const result = await fn();
    return { result, txCount };
  } finally {
    (db as unknown as { transaction: Database['transaction'] }).transaction = originalTransaction;
  }
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('SQLite batch durable push & DLQ retry batching', () => {
  test('pushBatch with durable:true standard jobs commits in one SQLite transaction and survives restart', async () => {
    const dbPath = createTempDbPath();
    const manager = new QueueManager({ dataPath: dbPath });
    try {
      const storage = getStorage(manager);
      const inputs = Array.from({ length: 50 }, (_, index) => ({
        data: { index, payload: `durable-${index}` },
        durable: true,
        priority: index % 5,
      }));
      const { result: ids, txCount } = await countTransactionsAsync(storage, () =>
        manager.pushBatch('durable-batch-q', inputs)
      );

      expect(ids).toHaveLength(50);
      // Must persist all 50 durable standard jobs in a single transaction, not 50 separate writes.
      expect(txCount).toBe(1);
      const counts = manager.getQueueJobCounts('durable-batch-q');
      expect(counts.waiting + counts.prioritized).toBe(50);
    } finally {
      manager.shutdown();
    }

    const reopened = new QueueManager({ dataPath: dbPath });
    try {
      const counts = reopened.getQueueJobCounts('durable-batch-q');
      expect(counts.waiting + counts.prioritized).toBe(50);
      const pulled = await reopened.pullBatch('durable-batch-q', 50, 0);
      expect(pulled).toHaveLength(50);
    } finally {
      reopened.shutdown();
    }
  });

  test('pushBatch durable:true leaves zero RAM state if SQLite persistence throws', async () => {
    const dbPath = createTempDbPath();
    const manager = new QueueManager({ dataPath: dbPath });
    try {
      const storage = getStorage(manager);
      getDb(storage).run(
        "CREATE TRIGGER fail_jobs_insert BEFORE INSERT ON jobs BEGIN SELECT RAISE(ABORT, 'SQLITE_FULL: database or disk is full'); END;"
      );
      const inputs = Array.from({ length: 10 }, (_, index) => ({
        data: { index },
        durable: true,
      }));
      await expect(manager.pushBatch('closed-durable-q', inputs)).rejects.toThrow(/SQLITE_FULL/);
      expect(manager.getQueueJobCounts('closed-durable-q').waiting).toBe(0);
      expect(manager.getJobIndex().size).toBe(0);
    } finally {
      manager.shutdown();
    }
  });

  test('retryDlq commits multi-job DLQ retries in one SQLite transaction and preserves restart state', async () => {
    const dbPath = createTempDbPath();
    const manager = new QueueManager({ dataPath: dbPath });
    try {
      const inputs = Array.from({ length: 50 }, (_, index) => ({
        data: { index },
        maxAttempts: 1,
      }));
      await manager.pushBatch('dlq-batch-q', inputs);
      const pulled = await manager.pullBatchWithLock('dlq-batch-q', 50, 'worker-1', 0, 60_000);
      expect(pulled.jobs).toHaveLength(50);
      for (let index = 0; index < pulled.jobs.length; index++) {
        await manager.fail(pulled.jobs[index].id, `err-${index}`, pulled.tokens[index]);
      }
      expect(manager.getDlq('dlq-batch-q')).toHaveLength(50);

      const storage = getStorage(manager);
      const { result: retried, txCount } = countTransactions(storage, () =>
        manager.retryDlq('dlq-batch-q')
      );

      expect(retried).toBe(50);
      // Must requeue all 50 DLQ entries in a single SQLite transaction, not 50 individual transactions.
      expect(txCount).toBe(1);
      expect(manager.getDlq('dlq-batch-q')).toHaveLength(0);
      expect(manager.getQueueJobCounts('dlq-batch-q').waiting).toBe(50);
    } finally {
      manager.shutdown();
    }

    const reopened = new QueueManager({ dataPath: dbPath });
    try {
      expect(reopened.getDlq('dlq-batch-q')).toHaveLength(0);
      expect(reopened.getQueueJobCounts('dlq-batch-q').waiting).toBe(50);
    } finally {
      reopened.shutdown();
    }
  });

  test('retryDlq respects limit and deduplication conflicts during batched retry', async () => {
    const dbPath = createTempDbPath();
    const manager = new QueueManager({ dataPath: dbPath });
    try {
      const first = await manager.push('dlq-limit-q', {
        data: { n: 1 },
        maxAttempts: 1,
        uniqueKey: 'dup-k',
      });
      const claim1 = await manager.pullWithLock('dlq-limit-q', 'w1', 0, 60_000);
      await manager.fail(first.id, 'boom', claim1.token!);

      // Push a new waiting job owning the same uniqueKey so the DLQ entry cannot be retried yet.
      await manager.push('dlq-limit-q', { data: { n: 2 }, uniqueKey: 'dup-k' });
      const other1 = await manager.push('dlq-limit-q', { data: { n: 3 }, maxAttempts: 1 });
      const other2 = await manager.push('dlq-limit-q', { data: { n: 4 }, maxAttempts: 1 });
      const pulled = await manager.pullBatchWithLock('dlq-limit-q', 3, 'w1', 0, 60_000);
      for (let i = 0; i < pulled.jobs.length; i++) {
        if (pulled.jobs[i].id === other1.id || pulled.jobs[i].id === other2.id) {
          await manager.fail(pulled.jobs[i].id, 'boom', pulled.tokens[i]);
        } else {
          // Keep the uniqueKey owner active so conflict persists.
        }
      }

      const retried = manager.retryDlq('dlq-limit-q', undefined, 2);
      // Out of the oldest 2 DLQ entries (first + other1), first is blocked by uniqueKey, other1 retries.
      expect(retried).toBe(1);
      expect(manager.getDlq('dlq-limit-q').map((j) => j.id)).toEqual([first.id, other2.id]);
    } finally {
      manager.shutdown();
    }
  });

  test('retryDlq deduplicates duplicate job.id entries in DlqShard so queuedJobs matches heap size', async () => {
    const dbPath = createTempDbPath();
    const manager = new QueueManager({ dataPath: dbPath });
    try {
      const job = await manager.push('dlq-dup-id-q', { data: { n: 1 }, maxAttempts: 1 });
      const claim = await manager.pullWithLock('dlq-dup-id-q', 'w1', 0, 60_000);
      await manager.fail(job.id, 'boom-1', claim.token!);

      // Inject a second DlqEntry with the same job.id in DlqShard (can occur via legacy/duplicate DLQ rows).
      const shards = manager.getShards();
      const targetShard = shards.find((s) => s.getDlqEntries('dlq-dup-id-q').length > 0)!;
      const existingEntry = targetShard.getDlqEntries('dlq-dup-id-q')[0];
      targetShard.restoreDlqEntry('dlq-dup-id-q', { ...existingEntry });
      expect(targetShard.getDlqEntries('dlq-dup-id-q')).toHaveLength(2);

      const retried = manager.retryDlq('dlq-dup-id-q');
      expect(retried).toBe(1);
      expect(targetShard.getQueue('dlq-dup-id-q').size).toBe(1);
      expect(targetShard.getStats().queuedJobs).toBe(1);

      const pulled = await manager.pull('dlq-dup-id-q', 0);
      expect(pulled?.id).toBe(job.id);
      expect(targetShard.getStats().queuedJobs).toBe(0);
    } finally {
      manager.shutdown();
    }
  });

  test('requeueDlqJobs, requeueDlqJob, and purgeDlqEntries use cached statements without db.prepare', async () => {
    const dbPath = createTempDbPath();
    const manager = new QueueManager({ dataPath: dbPath });
    try {
      await manager.pushBatch('dlq-cache-q', [
        { data: { n: 1 }, maxAttempts: 1, durable: true },
        { data: { n: 2 }, maxAttempts: 1, durable: true },
        { data: { n: 3 }, maxAttempts: 1, durable: true },
      ]);
      const pulled = await manager.pullBatchWithLock('dlq-cache-q', 3, 'w1', 0, 60_000);
      for (let i = 0; i < pulled.jobs.length; i++) {
        await manager.fail(pulled.jobs[i].id, 'boom', pulled.tokens[i]);
      }

      const storage = getStorage(manager);
      const db = getDb(storage);
      const origPrepare = db.prepare.bind(db);
      let prepareCalls = 0;
      (db as unknown as { prepare: Database['prepare'] }).prepare = ((...args: unknown[]) => {
        prepareCalls++;
        return (origPrepare as (...a: unknown[]) => unknown)(...args);
      }) as Database['prepare'];

      try {
        expect(manager.retryDlq('dlq-cache-q', pulled.jobs[0].id)).toBe(1);
        expect(manager.retryDlq('dlq-cache-q')).toBe(2);

        const repulled = await manager.pullBatchWithLock('dlq-cache-q', 2, 'w1', 0, 60_000);
        for (let i = 0; i < repulled.jobs.length; i++) {
          await manager.fail(repulled.jobs[i].id, 'boom-again', repulled.tokens[i]);
        }
        manager.purgeDlq('dlq-cache-q');
        expect(prepareCalls).toBe(0);
      } finally {
        (db as unknown as { prepare: Database['prepare'] }).prepare = origPrepare;
      }
    } finally {
      manager.shutdown();
    }
  });
});
