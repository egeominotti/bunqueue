/**
 * Regression tests for verified profiling hotspots:
 * 1. SQLite flow_failures(child_id) index + cached prepared statements in SqliteCompleted
 * 2. Memory KeepJobs cleanup avoids full jobIndex scans and unnecessary sorts
 * 3. CompactJob initializes completedAt inline (zero StructureID transition on ACK)
 * 4. BatchInsertManager raises legacy 26-row chunk cap and caches its transaction wrapper
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import * as jsc from 'bun:jsc';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  cleanExcessCompletedJobs,
  type CompletedCleanupContext,
} from '../src/application/completedCleanup';
import { DependencyResultTracker } from '../src/application/dependencyResultTracker';
import { Queue, Worker, shutdownManager } from '../src/client/index';
import { createCompactJob, createJob } from '../src/domain/job/create';
import { jobId, type Job, type JobId } from '../src/domain/types/job';
import { BatchInsertManager } from '../src/infrastructure/persistence/batchInsert';
import {
  MIGRATION_TABLE,
  PRAGMA_SETTINGS,
  SCHEMA,
  SCHEMA_VERSION,
} from '../src/infrastructure/persistence/schema';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { BoundedMap, BoundedSet } from '../src/shared/lru';

const tempDirs: string[] = [];

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function tempDbPath(name = 'hotspots.db'): string {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-hotspots-'));
  tempDirs.push(dir);
  return join(dir, name);
}

function makeCompletedJob(id: string, queue: string, completedAt: number): Job {
  const job = createJob(jobId(id), queue, { name: 'work', data: { id } }, completedAt - 10);
  job.completedAt = completedAt;
  return job;
}

describe('verified core profiling hotspots', () => {
  test('SQLite v39 indexes flow_failures(child_id) and avoids SCAN flow_failures on KeepJobs delete', () => {
    expect(SCHEMA_VERSION).toBeGreaterThanOrEqual(39);
    const dbPath = tempDbPath();
    const storage = new SqliteStorage({ path: dbPath });
    try {
      const db = (storage as unknown as { db: Database }).db;
      const plan = db
        .query<{ detail: string }, []>(
          "EXPLAIN QUERY PLAN DELETE FROM flow_failures WHERE parent_id = 'p1' OR child_id = 'c1'"
        )
        .all()
        .map((row) => row.detail)
        .join(' | ');
      expect(plan).toContain('idx_flow_failures_child');
      expect(plan).not.toContain('SCAN flow_failures');
    } finally {
      storage.close();
    }
  });

  test('SqliteCompleted.cleanCompletedJobs reuses cached prepared statements and transaction wrapper', () => {
    const dbPath = tempDbPath();
    const storage = new SqliteStorage({ path: dbPath });
    try {
      const db = (storage as unknown as { db: Database }).db;
      const now = Date.now();
      for (let i = 0; i < 20; i++) {
        const job = makeCompletedJob(
          `01900000-0000-7000-8000-${String(i).padStart(12, '0')}`,
          'q-keep',
          now + i
        );
        storage.insertJobImmediate(job);
        storage.markCompleted(job.id, now + i, []);
      }

      // Warm up cached statements/transaction on the first cleanup call
      const firstRemoved = storage.cleanExcessCompletedJobs('q-keep', 15);
      expect(firstRemoved).toHaveLength(5);

      let prepareCalls = 0;
      let queryCalls = 0;
      let transactionCalls = 0;
      const origPrepare = db.prepare.bind(db);
      const origQuery = db.query.bind(db);
      const origTransaction = db.transaction.bind(db);

      (db as unknown as { prepare: typeof db.prepare }).prepare = ((
        ...args: Parameters<typeof db.prepare>
      ) => {
        prepareCalls++;
        return origPrepare(...args);
      }) as typeof db.prepare;
      (db as unknown as { query: typeof db.query }).query = ((
        ...args: Parameters<typeof db.query>
      ) => {
        queryCalls++;
        return origQuery(...args);
      }) as typeof db.query;
      (db as unknown as { transaction: typeof db.transaction }).transaction = ((
        ...args: Parameters<typeof db.transaction>
      ) => {
        transactionCalls++;
        return origTransaction(...args);
      }) as typeof db.transaction;

      const secondRemoved = storage.cleanExcessCompletedJobs('q-keep', 10);
      expect(secondRemoved).toHaveLength(5);
      expect(prepareCalls).toBe(0);
      expect(queryCalls).toBe(0);
      expect(transactionCalls).toBe(0);
    } finally {
      storage.close();
    }
  });

  test('memory KeepJobs cleanup avoids scanning full jobIndex and preserves deterministic eviction order', () => {
    const jobIndex = new Map<JobId, { type: string; queueName?: string }>();
    const completedJobs = new BoundedSet<JobId>(1_000);
    const completedJobsData = new BoundedMap<JobId, Job>(1_000);
    const dependencyResults = new DependencyResultTracker();

    // Populate 2,000 waiting jobs across other queues in jobIndex
    for (let i = 0; i < 2_000; i++) {
      jobIndex.set(jobId(`waiting-${i}`), { type: 'waiting', queueName: 'other-q' });
    }

    // Add 5 completed jobs with intentionally out-of-order completedAt and tie-breaker IDs
    const completed = [
      makeCompletedJob('job-b', 'q-mem', 200),
      makeCompletedJob('job-a', 'q-mem', 200),
      makeCompletedJob('job-oldest', 'q-mem', 100),
      makeCompletedJob('job-protected', 'q-mem', 50),
      makeCompletedJob('job-newest', 'q-mem', 300),
    ];
    for (const job of completed) {
      jobIndex.set(job.id, { type: 'completed', queueName: 'q-mem' });
      completedJobs.add(job.id);
      completedJobsData.set(job.id, job);
    }
    // Protect job-protected as a dependency parent consumer
    dependencyResults.registerConsumer(jobId('parent-1'), [jobId('job-protected')]);

    let fullJobIndexIterations = 0;
    const origIter = jobIndex[Symbol.iterator].bind(jobIndex);
    jobIndex[Symbol.iterator] = () => {
      fullJobIndexIterations++;
      return origIter();
    };

    const ctx: CompletedCleanupContext = {
      jobIndex,
      completedJobs,
      completedJobsData,
      dependencyResults,
      storage: null,
    };

    const removed = cleanExcessCompletedJobs('q-mem', 2, ctx);
    // Out of 4 unprotected completed jobs, keep 2 newest (job-b, job-newest) -> evict job-oldest, job-a
    expect(removed).toEqual([jobId('job-oldest'), jobId('job-a')]);
    expect(fullJobIndexIterations).toBe(0);
    expect(completedJobsData.has(jobId('job-protected'))).toBe(true);
    expect(completedJobsData.has(jobId('job-b'))).toBe(true);
    expect(completedJobsData.has(jobId('job-newest'))).toBe(true);
  });

  test('CompactJob initializes completedAt inline with zero StructureID transition on ACK', () => {
    const job = createCompactJob(jobId('01900000-0000-7000-8000-000000000001'), 'q-shape', {
      name: 'shape',
      data: { ok: true },
    });
    expect(Object.prototype.hasOwnProperty.call(job, 'completedAt')).toBe(true);
    expect(job.completedAt).toBeNull();

    const jscDescribe = (jsc as unknown as { describe: (value: unknown) => string }).describe;
    const beforeDesc = jscDescribe(job);
    const beforeId = /StructureID:\s*(\d+)/.exec(beforeDesc)?.[1];
    job.completedAt = Date.now();
    const afterDesc = jscDescribe(job);
    const afterId = /StructureID:\s*(\d+)/.exec(afterDesc)?.[1];

    expect(beforeId).toBeDefined();
    expect(afterId).toBe(beforeId);
  });

  test('BatchInsertManager uses >26-row chunks and reuses cached transaction wrapper', () => {
    const db = new Database(':memory:');
    try {
      db.run(PRAGMA_SETTINGS);
      db.run(SCHEMA);
      const mgr = new BatchInsertManager(db);

      const batch1 = Array.from({ length: 200 }, (_, i) =>
        createJob(jobId(`b1-${i}`), 'q-batch', { name: 'work', data: { i } })
      );
      const batch2 = Array.from({ length: 200 }, (_, i) =>
        createJob(jobId(`b2-${i}`), 'q-batch', { name: 'work', data: { i } })
      );

      let prepareCalls = 0;
      let transactionCalls = 0;
      let maxBatchChunkRows = 0;
      const origPrepare = db.prepare.bind(db);
      const origTransaction = db.transaction.bind(db);

      (db as unknown as { prepare: typeof db.prepare }).prepare = ((sql: string) => {
        prepareCalls++;
        const rowMatches = sql.match(/\(\?, \?, \?/g);
        if (rowMatches) maxBatchChunkRows = Math.max(maxBatchChunkRows, rowMatches.length);
        return origPrepare(sql);
      }) as typeof db.prepare;
      (db as unknown as { transaction: typeof db.transaction }).transaction = ((
        ...args: Parameters<typeof db.transaction>
      ) => {
        transactionCalls++;
        return origTransaction(...args);
      }) as typeof db.transaction;

      expect(mgr.insertJobsBatch(batch1)).toEqual({ transient: [], conflicts: [] });
      const preparesAfterFirst = prepareCalls;
      expect(mgr.insertJobsBatch(batch2)).toEqual({ transient: [], conflicts: [] });

      expect(maxBatchChunkRows).toBeGreaterThanOrEqual(100);
      expect(prepareCalls).toBe(preparesAfterFirst);
      expect(transactionCalls).toBe(0);

      const count = db.query<{ c: number }, []>('SELECT COUNT(*) AS c FROM jobs').get()?.c;
      expect(count).toBe(400);
    } finally {
      db.close();
    }
  });

  test('migrates existing v38 SQLite DB to v39 adding idx_flow_failures_child idempotently', () => {
    const dbPath = tempDbPath('upgrade-v38-to-v39.db');
    const legacy = new Database(dbPath, { create: true });
    legacy.run(PRAGMA_SETTINGS);
    legacy.run(SCHEMA);
    legacy.run(MIGRATION_TABLE);
    legacy.run(`
      DROP INDEX IF EXISTS idx_flow_failures_child;
      INSERT INTO migrations(version, applied_at) VALUES (38, 0);
      INSERT INTO flow_failures(parent_id, child_id, child_queue, mode, error, created_at)
      VALUES ('p-legacy', 'c-legacy', 'q-child', 'continue', 'boom', 1000);
    `);
    legacy.close();

    const upgraded = new SqliteStorage({ path: dbPath });
    try {
      const db = (upgraded as unknown as { db: Database }).db;
      const version = db
        .query<{ version: number }, []>('SELECT MAX(version) AS version FROM migrations')
        .get()?.version;
      expect(version).toBe(SCHEMA_VERSION);
      const idx = db
        .query<{ name: string }, []>(
          "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_flow_failures_child'"
        )
        .get();
      expect(idx?.name).toBe('idx_flow_failures_child');
      const row = db
        .query<{ parent_id: string; child_id: string }, []>(
          "SELECT parent_id, child_id FROM flow_failures WHERE child_id = 'c-legacy'"
        )
        .get();
      expect(row).toEqual({ parent_id: 'p-legacy', child_id: 'c-legacy' });
    } finally {
      upgraded.close();
    }

    // Reopen must be idempotent
    const reopened = new SqliteStorage({ path: dbPath });
    reopened.close();
  });

  test('BatchInsertManager bounds remainder statement cache and isolates per-row failures', () => {
    const db = new Database(':memory:');
    try {
      db.run(PRAGMA_SETTINGS);
      db.run(SCHEMA);
      const mgr = new BatchInsertManager(db);

      // Exercise 22 distinct remainder sizes (33..54) to verify remainderCache stays bounded <= 16
      for (let size = 33; size <= 54; size++) {
        const jobs = Array.from({ length: size }, (_, i) =>
          createJob(jobId(`rem-${size}-${i}`), 'q-rem', { name: 'w', data: { i } })
        );
        expect(mgr.insertJobsBatch(jobs)).toEqual({ transient: [], conflicts: [] });
      }
      const remainderSize = (mgr as unknown as { remainderCache: Map<number, unknown> })
        .remainderCache.size;
      expect(remainderSize).toBeLessThanOrEqual(16);

      // Verify per-row constraint isolation via CHECK/NOT NULL failure on one row in a batch
      db.run(
        "CREATE TRIGGER reject_bad_job BEFORE INSERT ON jobs WHEN NEW.id = 'bad-row' BEGIN SELECT RAISE(ABORT, 'CONSTRAINT failed'); END;"
      );
      const mixed = [
        createJob(jobId('good-1'), 'q-rem', { name: 'w', data: { ok: 1 } }),
        createJob(jobId('bad-row'), 'q-rem', { name: 'w', data: { ok: 0 } }),
        createJob(jobId('good-2'), 'q-rem', { name: 'w', data: { ok: 2 } }),
      ];
      const res = mgr.insertJobsBatch(mixed);
      expect(res.conflicts.map((j) => j.id)).toEqual([jobId('bad-row')]);
      expect(res.transient).toEqual([]);
      const goodRows = db
        .query<{ id: string }, []>(
          "SELECT id FROM jobs WHERE id IN ('good-1', 'bad-row', 'good-2') ORDER BY id"
        )
        .all()
        .map((r) => r.id);
      expect(goodRows).toEqual(['good-1', 'good-2']);
    } finally {
      db.close();
    }
  });

  test('public embedded Queue + Worker KeepJobs{count:15} retains exact newest 15 jobs (memory and SQLite)', async () => {
    const runMode = async (dataPath?: string) => {
      shutdownManager();
      const qName = `keep-e2e-${dataPath ? 'sqlite' : 'mem'}-${Date.now()}`;
      const opts = dataPath ? { embedded: true, dataPath } : { embedded: true };
      const q = new Queue<{ i: number }>(qName, opts);
      let completed = 0;
      let done!: () => void;
      const allDone = new Promise<void>((resolve) => {
        done = resolve;
      });
      const w = new Worker<{ i: number }>(
        qName,
        async () => {
          if (++completed === 120) done();
          return { ok: true };
        },
        { ...opts, concurrency: 8, batchSize: 10 }
      );
      try {
        await q.addBulk(
          Array.from({ length: 120 }, (_, i) => ({
            name: 'k',
            data: { i },
            opts: { removeOnComplete: { count: 15 } },
          }))
        );
        await allDone;
        // Wait briefly for final ACK batch completion flush
        const deadline = Date.now() + 3_000;
        let counts = await q.getJobCountsAsync();
        while ((counts.active > 0 || counts.waiting > 0) && Date.now() < deadline) {
          await Bun.sleep(10);
          counts = await q.getJobCountsAsync();
        }
        expect(counts.completed).toBe(15);
        expect(counts.waiting).toBe(0);
        expect(counts.active).toBe(0);
      } finally {
        await w.close();
        await q.obliterate();
        await q.close();
        shutdownManager();
      }
    };

    await runMode(undefined);
    await runMode(tempDbPath('keep-e2e.db'));
  });
});
