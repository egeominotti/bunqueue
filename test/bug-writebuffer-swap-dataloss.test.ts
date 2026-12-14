/**
 * WriteBuffer Data Loss Bug Tests
 *
 * Verifies WriteBuffer swap/error-recovery and shutdown reporting against real
 * BatchInsertManager and real bun:sqlite persistence with genuine SQLite errors:
 *
 * 1. stop() with persistent errors reports all unpersisted jobs via onCriticalError.
 * 2. Flush error recovery preserves failed jobs ahead of newly added jobs in order.
 * 3. Exhausting max retries reports ALL buffered jobs, including those added mid-retry.
 * 4. stopGracefully() reports exact lost jobs via onCriticalError when flush fails.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createJob, jobId, type Job } from '../src/domain/types/job';
import {
  BatchInsertManager,
  WriteBuffer,
  type CriticalErrorCallback,
  type WriteBufferErrorCallback,
} from '../src/infrastructure/persistence/sqliteBatch';
import { migrateSqliteDatabase } from '../src/infrastructure/persistence/sqliteMigration';

const DISK_FULL_VOL = 'bq_swap_full_vol';
const DISK_FULL_TRIGGER = 'bq_swap_disk_full_jobs_insert';

function createTestJob(id: number): Job {
  return createJob(jobId(`swap-job-${id}`), 'test-queue', { data: { test: id } });
}

function installJobsInsertDiskFullTrigger(db: Database): void {
  removeJobsInsertDiskFullTrigger(db);
  db.run(`ATTACH DATABASE ':memory:' AS ${DISK_FULL_VOL}`);
  db.run(`CREATE TABLE ${DISK_FULL_VOL}.fill (blob BLOB)`);
  db.run(`PRAGMA ${DISK_FULL_VOL}.max_page_count = 2`);
  db.run(
    `CREATE TEMP TRIGGER ${DISK_FULL_TRIGGER} BEFORE INSERT ON jobs
     BEGIN
       INSERT INTO ${DISK_FULL_VOL}.fill VALUES (zeroblob(200000));
     END;`
  );
}

function removeJobsInsertDiskFullTrigger(db: Database): void {
  db.run(`DROP TRIGGER IF EXISTS temp.${DISK_FULL_TRIGGER}`);
  try {
    db.run(`DETACH DATABASE ${DISK_FULL_VOL}`);
  } catch {
    // Volume was not attached.
  }
}

function listPersistedJobIds(db: Database): string[] {
  return db
    .query<{ id: string }, []>('SELECT id FROM jobs ORDER BY rowid ASC')
    .all()
    .map((row) => row.id);
}

describe('WriteBuffer Data Loss Bugs', () => {
  const dirs: string[] = [];
  const dbs: Database[] = [];
  const buffers: WriteBuffer[] = [];

  function openRealBatchEnv(): { db: Database; batchManager: BatchInsertManager } {
    const dir = mkdtempSync(join(tmpdir(), 'bq-wb-swap-'));
    dirs.push(dir);
    const dbPath = join(dir, 'queue.db');
    const db = new Database(dbPath, { create: true });
    migrateSqliteDatabase(db, dbPath);
    dbs.push(db);
    return { db, batchManager: new BatchInsertManager(db) };
  }

  function trackBuffer(buffer: WriteBuffer): WriteBuffer {
    buffers.push(buffer);
    return buffer;
  }

  afterEach(() => {
    while (buffers.length > 0) buffers.pop()?.stop();
    while (dbs.length > 0) {
      const db = dbs.pop()!;
      try {
        removeJobsInsertDiskFullTrigger(db);
      } catch {
        // Ignore cleanup errors on already-closed handles.
      }
      db.close(true);
    }
    while (dirs.length > 0) rmSync(dirs.pop()!, { recursive: true, force: true });
  });

  // BUG 1 (stopGracefully() silently loses jobs when the flush fails) is checked,
  // with the exact lost ids, by the BUG 5 test at the end of this file.

  /**
   * BUG 2: stop() should report lost jobs via onCriticalError when flush persistently fails.
   */
  test('stop() should report lost jobs when flush persistently fails', () => {
    const { db, batchManager } = openRealBatchEnv();
    installJobsInsertDiskFullTrigger(db);

    const lostJobs: Job[] = [];
    const errorMessages: string[] = [];

    const onError: WriteBufferErrorCallback = (err) => {
      errorMessages.push(err.message);
    };

    const onCriticalError: CriticalErrorCallback = (jobs) => {
      lostJobs.push(...jobs);
    };

    const buffer = trackBuffer(new WriteBuffer(batchManager, 100, 60000, onError, onCriticalError));

    for (let i = 0; i < 5; i++) {
      buffer.add(createTestJob(i));
    }

    expect(buffer.pendingCount).toBe(5);

    buffer.stop();

    expect(lostJobs.length).toBe(5);
    expect(errorMessages.some((msg) => msg.includes('database or disk is full'))).toBe(true);
    expect(listPersistedJobIds(db)).toEqual([]);
  });

  /**
   * BUG 3: After flush error recovery, pendingCount and subsequent flush order
   * preserve all recovered jobs ahead of newly added jobs.
   */
  test('flush error recovery preserves all jobs in correct order', () => {
    const { db, batchManager } = openRealBatchEnv();
    installJobsInsertDiskFullTrigger(db);

    const buffer = trackBuffer(new WriteBuffer(batchManager, 100, 60000, () => {}));

    const j1 = createTestJob(1);
    const j2 = createTestJob(2);
    const j3 = createTestJob(3);
    const j4 = createTestJob(4);
    const j5 = createTestJob(5);

    buffer.add(j1);
    buffer.add(j2);
    buffer.add(j3);

    // First flush fails against real SQLite SQLITE_FULL; jobs stay pending.
    expect(buffer.flush()).toBe(0);
    expect(buffer.pendingCount).toBe(3);
    expect(listPersistedJobIds(db)).toEqual([]);

    // Add more jobs after failure.
    buffer.add(j4);
    buffer.add(j5);
    expect(buffer.pendingCount).toBe(5);

    // Clear SQLite fault; second flush persists all 5 jobs in exact order.
    removeJobsInsertDiskFullTrigger(db);
    const flushed = buffer.flush();
    expect(flushed).toBe(5);
    expect(listPersistedJobIds(db)).toEqual([
      String(j1.id),
      String(j2.id),
      String(j3.id),
      String(j4.id),
      String(j5.id),
    ]);
    expect(buffer.pendingCount).toBe(0);
  });

  /**
   * BUG 4: After max retries are exhausted, ALL buffered jobs (including any
   * newly added during the retry window) are reported via onCriticalError.
   */
  test('max retries reports ALL buffered jobs as lost, including those added during retries', () => {
    const { db, batchManager } = openRealBatchEnv();
    installJobsInsertDiskFullTrigger(db);

    let reportedLostJobs: Job[] = [];
    const onCriticalError: CriticalErrorCallback = (jobs) => {
      reportedLostJobs = [...jobs];
    };

    const buffer = trackBuffer(
      new WriteBuffer(batchManager, 100, 60000, () => {}, onCriticalError)
    );

    const j1 = createTestJob(1);
    const j2 = createTestJob(2);
    const j3 = createTestJob(3);

    buffer.add(j1);
    buffer.add(j2);

    // Run 9 failed flushes (max is 10).
    for (let i = 0; i < 9; i++) {
      expect(buffer.flush()).toBe(0);
    }
    expect(buffer.getRetryState().retryCount).toBe(9);
    expect(reportedLostJobs.length).toBe(0);

    // Add another job during the retry window.
    buffer.add(j3);

    // 10th attempt exhausts retries and invokes onCriticalError with all 3 jobs.
    expect(buffer.flush()).toBe(0);
    buffer.stop();

    expect(reportedLostJobs.length).toBe(3);
    expect(reportedLostJobs.map((j) => String(j.id)).sort()).toEqual(
      [String(j1.id), String(j2.id), String(j3.id)].sort()
    );
    expect(listPersistedJobIds(db)).toEqual([]);
  });

  /**
   * BUG 5: stopGracefully reports exact lost jobs via onCriticalError when flush fails.
   */
  test('stopGracefully reports exact lost jobs via onCriticalError when flush fails', async () => {
    const { db, batchManager } = openRealBatchEnv();
    installJobsInsertDiskFullTrigger(db);

    const lostJobs: Job[] = [];
    const onCriticalError: CriticalErrorCallback = (jobs) => {
      lostJobs.push(...jobs);
    };

    const buffer = trackBuffer(
      new WriteBuffer(batchManager, 100, 60000, () => {}, onCriticalError)
    );

    const j1 = createTestJob(1);
    const j2 = createTestJob(2);
    const j3 = createTestJob(3);
    buffer.add(j1);
    buffer.add(j2);
    buffer.add(j3);

    const result = await buffer.stopGracefully(5000);

    expect(result).toBe(0);
    expect(lostJobs.length).toBe(3);
    expect(lostJobs.map((j) => String(j.id)).sort()).toEqual(
      [String(j1.id), String(j2.id), String(j3.id)].sort()
    );
    expect(listPersistedJobIds(db)).toEqual([]);
  });
});
