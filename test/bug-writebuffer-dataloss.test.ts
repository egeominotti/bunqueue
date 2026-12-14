/**
 * WriteBuffer Data Loss Tests
 *
 * These tests verify the fixes for data loss bugs in WriteBuffer against real
 * BatchInsertManager and real bun:sqlite persistence with genuine SQLite errors.
 *
 * Fixed bugs:
 * 1. Persistent errors: Now has exponential backoff and max retry limit
 * 2. Shutdown without flush: stop() now flushes pending jobs
 * 3. Error callback: Now includes retry count and backoff information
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
import {
  installPoisonJobIdAbortTrigger,
  removeJobsInsertAbortTrigger,
} from './support/real-sqlite-fault';

const DISK_FULL_VOL = 'bq_wb_full_vol';
const DISK_FULL_TRIGGER = 'bq_wb_disk_full_jobs_insert';

function createTestJob(id: number, queue = 'test-queue'): Job {
  return createJob(jobId(`wb-job-${id}`), queue, { data: { test: id } });
}

/** Force every INSERT into `jobs` to fail inside SQLite with a real SQLITE_FULL error. */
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

/** Remove the active SQLITE_FULL trigger and detach its overflow volume. */
function removeJobsInsertDiskFullTrigger(db: Database): void {
  db.run(`DROP TRIGGER IF EXISTS temp.${DISK_FULL_TRIGGER}`);
  try {
    db.run(`DETACH DATABASE ${DISK_FULL_VOL}`);
  } catch {
    // Volume was not attached.
  }
}

function countPersistedJobs(db: Database): number {
  return db.query<{ count: number }, []>('SELECT COUNT(*) AS count FROM jobs').get()?.count ?? 0;
}

function listPersistedJobIds(db: Database): string[] {
  return db
    .query<{ id: string }, []>('SELECT id FROM jobs ORDER BY rowid ASC')
    .all()
    .map((row) => row.id);
}

describe('WriteBuffer Fixes', () => {
  const dirs: string[] = [];
  const dbs: Database[] = [];
  const buffers: WriteBuffer[] = [];

  function openRealBatchEnv(): { db: Database; batchManager: BatchInsertManager } {
    const dir = mkdtempSync(join(tmpdir(), 'bq-wb-dataloss-'));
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
        removeJobsInsertAbortTrigger(db);
      } catch {
        // Ignore cleanup errors on already-closed handles.
      }
      db.close(true);
    }
    while (dirs.length > 0) rmSync(dirs.pop()!, { recursive: true, force: true });
  });

  describe('Fix 1: Exponential Backoff and Retry Limit', () => {
    test('backoff increases exponentially on each failure', async () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      const flushTimes: number[] = [];
      const reportedBackoffs: number[] = [];
      const buffer = trackBuffer(
        new WriteBuffer(batchManager, 100, 10000, (_err, _count, retryInfo) => {
          flushTimes.push(Date.now());
          if (retryInfo) reportedBackoffs.push(retryInfo.nextBackoffMs);
        })
      );

      buffer.add(createTestJob(1));
      expect(buffer.flush()).toBe(0);

      // Wait for 3 automatic backoff retries (200ms, 400ms, 800ms = ~1400ms total).
      const deadline = Date.now() + 4000;
      while (flushTimes.length < 4 && Date.now() < deadline) {
        await Bun.sleep(25);
      }

      expect(flushTimes.length).toBeGreaterThanOrEqual(4);
      expect(reportedBackoffs.slice(0, 4)).toEqual([200, 400, 800, 1600]);

      const intervals: number[] = [];
      for (let i = 1; i < flushTimes.length; i++) {
        intervals.push(flushTimes[i] - flushTimes[i - 1]);
      }

      expect(intervals.length).toBeGreaterThanOrEqual(3);
      expect(intervals[2]).toBeGreaterThan(intervals[0] * 1.5);
      expect(intervals[2]).toBeGreaterThan(intervals[1]);
      expect(countPersistedJobs(db)).toBe(0);
    });

    test('max retries limit is enforced', () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      let errorCount = 0;
      let criticalErrorCalled = false;
      let lostJobCount = 0;
      let criticalAttempts = 0;
      let criticalMessage = '';

      const onError: WriteBufferErrorCallback = () => {
        errorCount++;
      };

      const onCriticalError: CriticalErrorCallback = (jobs, error, attempts) => {
        criticalErrorCalled = true;
        lostJobCount = jobs.length;
        criticalAttempts = attempts;
        criticalMessage = error.message;
      };

      const buffer = trackBuffer(
        new WriteBuffer(batchManager, 100, 10000, onError, onCriticalError)
      );

      buffer.add(createTestJob(1));
      buffer.add(createTestJob(2));

      for (let i = 0; i < 15; i++) {
        buffer.flush();
        if (criticalErrorCalled) break;
      }

      buffer.stop();

      expect(criticalErrorCalled).toBe(true);
      expect(lostJobCount).toBe(2);
      expect(errorCount).toBe(10); // Default max retries
      expect(criticalAttempts).toBe(10);
      expect(criticalMessage).toContain('database or disk is full');
      expect(buffer.pendingCount).toBe(0);
      expect(countPersistedJobs(db)).toBe(0);
    });

    test('retry state resets on successful flush', () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      const buffer = trackBuffer(new WriteBuffer(batchManager, 100, 10000, () => {}));

      const job1 = createTestJob(1);
      const job2 = createTestJob(2);
      buffer.add(job1);

      // Fail a few times against real SQLite SQLITE_FULL
      for (let i = 0; i < 3; i++) {
        expect(buffer.flush()).toBe(0);
      }

      const stateAfterFailures = buffer.getRetryState();
      expect(stateAfterFailures.retryCount).toBe(3);
      expect(countPersistedJobs(db)).toBe(0);

      removeJobsInsertDiskFullTrigger(db);
      buffer.add(job2);
      expect(buffer.flush()).toBe(2);

      const stateAfterSuccess = buffer.getRetryState();
      expect(stateAfterSuccess.retryCount).toBe(0);
      expect(stateAfterSuccess.lastError).toBeNull();
      expect(buffer.pendingCount).toBe(0);
      expect(listPersistedJobIds(db)).toEqual([String(job1.id), String(job2.id)]);
    });
  });

  describe('Fix 2: Graceful Shutdown', () => {
    test('stop() flushes pending jobs', () => {
      const { db, batchManager } = openRealBatchEnv();
      const buffer = trackBuffer(new WriteBuffer(batchManager, 100, 10000, () => {}));

      const j1 = createTestJob(1);
      const j2 = createTestJob(2);
      const j3 = createTestJob(3);
      buffer.add(j1);
      buffer.add(j2);
      buffer.add(j3);

      buffer.stop();

      expect(buffer.pendingCount).toBe(0);
      expect(listPersistedJobIds(db)).toEqual([String(j1.id), String(j2.id), String(j3.id)]);
    });

    test('stopGracefully() returns number of flushed jobs', async () => {
      const { db, batchManager } = openRealBatchEnv();
      const buffer = trackBuffer(new WriteBuffer(batchManager, 100, 10000, () => {}));

      for (let i = 0; i < 10; i++) {
        buffer.add(createTestJob(i));
      }

      const result = await buffer.stopGracefully(5000);

      expect(result).toBe(10);
      expect(buffer.pendingCount).toBe(0);
      expect(countPersistedJobs(db)).toBe(10);
    });

    test('stopGracefully() returns 0 when buffer is empty', async () => {
      const { db, batchManager } = openRealBatchEnv();
      const buffer = trackBuffer(new WriteBuffer(batchManager, 100, 10000, () => {}));

      const result = await buffer.stopGracefully();

      expect(result).toBe(0);
      expect(countPersistedJobs(db)).toBe(0);
    });
  });

  describe('Fix 3: Enhanced Error Callback', () => {
    test('error callback receives retry information', () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      const errorInfos: { retryCount: number; nextBackoffMs: number; maxRetries: number }[] = [];

      const onError: WriteBufferErrorCallback = (_err, _jobCount, retryInfo) => {
        if (retryInfo) {
          errorInfos.push(retryInfo);
        }
      };

      const buffer = trackBuffer(new WriteBuffer(batchManager, 100, 10000, onError));

      buffer.add(createTestJob(1));

      for (let i = 0; i < 3; i++) {
        expect(buffer.flush()).toBe(0);
      }

      expect(errorInfos.length).toBe(3);

      expect(errorInfos[0].retryCount).toBe(1);
      expect(errorInfos[1].retryCount).toBe(2);
      expect(errorInfos[2].retryCount).toBe(3);

      expect(errorInfos[1].nextBackoffMs).toBeGreaterThan(errorInfos[0].nextBackoffMs);
      expect(errorInfos[2].nextBackoffMs).toBeGreaterThan(errorInfos[1].nextBackoffMs);

      expect(errorInfos[0].maxRetries).toBe(10);
      expect(countPersistedJobs(db)).toBe(0);
    });

    test('getRetryState() exposes current retry state for monitoring', () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      const buffer = trackBuffer(new WriteBuffer(batchManager, 100, 10000, () => {}));

      buffer.add(createTestJob(1));

      // Initial state
      let state = buffer.getRetryState();
      expect(state.retryCount).toBe(0);
      expect(state.lastError).toBeNull();

      // After real SQLite failure
      expect(buffer.flush()).toBe(0);

      state = buffer.getRetryState();
      expect(state.retryCount).toBe(1);
      expect(state.lastError).not.toBeNull();
      expect(state.lastError?.message).toContain('database or disk is full');
    });
  });

  describe('Backward Compatibility', () => {
    test('old onError signature still works', () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      let errorCalled = false;

      // Using the old signature without retryInfo
      const onError = (err: Error, jobCount: number) => {
        errorCalled = true;
        expect(err.message).toContain('database or disk is full');
        expect(jobCount).toBe(1);
      };

      const buffer = trackBuffer(new WriteBuffer(batchManager, 100, 10000, onError));

      buffer.add(createTestJob(1));
      expect(buffer.flush()).toBe(0);
      expect(errorCalled).toBe(true);
    });
  });

  describe('Per-Row Failure Isolation', () => {
    test('isolates a poison job while persisting healthy siblings in the same batch', () => {
      const { db, batchManager } = openRealBatchEnv();
      const errors: Array<{ message: string; jobCount: number }> = [];
      const buffer = trackBuffer(
        new WriteBuffer(batchManager, 100, 60_000, (err, jobCount) => {
          errors.push({ message: err.message, jobCount });
        })
      );

      const good1 = createTestJob(1);
      const poison = createTestJob(2);
      const good2 = createTestJob(3);

      installPoisonJobIdAbortTrigger(db, String(poison.id), 'Simulated poison job constraint');

      buffer.add(good1);
      buffer.add(poison);
      buffer.add(good2);

      const persisted = buffer.flush();

      expect(persisted).toBe(2);
      expect(buffer.pendingCount).toBe(0);
      expect(buffer.getRetryState().retryCount).toBe(0);
      expect(listPersistedJobIds(db)).toEqual([String(good1.id), String(good2.id)]);
      expect(errors).toEqual([{ message: 'Simulated poison job constraint', jobCount: 1 }]);
    });
  });

  describe('Concurrent Operations', () => {
    test('automatic flush triggers respect an outstanding retry backoff', () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      let errorCalls = 0;
      let criticalLosses = 0;
      const buffer = trackBuffer(
        new WriteBuffer(
          batchManager,
          1,
          60_000,
          () => {
            errorCalls++;
          },
          () => {
            criticalLosses++;
          }
        )
      );

      buffer.add(createTestJob(1));
      expect(errorCalls).toBe(1);
      expect(buffer.getRetryState().retryCount).toBe(1);

      buffer.addBatch(Array.from({ length: 12 }, (_, index) => createTestJob(index + 2)));
      buffer.withDeferredAutoFlush(() => {
        buffer.add(createTestJob(20));
      });

      expect(errorCalls).toBe(1);
      expect(buffer.getRetryState().retryCount).toBe(1);
      expect(buffer.pendingCount).toBe(14);
      expect(criticalLosses).toBe(0);
      expect(countPersistedJobs(db)).toBe(0);
    });

    test('an explicit successful flush clears the obsolete retry backoff', () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      let errorCalls = 0;
      let successCalls = 0;
      const buffer = trackBuffer(
        new WriteBuffer(
          batchManager,
          1,
          60_000,
          () => {
            errorCalls++;
          },
          undefined,
          () => {
            successCalls++;
          }
        )
      );

      const job1 = createTestJob(1);
      const job2 = createTestJob(2);
      buffer.add(job1);
      expect(errorCalls).toBe(1);
      expect(successCalls).toBe(0);

      removeJobsInsertDiskFullTrigger(db);
      expect(buffer.flush()).toBe(1);
      expect(successCalls).toBe(1);

      buffer.add(job2);
      expect(successCalls).toBe(2);
      expect(buffer.pendingCount).toBe(0);
      expect(listPersistedJobIds(db)).toEqual([String(job1.id), String(job2.id)]);
    });

    test('removing the last failed job clears its obsolete retry backoff', () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      let errorCalls = 0;
      let successCalls = 0;
      const buffer = trackBuffer(
        new WriteBuffer(
          batchManager,
          1,
          60_000,
          () => {
            errorCalls++;
          },
          undefined,
          () => {
            successCalls++;
          }
        )
      );

      const failed = createTestJob(1);
      buffer.add(failed);
      expect(errorCalls).toBe(1);
      buffer.removePending(failed.id);
      expect(buffer.pendingCount).toBe(0);
      expect(buffer.getRetryState().retryCount).toBe(0);

      removeJobsInsertDiskFullTrigger(db);
      const next = createTestJob(2);
      buffer.add(next);
      expect(successCalls).toBe(1);
      expect(buffer.pendingCount).toBe(0);
      expect(listPersistedJobIds(db)).toEqual([String(next.id)]);
    });

    test('removing the last failed queue clears its obsolete retry backoff', () => {
      const { db, batchManager } = openRealBatchEnv();
      installJobsInsertDiskFullTrigger(db);

      let errorCalls = 0;
      let successCalls = 0;
      const buffer = trackBuffer(
        new WriteBuffer(
          batchManager,
          1,
          60_000,
          () => {
            errorCalls++;
          },
          undefined,
          () => {
            successCalls++;
          }
        )
      );

      const failed = createTestJob(1);
      buffer.add(failed);
      expect(errorCalls).toBe(1);
      expect(buffer.removePendingForQueue(failed.queue)).toEqual([failed.id]);
      expect(buffer.pendingCount).toBe(0);
      expect(buffer.getRetryState().retryCount).toBe(0);

      removeJobsInsertDiskFullTrigger(db);
      const next = createTestJob(2);
      buffer.add(next);
      expect(successCalls).toBe(1);
      expect(buffer.pendingCount).toBe(0);
      expect(listPersistedJobIds(db)).toEqual([String(next.id)]);
    });

    test('nested auto-flush deferrals coalesce one oversized admission batch', () => {
      const { db, batchManager } = openRealBatchEnv();
      let flushCount = 0;
      const buffer = trackBuffer(
        new WriteBuffer(
          batchManager,
          3,
          60_000,
          () => {},
          undefined,
          () => {
            flushCount++;
          }
        )
      );

      const j1 = createTestJob(1);
      const j2 = createTestJob(2);
      const j3 = createTestJob(3);
      const j4 = createTestJob(4);

      buffer.withDeferredAutoFlush(() => {
        buffer.add(j1);
        buffer.withDeferredAutoFlush(() => {
          buffer.add(j2);
          buffer.add(j3);
        });
        expect(flushCount).toBe(0);
        expect(countPersistedJobs(db)).toBe(0);
        buffer.add(j4);
      });

      expect(flushCount).toBe(1);
      expect(buffer.pendingCount).toBe(0);
      expect(listPersistedJobIds(db)).toEqual([
        String(j1.id),
        String(j2.id),
        String(j3.id),
        String(j4.id),
      ]);
    });

    test('a deferred batch below the threshold remains buffered and queryable', () => {
      const { db, batchManager } = openRealBatchEnv();
      const buffer = trackBuffer(new WriteBuffer(batchManager, 5, 60_000, () => {}));

      const j1 = createTestJob(1, 'test-queue');
      const j2 = createTestJob(2, 'other-queue');

      buffer.withDeferredAutoFlush(() => {
        buffer.add(j1);
        buffer.add(j2);
      });

      expect(buffer.pendingCount).toBe(2);
      expect(countPersistedJobs(db)).toBe(0);
      expect(buffer.getPendingJobs('test-queue').map((job) => job.id)).toEqual([j1.id]);
      expect(buffer.getPendingJobs('other-queue').map((job) => job.id)).toEqual([j2.id]);
    });

    test('deferred execution preserves an explicitly thrown undefined value', () => {
      const { batchManager } = openRealBatchEnv();
      const buffer = trackBuffer(new WriteBuffer(batchManager, 5, 60_000, () => {}));
      let escaped = false;

      try {
        buffer.withDeferredAutoFlush(() => {
          throw undefined;
        });
      } catch (error) {
        escaped = true;
        expect(error).toBeUndefined();
      }
      expect(escaped).toBe(true);
    });

    test('concurrent add during flush still works correctly', () => {
      const { db, batchManager } = openRealBatchEnv();
      let flushCount = 0;

      const buffer = trackBuffer(
        new WriteBuffer(
          batchManager,
          5,
          60_000,
          () => {},
          undefined,
          () => {
            flushCount++;
          }
        )
      );

      for (let i = 0; i < 5; i++) {
        buffer.add(createTestJob(i));
      }

      buffer.add(createTestJob(100));

      expect(flushCount).toBe(1);
      expect(countPersistedJobs(db)).toBe(5);
      expect(buffer.pendingCount).toBe(1);
    });
  });
});
