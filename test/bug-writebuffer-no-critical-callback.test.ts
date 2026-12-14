/**
 * Regression: SqliteStorage must wire a critical-loss callback into its
 * WriteBuffer so jobs that hit max retries are surfaced for ops recovery.
 *
 * Uses a real SqliteStorage, real WriteBuffer, real BatchInsertManager, and a
 * genuine SQLite SQLITE_FULL fault on `jobs` inserts so critical-loss records,
 * DLQ fallback persistence, and user callbacks execute end-to-end.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import type { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createJob, jobId, type Job } from '../src/domain/types/job';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';

const DISK_FULL_VOL = 'bq_crit_full_vol';
const DISK_FULL_TRIGGER = 'bq_crit_disk_full_jobs_insert';

function createTestJob(id: number): Job {
  return createJob(jobId(`crit-loss-${id}`), 'q', { data: { i: id } });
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

function exhaustWriteBufferRetries(storage: SqliteStorage): void {
  for (let i = 0; i < 11; i++) {
    try {
      storage.flushWriteBuffer();
    } catch {
      // Attempts 1..9 keep jobs pending and throw from flushWriteBuffer().
    }
  }
}

describe('WriteBuffer critical-loss handling at SqliteStorage', () => {
  const dirs: string[] = [];
  const storages: SqliteStorage[] = [];

  function tempDb(): string {
    const dir = mkdtempSync(join(tmpdir(), 'bq-crit-loss-'));
    dirs.push(dir);
    return join(dir, 'queue.db');
  }

  afterEach(() => {
    while (storages.length > 0) {
      const storage = storages.pop()!;
      try {
        removeJobsInsertDiskFullTrigger((storage as unknown as { db: Database }).db);
      } catch {
        // Ignore if already closed.
      }
      storage.close();
    }
    while (dirs.length > 0) rmSync(dirs.pop()!, { recursive: true, force: true });
  });

  // WriteBuffer itself reporting every buffered job after the last retry is in
  // bug-writebuffer-swap-dataloss.test.ts.
  test('SqliteStorage exposes critical-loss records when WriteBuffer drops jobs', () => {
    const storage = new SqliteStorage({
      path: tempDb(),
      writeBufferSize: 1000,
      writeBufferFlushMs: 60_000,
    });
    storages.push(storage);

    const db = (storage as unknown as { db: Database }).db;
    installJobsInsertDiskFullTrigger(db);

    const job1 = createTestJob(1);
    const job2 = createTestJob(2);
    storage.insertJob(job1);
    storage.insertJob(job2);

    exhaustWriteBufferRetries(storage);

    const losses = storage.getCriticalLosses();
    expect(losses.length).toBe(1);
    expect(losses[0].jobs.map((j) => j.id)).toEqual([job1.id, job2.id]);
    expect(losses[0].error).toContain('database or disk is full');
    expect(losses[0].attempts).toBe(10);
    expect(storage.diskFull).toBe(true);
    expect(storage.getJob(job1.id)).toBeNull();
    expect(storage.getJob(job2.id)).toBeNull();
  });

  test('user-supplied onCriticalLoss callback receives the dropped jobs', () => {
    const captured: Array<{ jobs: Job[]; error: Error; attempts: number }> = [];

    const storage = new SqliteStorage({
      path: tempDb(),
      writeBufferSize: 1000,
      writeBufferFlushMs: 60_000,
      onCriticalLoss: (jobs, error, attempts) => {
        captured.push({ jobs, error, attempts });
      },
    });
    storages.push(storage);

    const db = (storage as unknown as { db: Database }).db;
    installJobsInsertDiskFullTrigger(db);

    const job = createTestJob(42);
    storage.insertJob(job);

    exhaustWriteBufferRetries(storage);

    expect(captured.length).toBe(1);
    expect(captured[0].jobs.length).toBe(1);
    expect(captured[0].jobs[0].id).toBe(job.id);
    expect(captured[0].error.message).toContain('database or disk is full');
    expect(captured[0].attempts).toBe(10);
  });
});
