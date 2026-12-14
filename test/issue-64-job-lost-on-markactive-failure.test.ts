/**
 * Test: Issue #64 follow-up — Jobs lost from queue when markActive() fails
 *
 * Reproduces the bug: when markActive() throws (e.g. disk I/O error),
 * the job has already been pop()'d from the priority queue in tryPullFromShard()
 * but moveToProcessing() throws before the worker receives the job.
 * The job is LOST from the in-memory queue — subsequent pulls return null.
 *
 * Fix: markActive() is now wrapped in try/catch (non-fatal), and pullJob()
 * has a safety net that requeues the job if moveToProcessing() fails.
 */
import { describe, it, expect, afterEach } from 'bun:test';
import type { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import type { SqliteStorage } from '../src/infrastructure/persistence/sqlite';

let tempDir = '';

function makeDbPath(): string {
  tempDir = mkdtempSync(join(tmpdir(), 'bq-issue-64-markactive-'));
  return join(tempDir, 'queue.db');
}

function getStorage(manager: QueueManager): SqliteStorage & { db: Database } {
  return (manager as unknown as { storage: SqliteStorage & { db: Database } }).storage;
}

function installActiveUpdateFullTrigger(db: Database): void {
  removeActiveUpdateFullTrigger(db);
  db.run(`ATTACH DATABASE ':memory:' AS bq_active_fault`);
  db.run(`PRAGMA bq_active_fault.max_page_count = 2`);
  db.run(`CREATE TABLE bq_active_fault.sink (blob BLOB)`);
  db.run(`CREATE TEMP TRIGGER bq_fail_mark_active
    BEFORE UPDATE ON jobs
    WHEN NEW.state = 'active'
    BEGIN
      INSERT INTO bq_active_fault.sink VALUES (zeroblob(200000));
    END`);
}

function removeActiveUpdateFullTrigger(db: Database): void {
  db.run('DROP TRIGGER IF EXISTS temp.bq_fail_mark_active');
  try {
    db.run('DETACH DATABASE bq_active_fault');
  } catch {
    // Not attached
  }
}

describe('Issue #64 follow-up: job lost when markActive fails', () => {
  let manager: QueueManager | null = null;

  afterEach(() => {
    try {
      manager?.shutdown();
    } catch {
      // Cleanup still removes any database files after a shutdown failure.
    }
    manager = null;
    if (tempDir) {
      rmSync(tempDir, { recursive: true, force: true });
      tempDir = '';
    }
  });

  it('job should be recoverable after markActive() throws', async () => {
    manager = new QueueManager({ dataPath: makeDbPath() });
    const storage = getStorage(manager);
    const queue = 'test-markactive-fail';

    const job = await manager.push(queue, { name: 'test-job', data: { x: 1 } });
    expect(job).toBeDefined();

    const countsBefore = manager.getQueueJobCounts(queue);
    expect(countsBefore.waiting).toBe(1);

    expect(storage.getDiskFullStatus().since).toBeNull();
    installActiveUpdateFullTrigger(storage.db);
    let pulledJob;
    try {
      // Pull — real SQLITE_FULL in markActive is caught inside moveToProcessing (non-fatal)
      // so the pull should succeed and return the job.
      pulledJob = await manager.pull(queue, 0);
    } finally {
      removeActiveUpdateFullTrigger(storage.db);
    }

    expect(storage.getDiskFullStatus().since).not.toBeNull();
    expect(pulledJob).not.toBeNull();
    expect(pulledJob!.id).toBe(job.id);
  });

  it('batch pull: all jobs should be pulled even if markActive() throws', async () => {
    manager = new QueueManager({ dataPath: makeDbPath() });
    const storage = getStorage(manager);
    const queue = 'test-batch-markactive-fail';

    for (let i = 0; i < 5; i++) {
      await manager.push(queue, { name: `job-${i}`, data: { i } });
    }

    expect(manager.getQueueJobCounts(queue).waiting).toBe(5);
    expect(storage.getDiskFullStatus().since).toBeNull();

    // Real SQLITE_FULL trigger fires on both markActiveBatch and its scalar markActive fallback.
    installActiveUpdateFullTrigger(storage.db);
    let pulled;
    try {
      pulled = await manager.pullBatch(queue, 5, 0);
    } finally {
      removeActiveUpdateFullTrigger(storage.db);
    }

    expect(storage.getDiskFullStatus().since).not.toBeNull();
    expect(pulled.length).toBe(5);
    expect(manager.getQueueJobCounts(queue).waiting).toBe(0);
  });

  it('durable job: pull succeeds and job is in processing despite markActive failure', async () => {
    manager = new QueueManager({ dataPath: makeDbPath() });
    const storage = getStorage(manager);
    const queue = 'test-desync';

    const job = await manager.push(queue, {
      name: 'durable-job',
      data: { important: true },
      durable: true,
    });

    expect(storage.getDiskFullStatus().since).toBeNull();
    installActiveUpdateFullTrigger(storage.db);
    let pulled;
    try {
      pulled = await manager.pull(queue, 0);
    } finally {
      removeActiveUpdateFullTrigger(storage.db);
    }

    expect(storage.getDiskFullStatus().since).not.toBeNull();
    expect(storage.getJobStateRaw(job.id)).toBe('waiting');
    expect(pulled).not.toBeNull();
    expect(pulled!.id).toBe(job.id);

    const state = await manager.getJobState(job.id);
    expect(state).toBe('active');
  });
});
