/**
 * Pins the ACK completion and telemetry write behavior of 2.9.11 on failure
 * paths (full disk for still-buffered jobs, unserializable results, a closed
 * storage, a rolled-back obliteration, payload mutation, the backup boundary).
 * Any future write-path optimization (grouping, deferring) must keep these
 * outcomes. Each expectation is the output of c43442c9 (2.9.11 + docs).
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { EventType } from '../src/domain/types/queue';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import {
  installSqliteFullJobsTrigger,
  removeSqliteFullJobsTrigger,
} from './support/real-sqlite-fault';

const directories: string[] = [];

afterEach(() => {
  for (const directory of directories.splice(0)) {
    rmSync(directory, { recursive: true, force: true });
  }
});

function tempPath(): string {
  const directory = mkdtempSync(join(tmpdir(), 'bunqueue-write-equivalence-'));
  directories.push(directory);
  return join(directory, 'queue.db');
}

const nextTurn = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

// Internal handles used to inspect storage and install real SQLite triggers.
type Internals = {
  storage: Omit<SqliteStorage, 'writeBuffer'> & {
    db: Database;
    writeBuffer: {
      timer: ReturnType<typeof setInterval> | null;
      flush: () => number;
    };
    getBufferedJobState: (id: unknown) => string | null;
  };
  jobIndex: Map<unknown, { type: string }>;
};

function installSqliteFullResultsTrigger(db: Database): void {
  removeSqliteFullResultsTrigger(db);
  db.run(`ATTACH DATABASE ':memory:' AS bq_res_full_fault`);
  db.run(`PRAGMA bq_res_full_fault.max_page_count = 2`);
  db.run(`CREATE TABLE bq_res_full_fault.sink (blob BLOB)`);
  db.run(`CREATE TEMP TRIGGER bq_test_full_results_insert
    BEFORE INSERT ON job_results
    BEGIN
      INSERT INTO bq_res_full_fault.sink VALUES (zeroblob(200000));
    END`);
}

function removeSqliteFullResultsTrigger(db: Database): void {
  db.run('DROP TRIGGER IF EXISTS temp.bq_test_full_results_insert');
  try {
    db.run('DETACH DATABASE bq_res_full_fault');
  } catch {
    // Not attached
  }
}

/**
 * Jobs stay in the write buffer (inserts fail as on a full disk), then every
 * result write fails. 2.9.11 leaves them active, so a restart runs them again.
 */
async function ackBufferedWithFailingResults(mode: 'scalar' | 'batch') {
  const manager = new QueueManager({ dataPath: tempPath() });
  const internals = manager as unknown as Internals;
  const storage = internals.storage;
  const db = storage.db;
  if (storage.writeBuffer.timer) clearInterval(storage.writeBuffer.timer);
  storage.writeBuffer.timer = null;
  installSqliteFullJobsTrigger(db);
  try {
    const count = mode === 'batch' ? 6 : 1;
    for (let index = 0; index < count; index++) await manager.push('q', { data: { index } });
    try {
      storage.writeBuffer.flush();
    } catch {
      // The real SQLITE_FULL trigger keeps the jobs buffered.
    }
    const jobs =
      mode === 'batch' ? await manager.pullBatch('q', count) : [(await manager.pull('q'))!];
    installSqliteFullResultsTrigger(db);
    let threw = false;
    try {
      if (mode === 'batch') {
        await manager.ackBatchWithResults(jobs.map((job) => ({ id: job.id, result: { r: 1 } })));
      } else {
        await manager.ack(jobs[0].id, { r: 1 });
      }
    } catch {
      threw = true;
    }
    const buffered = jobs.map((job) => storage.getBufferedJobState(job.id));
    removeSqliteFullResultsTrigger(db);
    removeSqliteFullJobsTrigger(db);
    storage.flushWriteBuffer();
    return {
      threw,
      buffered,
      persisted: jobs.map((job) => storage.getJobStateRaw(job.id)),
      results: jobs.map((job) => storage.getResult(job.id)),
      jobIndex: jobs.map((job) => internals.jobIndex.get(job.id)?.type),
    };
  } finally {
    removeSqliteFullResultsTrigger(db);
    removeSqliteFullJobsTrigger(db);
    manager.shutdown();
  }
}

describe('completion writes keep 2.9.11 failure behavior', () => {
  test('a failed result write never persists a buffered job as completed (scalar)', async () => {
    expect(await ackBufferedWithFailingResults('scalar')).toEqual({
      threw: true,
      buffered: ['active'],
      persisted: ['active'],
      results: [null],
      jobIndex: ['processing'],
    });
  });

  test('a failed result write never persists buffered jobs as completed (batch)', async () => {
    expect(await ackBufferedWithFailingResults('batch')).toEqual({
      threw: true,
      buffered: Array(6).fill('active'),
      persisted: Array(6).fill('active'),
      results: Array(6).fill(null),
      jobIndex: Array(6).fill('processing'),
    });
  });

  test('an unserializable result fails before the job index moves', async () => {
    const manager = new QueueManager({ dataPath: tempPath() });
    const internals = manager as unknown as Internals;
    try {
      await manager.push('q', { data: { i: 1 } });
      const job = (await manager.pull('q'))!;
      const circular: Record<string, unknown> = { a: 1 };
      circular.self = circular;
      await expect(manager.ack(job.id, circular)).rejects.toThrow();
      expect(internals.jobIndex.get(job.id)?.type).toBe('processing');
      expect(internals.storage.getJobStateRaw(job.id)).toBe('active');
    } finally {
      manager.shutdown();
    }
  });

  test('an ACK after storage.close() writes and fails exactly as 2.9.11 did', async () => {
    const path = tempPath();
    const manager = new QueueManager({ dataPath: path });
    const internals = manager as unknown as Internals;
    await manager.push('q', { data: { i: 1 }, durable: true });
    const job = (await manager.pull('q'))!;
    await new Promise((resolve) => setTimeout(resolve, 20));
    internals.storage.close();
    await expect(manager.ack(job.id, { r: 1 })).rejects.toThrow('Cannot use a closed database');
    expect(internals.jobIndex.get(job.id)?.type).toBe('completed');
    const reader = new Database(path, { readonly: true });
    try {
      expect(reader.query('SELECT state FROM jobs WHERE id = ?').get(String(job.id))).toEqual({
        state: 'completed',
      });
      expect(
        reader.query('SELECT COUNT(*) AS c FROM job_results WHERE job_id = ?').get(String(job.id))
      ).toEqual({ c: 1 });
    } finally {
      reader.close();
    }
  });

  test('a completed row always has its result row when the worker returned one', async () => {
    const path = tempPath();
    const manager = new QueueManager({ dataPath: path });
    const db = (manager as unknown as { storage: { db: Database } }).storage.db;
    const guard = `WHEN NEW.state = 'completed' AND NEW.queue = 'invariant'
      AND NOT EXISTS (SELECT 1 FROM job_results WHERE job_id = NEW.id)
      BEGIN SELECT RAISE(ABORT, 'completed before its result'); END`;
    db.run(`CREATE TRIGGER result_first_update BEFORE UPDATE OF state ON jobs ${guard}`);
    db.run(`CREATE TRIGGER result_first_insert BEFORE INSERT ON jobs ${guard}`);
    try {
      for (const durable of [true, false]) {
        for (const size of [1, 3, 8]) {
          await manager.pushBatch(
            'invariant',
            Array.from({ length: size }, (_, index) => ({ data: { index }, durable }))
          );
          const jobs = await manager.pullBatch('invariant', size);
          if (size === 1) await manager.ack(jobs[0].id, { only: true });
          else
            await manager.ackBatchWithResults(
              jobs.map((job) => ({ id: job.id, result: { id: job.id } }))
            );
          manager.flushPersistence();
          for (const job of jobs) {
            expect(db.query('SELECT state FROM jobs WHERE id = ?').get(job.id)).toEqual({
              state: 'completed',
            });
          }
        }
      }
    } finally {
      manager.shutdown();
    }
  });
});

describe('telemetry writes keep 2.9.11 behavior', () => {
  const event = (queue: string, jobId: string, data?: unknown) => ({
    eventType: EventType.Completed,
    queue,
    jobId,
    timestamp: Date.now(),
    data,
  });

  test("a rolled-back queue deletion keeps other queues' events and counts", async () => {
    const storage = new SqliteStorage({ path: tempPath() });
    const db = (storage as unknown as { db: Database }).db;
    const count = (queue: string) =>
      db
        .query<{ count: number }, [string]>('SELECT count FROM queue_event_counts WHERE queue = ?')
        .get(queue)?.count ?? 0;
    db.run(`INSERT INTO queue_state (name) VALUES ('victim')`);
    db.run(`CREATE TRIGGER fail_victim BEFORE DELETE ON queue_state WHEN OLD.name = 'victim'
      BEGIN SELECT RAISE(ABORT, 'simulated failure after telemetry delete'); END`);
    try {
      storage.recordQueueEvent(event('other', 'a'), 1, 10);
      expect(() => storage.deleteJobsForQueue('victim', new Set(), 10)).toThrow();
      await nextTurn();
      expect(count('other')).toBe(1);
      storage.recordQueueEvent(event('other', 'b'), 1, 10);
      await nextTurn();
      expect(count('other')).toBe(1);
      expect(storage.getQueueMetrics('other', 'completed', 10).meta.count).toBe(2);
    } finally {
      storage.close();
    }
  });

  test('event counts and terminal metrics commit synchronously without storing payload rows', async () => {
    const storage = new SqliteStorage({ path: tempPath() });
    const db = (storage as unknown as { db: Database }).db;
    const result = { status: 'done' };
    try {
      storage.recordQueueEvent(event('q', 'j1', result), 100, 10);
      await Promise.resolve();
      result.status = 'MUTATED';
      await nextTurn();
      const row = db
        .query<{ count: number }, []>("SELECT count FROM queue_event_counts WHERE queue = 'q'")
        .get();
      expect(row?.count).toBe(1);
      expect(storage.getQueueMetrics('q', 'completed', 10).meta.count).toBe(1);
    } finally {
      storage.close();
    }
  });

  test('flushPersistence (backup boundary) also writes pending telemetry', async () => {
    const path = tempPath();
    const manager = new QueueManager({ dataPath: path });
    try {
      await manager.push('backup-boundary', { data: { i: 1 }, durable: true });
      manager.flushPersistence();
      const reader = new Database(path, { readonly: true });
      try {
        const row = reader
          .query<{ count: number }, []>(
            "SELECT count FROM queue_event_counts WHERE queue = 'backup-boundary'"
          )
          .get();
        expect(row?.count).toBe(1);
      } finally {
        reader.close();
      }
    } finally {
      manager.shutdown();
    }
  });
});
