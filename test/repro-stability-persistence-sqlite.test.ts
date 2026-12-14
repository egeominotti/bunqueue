/**
 * Wave 3 pure stability regressions — SQLite persistence crash-safety, durability, pagination and serialization.
 * Covers W3-01, W3-02, W3-03, W3-04, W3-05, W3-06, W3-07.
 */

import { describe, test, expect, afterEach } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { BatchInsertManager, WriteBuffer } from '../src/infrastructure/persistence/sqliteBatch';
import { migrateSqliteDatabase } from '../src/infrastructure/persistence/sqliteMigration';
import {
  isCorruptDependsOn,
  pack,
  reconstructDlqEntry,
  rowToJob,
} from '../src/infrastructure/persistence/sqliteSerializer';
import type { DbJob } from '../src/infrastructure/persistence/statements';
import { createDlqEntry, FailureReason, type DlqEntry } from '../src/domain/types/dlq';
import { createJob, jobId, type Job } from '../src/domain/types/job';

function makeJob(id: string, queue = 'w3-q'): Job {
  return createJob(jobId(id), queue, { data: { id } });
}

describe('Wave 3 Stability: SQLite persistence and serialization', () => {
  const dirs: string[] = [];
  const storages: SqliteStorage[] = [];
  const managers: QueueManager[] = [];
  const dbs: Database[] = [];
  const buffers: WriteBuffer[] = [];

  function tempDb(): string {
    const dir = mkdtempSync(join(tmpdir(), 'bq-w3-sqlite-'));
    dirs.push(dir);
    return join(dir, 'queue.db');
  }

  afterEach(() => {
    while (buffers.length > 0) buffers.pop()?.stop();
    while (managers.length > 0) managers.pop()?.shutdown();
    while (storages.length > 0) {
      const storage = storages.pop()!;
      if (!storage.isClosed) {
        try {
          (storage as unknown as { db: Database }).db.run('PRAGMA query_only = OFF');
        } catch {
          // Ignore if already closed.
        }
        storage.close();
      }
    }
    while (dbs.length > 0) dbs.pop()?.close(true);
    while (dirs.length > 0) rmSync(dirs.pop()!, { recursive: true, force: true });
  });

  test('W3-01: writeBuffer pending jobs survive failed safeWrite in delete, DLQ and removed-completion mutations', () => {
    const storage = new SqliteStorage({
      path: tempDb(),
      writeBufferSize: 1000,
      writeBufferFlushMs: 60_000,
    });
    storages.push(storage);
    const db = (storage as unknown as { db: Database }).db;
    const failWithReadOnlySqlite = (fn: () => void) => {
      db.run('PRAGMA query_only = ON');
      try {
        expect(fn).toThrow(/readonly/i);
      } finally {
        db.run('PRAGMA query_only = OFF');
      }
    };

    const jDel = makeJob('w3-del-1');
    storage.insertJob(jDel);
    failWithReadOnlySqlite(() => storage.deleteJob(jDel.id));
    expect(storage.getBufferedJob(jDel.id)?.id).toBe(jDel.id);

    const jFail = makeJob('w3-fail-1');
    storage.insertJob(jFail);
    failWithReadOnlySqlite(() =>
      storage.commitFailedJob(
        jFail.id,
        createDlqEntry(jFail, FailureReason.ExplicitFail, null),
        null
      )
    );
    expect(storage.getBufferedJob(jFail.id)?.id).toBe(jFail.id);

    const jRequeue = makeJob('w3-requeue-1');
    storage.insertJob(jRequeue);
    failWithReadOnlySqlite(() => storage.requeueDlqJob(jRequeue));
    expect(storage.getBufferedJob(jRequeue.id)?.id).toBe(jRequeue.id);

    const jPurge = makeJob('w3-purge-1');
    storage.insertJob(jPurge);
    failWithReadOnlySqlite(() =>
      storage.purgeDlqEntries(jPurge.queue, [jPurge.id], [jPurge.id], false)
    );
    expect(storage.getBufferedJob(jPurge.id)?.id).toBe(jPurge.id);

    const jRem = makeJob('w3-rem-1');
    storage.insertJob(jRem);
    failWithReadOnlySqlite(() => storage.commitRemovedCompletion(jRem, 100, false));
    expect(storage.getBufferedJob(jRem.id)?.id).toBe(jRem.id);

    // Once SQLite accepts writes again, all 5 surviving buffered jobs flush cleanly.
    expect(storage.flushWriteBuffer()).toBe(5);
    for (const job of [jDel, jFail, jRequeue, jPurge, jRem]) {
      expect(storage.getJob(job.id)?.id).toBe(job.id);
    }
  });

  test('W3-02: WriteBuffer.stopGracefully clears backoffTimer when final flush fails', async () => {
    const dbPath = tempDb();
    const db = new Database(dbPath, { create: true });
    dbs.push(db);
    migrateSqliteDatabase(db, dbPath);
    db.run('PRAGMA query_only = ON');

    const batchManager = new BatchInsertManager(db);
    const lost: Job[] = [];
    const buffer = new WriteBuffer(
      batchManager,
      100,
      60_000,
      () => {},
      (jobs) => lost.push(...jobs)
    );
    buffers.push(buffer);
    buffer.add(makeJob('w3-graceful-1'));

    expect(await buffer.stopGracefully(5000)).toBe(0);
    expect(lost.length).toBe(1);
    expect((buffer as unknown as { backoffTimer: unknown }).backoffTimer).toBeNull();
    expect(db.query<{ count: number }, []>('SELECT COUNT(*) AS count FROM jobs').get()?.count).toBe(
      0
    );
  });

  test('W3-03: updateForRetry flushes buffered inserts and clears started_at while keeping state waiting', async () => {
    const dbPath = tempDb();
    const qm = new QueueManager({ dataPath: dbPath });
    managers.push(qm);
    const pushed = await qm.push('retry-q', {
      data: { v: 1 },
      durable: true,
      maxAttempts: 3,
      backoff: 5000,
    });
    expect((await qm.pull('retry-q', 0))?.id).toBe(pushed.id);
    await qm.fail(pushed.id, 'transient');

    const reader = new Database(dbPath, { readonly: true });
    try {
      const row = reader
        .query<{ state: string; started_at: number | null; attempts: number }, [string]>(
          'SELECT state, started_at, attempts FROM jobs WHERE id = ?'
        )
        .get(String(pushed.id));
      expect(row).toEqual({ state: 'waiting', started_at: null, attempts: 1 });
    } finally {
      reader.close();
    }

    const storage = new SqliteStorage({
      path: tempDb(),
      writeBufferSize: 1000,
      writeBufferFlushMs: 60_000,
    });
    storages.push(storage);
    const bufferedJob = makeJob('w3-retry-buf-1', 'retry-buf');
    bufferedJob.startedAt = Date.now() - 1000;
    storage.insertJob(bufferedJob);
    const retriedClone: Job = {
      ...bufferedJob,
      attempts: 2,
      stallCount: 1,
      startedAt: null,
      runAt: Date.now() + 5000,
    };
    storage.updateForRetry(retriedClone);

    expect(storage.getBufferedJob(bufferedJob.id)).toBeNull();
    expect(storage.getJobStateRaw(bufferedJob.id)).toBe('waiting');
    const loaded = storage.getJob(bufferedJob.id);
    expect(loaded?.attempts).toBe(2);
    expect(loaded?.stallCount).toBe(1);
    expect(loaded?.startedAt).toBeNull();

    const backoffStorage = new SqliteStorage({
      path: tempDb(),
      writeBufferSize: 1000,
      writeBufferFlushMs: 60_000,
    });
    storages.push(backoffStorage);
    const backoffDb = (backoffStorage as unknown as { db: Database }).db;
    backoffDb.run('PRAGMA query_only = ON');
    try {
      const triggerJob = makeJob('w3-retry-backoff-trigger', 'retry-buf');
      backoffStorage.insertJob(triggerJob);
      expect(() => backoffStorage.flushWriteBuffer()).toThrow();
    } finally {
      backoffDb.run('PRAGMA query_only = OFF');
    }

    const backoffJob = makeJob('w3-retry-backoff-1', 'retry-buf');
    backoffJob.startedAt = Date.now() - 1000;
    backoffStorage.insertJob(backoffJob);
    backoffStorage.updateForRetry({
      ...backoffJob,
      attempts: 1,
      startedAt: null,
      runAt: Date.now() + 60_000,
    });
    expect(backoffStorage.getBufferedJob(backoffJob.id)?.id).toBe(backoffJob.id);
    expect(backoffStorage.getBufferedJobState(backoffJob.id)).toBe('waiting');
  });

  test('W3-04: SqliteStorage applies busy_timeout before schema assertion and isolates failing PRAGMAs', async () => {
    const dbPath = tempDb();
    const lockScript = `
      import { Database } from 'bun:sqlite';
      const db = new Database(process.argv[1], { create: true });
      db.run('PRAGMA journal_mode = DELETE');
      db.run('BEGIN EXCLUSIVE');
      db.run('CREATE TABLE IF NOT EXISTS _w3_lock_probe (x INTEGER)');
      db.run('INSERT INTO _w3_lock_probe VALUES (1)');
      console.log('LOCKED');
      await Bun.sleep(350);
      db.run('COMMIT');
      db.close();
    `;
    const proc = Bun.spawn([process.execPath, '-e', lockScript, dbPath], {
      stdout: 'pipe',
      stderr: 'pipe',
    });
    let opened: SqliteStorage | undefined;
    try {
      const reader = proc.stdout.getReader();
      let out = '';
      while (!out.includes('LOCKED')) {
        const { value, done } = await reader.read();
        if (done) break;
        out += new TextDecoder().decode(value);
      }
      reader.releaseLock();

      opened = new SqliteStorage({ path: dbPath });
      storages.push(opened);
      expect(await proc.exited).toBe(0);
      expect(opened.countPendingJobs()).toBe(0);
    } finally {
      if (proc.exitCode === null) {
        try {
          proc.kill();
        } catch {
          // Process already exited.
        }
        await proc.exited;
      }
    }

    // Seed a migrated DELETE-mode database, then hold a real SQLite SHARED
    // read lock so `PRAGMA journal_mode = WAL` genuinely fails with SQLITE_BUSY
    // while subsequent PRAGMAs (cache_size, temp_store, busy_timeout) still apply.
    const pragmaPath = tempDb();
    const seed = new Database(pragmaPath, { create: true });
    migrateSqliteDatabase(seed, pragmaPath);
    seed.close(true);

    const lockReader = new Database(pragmaPath);
    dbs.push(lockReader);
    lockReader.run('BEGIN');
    lockReader.query('SELECT version FROM migrations LIMIT 1').get();
    try {
      const isolated = new SqliteStorage({ path: pragmaPath });
      storages.push(isolated);
      const isolatedDb = (isolated as unknown as { db: Database }).db;
      expect(
        isolatedDb.query<{ journal_mode: string }, []>('PRAGMA journal_mode').get()?.journal_mode
      ).toBe('delete');
      expect(
        isolatedDb.query<{ cache_size: number }, []>('PRAGMA cache_size').get()?.cache_size
      ).toBe(-64000);
      expect(
        isolatedDb.query<{ temp_store: number }, []>('PRAGMA temp_store').get()?.temp_store
      ).toBe(2);
      expect(isolatedDb.query<{ timeout: number }, []>('PRAGMA busy_timeout').get()?.timeout).toBe(
        5000
      );
    } finally {
      lockReader.run('COMMIT');
    }
  }, 15_000);

  test('W3-05: getJobs returns empty array for invalid, reversed, non-positive or NaN bounds on SQLite', async () => {
    const qm = new QueueManager({ dataPath: tempDb() });
    managers.push(qm);
    for (let i = 0; i < 5; i++) {
      await qm.push('neg-limit-q', { data: { i }, durable: true });
    }
    for (const range of [
      { start: 3, end: 1 },
      { start: 2, end: 2 },
      { start: -10, end: -2 },
      { start: Number.NaN, end: 10 },
      { start: 0, end: Number.NaN },
    ]) {
      expect(qm.getJobs('neg-limit-q', range)).toEqual([]);
      expect(qm.getJobs('neg-limit-q', { state: 'waiting', ...range })).toEqual([]);
    }
    // Exercise the buffered-overlay (extras.length > 0) merge path as well.
    await qm.push('neg-limit-q', { data: { i: 99 }, durable: false });
    expect(qm.getJobs('neg-limit-q', { start: -10, end: -2 })).toEqual([]);
    expect(qm.getJobs('neg-limit-q', { state: 'waiting', start: -10, end: -2 })).toEqual([]);
    expect(qm.getJobs('neg-limit-q', { start: -5, end: 2 }).length).toBe(2);
  });

  test('W3-06: rowToJob and reconstructDlqEntry survive non-array and corrupt MessagePack blobs without throwing', () => {
    const now = Date.now();
    const row = {
      id: 'w3-corrupt-1',
      queue: 'w3-q',
      name: 'job',
      data: pack({ ok: true }),
      priority: 0,
      created_at: now,
      run_at: now,
      started_at: null,
      completed_at: null,
      attempts: 0,
      max_attempts: 3,
      backoff: 1000,
      ttl: null,
      timeout: null,
      unique_key: null,
      custom_id: null,
      depends_on: pack({ not: 'an-array' }),
      parent_id: null,
      children_ids: pack(12345),
      tags: pack('not-an-array'),
      state: 'waiting',
      lifo: 0,
      group_id: null,
      progress: 0,
      progress_msg: null,
      remove_on_complete: 0,
      remove_on_fail: 0,
      fail_parent_on_failure: 0,
      remove_dependency_on_failure: 0,
      continue_parent_on_failure: 0,
      ignore_dependency_on_failure: 0,
      stall_timeout: null,
      last_heartbeat: now,
      stall_count: 0,
      timeline: pack({ invalid: true }),
      stacktrace: pack('not-array'),
      dlq_retry_state: null,
      extended_options: null,
    } as DbJob;

    const job = rowToJob(row);
    expect(isCorruptDependsOn(job)).toBe(true);
    expect(job.dependsOn).toEqual([]);
    expect(job.childrenIds).toEqual([]);
    expect(job.tags).toEqual([]);
    expect(job.timeline).toEqual([]);
    expect(job.stacktrace).toBeNull();

    const invalidBytes = new Uint8Array([0xc1]);
    const badBytesJob = rowToJob({
      ...row,
      id: 'w3-corrupt-bytes',
      children_ids: invalidBytes,
      tags: invalidBytes,
      timeline: invalidBytes,
      stacktrace: invalidBytes,
    });
    expect(badBytesJob.childrenIds).toEqual([]);
    expect(badBytesJob.tags).toEqual([]);
    expect(badBytesJob.timeline).toEqual([]);
    expect(badBytesJob.stacktrace).toBeNull();

    const baseJob = makeJob('w3-dlq-corrupt');
    const corruptDlq = {
      ...createDlqEntry(baseJob, FailureReason.Unknown, null),
      job: {
        ...baseJob,
        parentId: undefined as unknown as Job['parentId'],
        dependsOn: 'corrupt' as unknown as Job['dependsOn'],
        childrenIds: 42 as unknown as Job['childrenIds'],
        tags: { bad: true } as unknown as Job['tags'],
        timeline: 'bad' as unknown as Job['timeline'],
        stacktrace: 99 as unknown as Job['stacktrace'],
      },
    } as DlqEntry;
    const reconstructed = reconstructDlqEntry(corruptDlq);
    expect(reconstructed.job.parentId).toBeNull();
    expect(reconstructed.job.dependsOn).toEqual([]);
    expect(reconstructed.job.childrenIds).toEqual([]);
    expect(reconstructed.job.tags).toEqual([]);
    expect(reconstructed.job.timeline).toEqual([]);
    expect(reconstructed.job.stacktrace).toBeNull();
  });

  test('W3-07: loadActiveJobs and getDlqEntry use deterministic id tie-breakers', () => {
    const storage = new SqliteStorage({ path: tempDb() });
    storages.push(storage);
    const sameTs = 1_750_000_000_000;

    for (const id of ['act-c', 'act-b', 'act-a']) {
      const j = makeJob(id, 'act-q');
      j.startedAt = sameTs;
      storage.insertJob(j, true);
      storage.markActive(j.id, sameTs);
    }
    expect(storage.loadActiveJobs(10, 0).map((j) => String(j.id))).toEqual([
      'act-a',
      'act-b',
      'act-c',
    ]);

    const target = makeJob('dlq-tie-1', 'dlq-q');
    storage.saveDlqEntry({
      ...createDlqEntry(target, FailureReason.ExplicitFail, 'first'),
      enteredAt: sameTs,
    });
    storage.saveDlqEntry({
      ...createDlqEntry(target, FailureReason.Timeout, 'second'),
      enteredAt: sameTs,
    });
    expect(storage.getDlqEntry(target.id)?.error).toBe('second');
  });
});
