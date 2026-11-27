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
import {
  WriteBuffer,
  type BatchInsertManager,
} from '../src/infrastructure/persistence/sqliteBatch';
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

  function tempDb(): string {
    const dir = mkdtempSync(join(tmpdir(), 'bq-w3-sqlite-'));
    dirs.push(dir);
    return join(dir, 'queue.db');
  }

  afterEach(() => {
    while (managers.length > 0) managers.pop()?.shutdown();
    while (storages.length > 0) storages.pop()?.close();
    while (dirs.length > 0) rmSync(dirs.pop()!, { recursive: true, force: true });
  });

  test('W3-01: writeBuffer pending jobs survive failed safeWrite in delete, DLQ and removed-completion mutations', () => {
    const storage = new SqliteStorage({
      path: tempDb(),
      writeBufferSize: 1000,
      writeBufferFlushMs: 60_000,
    });
    storages.push(storage);
    const internal = storage as unknown as {
      statements: Map<string, { run: (...args: unknown[]) => unknown }>;
      dependencyCompletionStore: { commit: (...args: unknown[]) => unknown };
    };
    const failOnce = (stmtName: string, fn: () => void) => {
      const orig = internal.statements.get(stmtName)!;
      internal.statements.set(stmtName, {
        run: () => {
          throw new Error('SQLITE_FULL: database or disk is full');
        },
      });
      try {
        expect(fn).toThrow('SQLITE_FULL');
      } finally {
        internal.statements.set(stmtName, orig);
      }
    };

    const jDel = makeJob('w3-del-1');
    storage.insertJob(jDel);
    failOnce('deleteJob', () => storage.deleteJob(jDel.id));
    expect(storage.getBufferedJob(jDel.id)?.id).toBe(jDel.id);

    const jFail = makeJob('w3-fail-1');
    storage.insertJob(jFail);
    failOnce('insertDlq', () =>
      storage.commitFailedJob(
        jFail.id,
        createDlqEntry(jFail, FailureReason.ExplicitFail, null),
        null
      )
    );
    expect(storage.getBufferedJob(jFail.id)?.id).toBe(jFail.id);

    const jRequeue = makeJob('w3-requeue-1');
    storage.insertJob(jRequeue);
    failOnce('deleteDlqEntry', () => storage.requeueDlqJob(jRequeue));
    expect(storage.getBufferedJob(jRequeue.id)?.id).toBe(jRequeue.id);

    const jPurge = makeJob('w3-purge-1');
    storage.insertJob(jPurge);
    failOnce('deleteDlqEntryForQueue', () =>
      storage.purgeDlqEntries(jPurge.queue, [jPurge.id], [jPurge.id], false)
    );
    expect(storage.getBufferedJob(jPurge.id)?.id).toBe(jPurge.id);

    const jRem = makeJob('w3-rem-1');
    storage.insertJob(jRem);
    const origCommit = internal.dependencyCompletionStore.commit;
    internal.dependencyCompletionStore.commit = () => {
      throw new Error('SQLITE_FULL: database or disk is full');
    };
    try {
      expect(() => storage.commitRemovedCompletion(jRem, 100, false)).toThrow('SQLITE_FULL');
    } finally {
      internal.dependencyCompletionStore.commit = origCommit;
    }
    expect(storage.getBufferedJob(jRem.id)?.id).toBe(jRem.id);
  });

  test('W3-02: WriteBuffer.stopGracefully clears backoffTimer when final flush fails', async () => {
    const mockBatch = {
      insertJobsBatch: (jobs: Job[]) => ({
        transient: [...jobs],
        conflicts: [],
        error: new Error('SQLITE_BUSY'),
      }),
    } as unknown as BatchInsertManager;

    const lost: Job[] = [];
    const buffer = new WriteBuffer(
      mockBatch,
      100,
      60_000,
      () => {},
      (jobs) => lost.push(...jobs)
    );
    buffer.add(makeJob('w3-graceful-1'));

    expect(await buffer.stopGracefully(5000)).toBe(0);
    expect(lost.length).toBe(1);
    expect((buffer as unknown as { backoffTimer: unknown }).backoffTimer).toBeNull();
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
    const backoffInternal = backoffStorage as unknown as {
      batchManager: { insertJobsBatch: (jobs: Job[]) => unknown };
    };
    const origBatch = backoffInternal.batchManager.insertJobsBatch.bind(
      backoffInternal.batchManager
    );
    backoffInternal.batchManager.insertJobsBatch = (jobs: Job[]) => ({
      transient: [...jobs],
      conflicts: [],
      error: new Error('SQLITE_BUSY'),
    });
    const triggerJob = makeJob('w3-retry-backoff-trigger', 'retry-buf');
    backoffStorage.insertJob(triggerJob);
    expect(() => backoffStorage.flushWriteBuffer()).toThrow();
    backoffInternal.batchManager.insertJobsBatch = origBatch;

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

    const pragmaPath = tempDb();
    const seenPragmas: string[] = [];
    const origRun = Database.prototype.run;
    Database.prototype.run = function patchedRun(this: Database, sql: string, ...args: unknown[]) {
      if (typeof sql === 'string' && sql.trimStart().startsWith('PRAGMA')) {
        seenPragmas.push(sql.trim());
        if (sql.includes('synchronous')) {
          throw new Error('simulated PRAGMA failure');
        }
      }
      return origRun.apply(this, [sql, ...args] as Parameters<Database['run']>);
    } as Database['run'];
    try {
      const isolated = new SqliteStorage({ path: pragmaPath });
      storages.push(isolated);
    } finally {
      Database.prototype.run = origRun;
    }
    expect(seenPragmas.some((stmt) => stmt.includes('temp_store'))).toBe(true);
    expect(seenPragmas.some((stmt) => stmt.includes('cache_size'))).toBe(true);
  });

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
