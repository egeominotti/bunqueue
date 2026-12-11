/**
 * TLA+ Wave 2 regression tests: SQLite Write-Buffer, Durability & SIGKILL Recovery.
 * Covers P5-1, P5-2, P5-3, P5-4, and P5-5 (also resolves custom-id-cache-eviction-live-reuse).
 */
import { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { decodeMessagePack as unpack } from '../src/shared/msgpack';
import { QueueManager } from '../src/application/queueManager';
import { FailureReason, type DlqEntry } from '../src/domain/types/dlq';
import type { JobId } from '../src/domain/types/job';

const tempDirs: string[] = [];
const managers: QueueManager[] = [];

function makeTempDb(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-tla-${prefix}-`));
  tempDirs.push(dir);
  return join(dir, 'queue.db');
}

function createManager(
  dataPath: string,
  extra: ConstructorParameters<typeof QueueManager>[0] = {}
): QueueManager {
  const qm = new QueueManager({
    dataPath,
    stallCheckMs: 60_000,
    cleanupIntervalMs: 60_000,
    ...extra,
  });
  managers.push(qm);
  return qm;
}

afterEach(() => {
  while (managers.length > 0) managers.pop()!.shutdown();
  while (tempDirs.length > 0) rmSync(tempDirs.pop()!, { recursive: true, force: true });
});

describe('TLA+ Wave 2: SQLite Write-Buffer, Durability & SIGKILL Recovery', () => {
  test('P5-1: split-crash DB with both DLQ and pending jobs row never resurrects DLQ job on restart', async () => {
    const dbPath = makeTempDb('p5-1-recovery');
    const qm1 = createManager(dbPath);
    const job = await qm1.push('p5-1', { data: { k: 'discarded' }, durable: true });

    // Simulate a legacy/crash-split database containing BOTH a dlq row and a pending jobs row
    const storage = (qm1 as unknown as { storage: { saveDlqEntry(e: DlqEntry): void } }).storage;
    storage.saveDlqEntry({
      job,
      enteredAt: Date.now(),
      reason: FailureReason.Unknown,
      error: 'discarded',
      attempts: [],
      retryCount: 0,
      lastRetryAt: null,
      nextRetryAt: null,
      expiresAt: null,
    });
    qm1.shutdown();
    managers.pop();

    const qm2 = createManager(dbPath);
    expect(qm2.getDlq('p5-1')).toHaveLength(1);
    expect(await qm2.getJobState(job.id)).toBe('failed');
    expect(await qm2.pull('p5-1', 0)).toBeNull();

    const db = new Database(dbPath, { readonly: true });
    try {
      const remaining = db.query('SELECT id FROM jobs WHERE id = ?').get(String(job.id));
      expect(remaining).toBeNull();
    } finally {
      db.close();
    }
  });

  test('P5-1: discardJob commits DLQ insert and jobs delete in a single atomic transaction', async () => {
    const dbPath = makeTempDb('p5-1-atomic');
    const qm = createManager(dbPath);
    const job = await qm.push('p5-1-atom', { data: { k: 1 }, durable: true });

    // Fault the deleteJob statement inside the transaction: DLQ row must roll back too!
    const storage = (
      qm as unknown as {
        storage: { statements: Map<string, { run: (...args: unknown[]) => unknown }> };
      }
    ).storage;
    const origDelete = storage.statements.get('deleteJob')!;
    const origRun = origDelete.run.bind(origDelete);
    let failed = false;
    origDelete.run = (...args: unknown[]) => {
      if (!failed) {
        failed = true;
        throw new Error('SQLITE_FULL: database or disk is full');
      }
      return origRun(...args);
    };

    try {
      await expect(qm.discard(job.id)).rejects.toThrow(/SQLITE_FULL/);
    } finally {
      origDelete.run = origRun;
    }

    const db = new Database(dbPath, { readonly: true });
    try {
      const dlqRow = db.query('SELECT job_id FROM dlq WHERE job_id = ?').get(String(job.id));
      const jobRow = db.query('SELECT id FROM jobs WHERE id = ?').get(String(job.id));
      expect(dlqRow).toBeNull();
      expect(jobRow).not.toBeNull();
    } finally {
      db.close();
    }
  });

  test('P5-2: concurrent promote and changeDelay keep RAM and SQLite consistent', async () => {
    const dbPath = makeTempDb('p5-2');
    const qm = createManager(dbPath);
    const job = await qm.push('p5-2', { data: { v: 1 }, delay: 60_000, durable: true });

    const [promoted, delayed] = await Promise.all([
      qm.promote(job.id),
      qm.changeDelay(job.id, 120_000),
    ]);
    expect(promoted).toBe(true);
    expect(delayed).toBe(true);

    const ramState = await qm.getJobState(job.id);
    const ramJob = await qm.getJob(job.id);
    const db = new Database(dbPath, { readonly: true });
    try {
      const row = db.query('SELECT state, run_at FROM jobs WHERE id = ?').get(String(job.id)) as {
        state: string;
        run_at: number;
      } | null;
      expect(ramState).toBe('delayed');
      expect(row?.state).toBe('delayed');
      expect(row?.run_at).toBe(ramJob!.runAt);
    } finally {
      db.close();
    }
  });

  test('P5-3: priority update + ack during WriteBuffer backoff preserves priority, completed_at, and diskFull flag', async () => {
    const dbPath = makeTempDb('p5-3');
    const qm = createManager(dbPath);
    const storage = (
      qm as unknown as {
        storage: {
          readonly diskFull: boolean;
          _diskFull: boolean;
          writeBuffer: {
            backoffTimer: ReturnType<typeof setTimeout> | null;
            flush(): number;
          };
        };
      }
    ).storage;
    const wb = storage.writeBuffer;

    // Simulate active backoff after a transient disk-full flush error
    storage._diskFull = true;
    wb.backoffTimer = setTimeout(() => {}, 60_000);

    try {
      const job = await qm.push('p5-3', { data: { important: true }, priority: 1 });
      await qm.changePriority(job.id, 50);

      const pulled = await qm.pull('p5-3', 0);
      expect(pulled?.id).toBe(job.id);
      await qm.ack(pulled!.id, { ok: 1 });

      // A 0-row UPDATE on a buffered-only job during backoff must NOT falsely clear diskFull
      const job2 = await qm.push('p5-3', { data: { k: 2 }, priority: 2 });
      storage._diskFull = true;
      await qm.changePriority(job2.id, 77);
      expect(storage.diskFull).toBe(true);

      // Now let backoff fire and flush WriteBuffer
      clearTimeout(wb.backoffTimer);
      wb.backoffTimer = null;
      wb.flush();
      expect(storage.diskFull).toBe(false);

      const db = new Database(dbPath, { readonly: true });
      try {
        const row1 = db
          .query('SELECT state, priority, completed_at FROM jobs WHERE id = ?')
          .get(String(job.id)) as { state: string; priority: number; completed_at: number | null };
        const row2 = db
          .query('SELECT state, priority FROM jobs WHERE id = ?')
          .get(String(job2.id)) as { state: string; priority: number };

        expect(row1.state).toBe('completed');
        expect(row1.priority).toBe(50);
        expect(row1.completed_at).not.toBeNull();
        expect(row2.priority).toBe(77);
      } finally {
        db.close();
      }
    } finally {
      if (wb.backoffTimer) {
        clearTimeout(wb.backoffTimer);
        wb.backoffTimer = null;
      }
    }
  });

  test('P5-4: durable push clears stale buffered entry so later flush cannot overwrite newer payload', async () => {
    const dbPath = makeTempDb('p5-4');
    const qm = createManager(dbPath);
    const storage = (
      qm as unknown as {
        storage: {
          runDeleteJobRows: (id: JobId) => number;
          writeBuffer: {
            timer: ReturnType<typeof setInterval> | null;
            flush(): number;
          };
        };
      }
    ).storage;
    const wb = storage.writeBuffer;
    expect(wb.timer).not.toBeNull();
    clearInterval(wb.timer!);
    wb.timer = null;

    const j1 = await qm.push('p5-4', { data: { gen: 1 }, customId: 'reuse-p5-4' });

    // Simulate SQLITE_FULL on cancelJob -> deleteJob throws before writeBuffer.removePending
    const origRunDelete = storage.runDeleteJobRows.bind(storage);
    storage.runDeleteJobRows = () => {
      throw new Error('SQLITE_FULL: database or disk is full');
    };
    try {
      await expect(qm.cancel(j1.id)).rejects.toThrow(/SQLITE_FULL/);
    } finally {
      storage.runDeleteJobRows = origRunDelete;
    }

    // Space frees and caller durably pushes Gen 2 with the same customId
    const j2 = await qm.push('p5-4', { data: { gen: 2 }, customId: 'reuse-p5-4', durable: true });
    wb.flush();

    const db = new Database(dbPath, { readonly: true });
    try {
      const row = db.query('SELECT data FROM jobs WHERE id = ?').get(String(j2.id)) as {
        data: Uint8Array;
      } | null;
      expect(row).not.toBeNull();
      expect((unpack(row!.data) as { gen: number }).gen).toBe(2);
    } finally {
      db.close();
    }
  });

  test('P5-5: live custom-ID idempotency survives customIdMap LRU eviction for waiting, active, cross-queue and bulk pushes', async () => {
    const dbPath = makeTempDb('p5-5');
    const qm = createManager(dbPath, { maxCustomIds: 4 });

    const waitingJob = await qm.push('p5-5-a', {
      data: { role: 'waiting', gen: 1 },
      customId: 'cid-waiting',
      durable: true,
    });
    const activeJob = await qm.push('p5-5-a', {
      data: { role: 'active', gen: 1 },
      customId: 'cid-active',
      durable: true,
    });
    const pulled = await qm.pull('p5-5-a', 0);
    // Pull waitingJob or activeJob; ensure cid-active is active and cid-waiting is waiting
    expect(pulled).not.toBeNull();
    const activeId = pulled!.id;
    const activeCid = pulled!.customId!;
    const waitingId = activeId === waitingJob.id ? activeJob.id : waitingJob.id;
    const waitingCid = activeId === waitingJob.id ? 'cid-active' : 'cid-waiting';

    // Evict both custom IDs from customIdMap (maxCustomIds = 4)
    for (let i = 0; i < 8; i++) {
      await qm.push('p5-5-fill', { data: { filler: i }, customId: `cid-filler-${i}` });
    }
    expect(qm.getMemoryStats().customIdMap).toBeLessThanOrEqual(4);

    // Re-push evicted active customId (same queue + cross-queue + bulk)
    const dupActive = await qm.push('p5-5-a', {
      data: { gen: 2 },
      customId: activeCid,
      durable: true,
    });
    expect(dupActive.id).toBe(activeId);
    expect(await qm.getJobState(activeId)).toBe('active');
    expect((qm.getJobByCustomId(activeCid)?.data as { gen: number }).gen).toBe(1);

    const dupCross = await qm.push('p5-5-other', {
      data: { gen: 3 },
      customId: waitingCid,
      durable: true,
    });
    expect(dupCross.id).toBe(waitingId);
    expect((dupCross.data as { gen: number }).gen).toBe(1);
    expect(qm.getQueueJobCounts('p5-5-other').waiting).toBe(0);

    const [bulkDup] = await qm.pushBatch('p5-5-a', [
      { data: { gen: 4 }, customId: activeCid, durable: true },
    ]);
    expect(bulkDup).toBe(activeId);
    expect(await qm.getJobState(activeId)).toBe('active');

    // getJobByCustomId still locates evicted live jobs, and returns null after completion
    expect(qm.getJobByCustomId(activeCid)?.id).toBe(activeId);
    expect(qm.getJobByCustomId(waitingCid)?.id).toBe(waitingId);

    const db = new Database(dbPath, { readonly: true });
    try {
      const row = db.query('SELECT state, data FROM jobs WHERE id = ?').get(String(activeId)) as {
        state: string;
        data: Uint8Array;
      };
      expect(row.state).toBe('active');
      expect((unpack(row.data) as { gen: number }).gen).toBe(1);
    } finally {
      db.close();
    }

    await qm.ack(activeId, 'done');
    expect(qm.getJobByCustomId(activeCid)).toBeNull();
  });
});
