/**
 * Focused RED->GREEN regression tests for Pre-Commit Release Skeptic findings:
 * - PublicJob lazy `opts` on frozen/sealed/non-extensible jobs + post-construction snapshot isolation
 * - AgentJournal close() `db.close()` in `finally` & constructor partial-prepare cleanup
 * - CronParser whitespace normalization before cache lookup + LRU eviction bound
 * - QueueManagerFlowFailures closed-storage handling & SQLite flow_failures cleanup for flow parents
 * - WorkerManager unregisterByClientId byClientId consistency across throws & re-entrancy
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { AgentJournal } from '../src/agents/journal';
import { QueueManager } from '../src/application/queueManager';
import { WorkerManager } from '../src/application/workerManager';
import { createPublicJob, toPublicJob } from '../src/client/jobConversion';
import { createJob, jobId } from '../src/domain/types/job';
import type { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { getNextCronRun } from '../src/infrastructure/scheduler/cronParser';

const tempDirs: string[] = [];
const managers: QueueManager[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (managers.length > 0) managers.pop()?.shutdown();
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('Skeptic core fixes: PublicJob lazy opts, AgentJournal, CronParser, FlowFailures, WorkerManager', () => {
  test('PublicJob: frozen, sealed, and non-extensible instances read .opts, spread, toJSON, and asJSON without throwing', () => {
    const makeInternal = () =>
      createJob(jobId('pub-freeze-1'), 'q', {
        data: { x: 1 },
        priority: 5,
        delay: 250,
        maxAttempts: 3,
        backoff: { type: 'exponential', delay: 100, maxDelay: 1000 },
        repeat: { every: 5000, count: 2, prevMillis: 12345 },
      });

    // 1. Object.freeze BEFORE reading .opts
    const frozen = createPublicJob({
      job: makeInternal(),
      name: 'frozen-job',
      updateProgress: async () => {},
      log: async () => {},
    });
    Object.freeze(frozen);
    expect(() => frozen.opts).not.toThrow();
    const firstOpts = frozen.opts;
    expect(frozen.opts).toBe(firstOpts);
    expect(firstOpts.priority).toBe(5);
    expect(firstOpts.attempts).toBe(3);
    expect(firstOpts.backoff).toEqual({ type: 'exponential', delay: 100, maxDelay: 1000 });
    expect(() => ({ ...frozen })).not.toThrow();
    expect(({ ...frozen } as { opts: unknown }).opts).toBe(firstOpts);
    expect(() => frozen.toJSON()).not.toThrow();
    expect(frozen.toJSON().opts).toBe(firstOpts);
    expect(() => frozen.asJSON()).not.toThrow();
    expect(() => {
      (frozen as { opts: unknown }).opts = { priority: 99 };
    }).toThrow(TypeError);

    // 2. Object.seal BEFORE reading .opts
    const sealed = toPublicJob({ job: makeInternal(), name: 'sealed-job' });
    Object.seal(sealed);
    expect(() => sealed.opts).not.toThrow();
    const sealedFirst = sealed.opts;
    expect(sealed.opts).toBe(sealedFirst);
    expect(() => ({ ...sealed })).not.toThrow();
    expect(() => sealed.toJSON()).not.toThrow();
    (sealed as { opts: typeof sealedFirst }).opts = { priority: 77 };
    expect(sealed.opts).toEqual({ priority: 77 });

    // 3. Object.preventExtensions BEFORE reading .opts
    const nonExt = toPublicJob({ job: makeInternal(), name: 'nonext-job' });
    Object.preventExtensions(nonExt);
    expect(() => nonExt.opts).not.toThrow();
    expect(() => ({ ...nonExt })).not.toThrow();
    expect(() => nonExt.toJSON()).not.toThrow();
  });

  test('PublicJob: post-construction mutations to repeat/backoffConfig/lifo/uniqueKey do not leak lazily into .opts', () => {
    const internal = createJob(jobId('pub-snap-1'), 'q', {
      data: { x: 1 },
      priority: 1,
      lifo: false,
      uniqueKey: 'dedup-1',
      backoff: { type: 'exponential', delay: 100, maxDelay: 500 },
      repeat: { every: 1000, count: 1, prevMillis: 10000 },
    });

    const pub = createPublicJob({
      job: internal,
      name: 'snap-job',
      updateProgress: async () => {},
      log: async () => {},
    });

    // Mutate live InternalJob fields BEFORE first read of pub.opts
    const mutable = internal as { priority: number; lifo: boolean; uniqueKey: string | null };
    mutable.priority = 10;
    mutable.lifo = true;
    mutable.uniqueKey = null;
    internal.repeat!.count = 99;
    internal.repeat!.prevMillis = 99999;
    (internal.backoffConfig as { delay: number }).delay = 9999;

    expect(pub.opts.priority).toBe(1);
    expect(pub.opts.lifo).toBe(false);
    expect(pub.opts.deduplication?.id).toBe('dedup-1');
    expect(pub.opts.repeat?.count).toBe(1);
    expect(pub.opts.repeat?.prevMillis).toBe(10000);
    expect(pub.opts.backoff).toEqual({ type: 'exponential', delay: 100, maxDelay: 500 });
  });

  test('AgentJournal: close() runs db.close() in finally and finalizes remaining statements even when finalize() throws', () => {
    const dir = makeTempDir('bq-journal-close-');
    const journal = new AgentJournal(join(dir, 'agent.db'));
    const internals = journal as unknown as {
      db: Database;
      stmts: Record<string, { finalize: () => void }>;
    };

    let dbClosed = false;
    const origDbClose = internals.db.close.bind(internals.db);
    internals.db.close = ((...args: unknown[]) => {
      dbClosed = true;
      return (origDbClose as (...a: unknown[]) => unknown)(...args);
    }) as Database['close'];

    const stmtKeys = Object.keys(internals.stmts);
    const finalized: string[] = [];
    for (let i = 0; i < stmtKeys.length; i++) {
      const key = stmtKeys[i];
      const stmt = internals.stmts[key];
      const origFinalize = stmt.finalize.bind(stmt);
      stmt.finalize = () => {
        finalized.push(key);
        if (i === 0) throw new Error('injected finalize failure');
        origFinalize();
      };
    }

    expect(() => journal.close()).toThrow('injected finalize failure');
    expect(dbClosed).toBe(true);
    expect(finalized).toHaveLength(stmtKeys.length);

    // Constructor partial-prepare failure must finalize already-prepared statements and close db.
    const ctorPath = join(dir, 'ctor-fail.db');
    const origPrepare = Database.prototype.prepare;
    const origProtoClose = Database.prototype.close;
    let prepCount = 0;
    let finalizedOnCtorFail = 0;
    let closedOnCtorFail = false;
    Database.prototype.prepare = function (
      this: Database,
      ...args: Parameters<Database['prepare']>
    ) {
      prepCount++;
      if (prepCount === 4) throw new Error('injected prepare failure');
      const stmt = origPrepare.apply(this, args);
      const origFin = stmt.finalize.bind(stmt);
      stmt.finalize = () => {
        finalizedOnCtorFail++;
        origFin();
      };
      return stmt;
    } as typeof Database.prototype.prepare;
    Database.prototype.close = function (this: Database, ...args: Parameters<Database['close']>) {
      if (prepCount > 0) closedOnCtorFail = true;
      return origProtoClose.apply(this, args);
    } as typeof Database.prototype.close;
    try {
      expect(() => new AgentJournal(ctorPath)).toThrow('injected prepare failure');
      expect(finalizedOnCtorFail).toBe(3);
      expect(closedOnCtorFail).toBe(true);
    } finally {
      Database.prototype.prepare = origPrepare;
      Database.prototype.close = origProtoClose;
    }
  });

  test('CronParser: whitespace-equivalent expressions share one cache entry and cache evicts LRU beyond 4096', () => {
    const from = Date.parse('2026-01-01T00:00:00.000Z');
    const origFreeze = Object.freeze;
    let freezeCalls = 0;
    Object.freeze = (<T>(obj: T): T => {
      freezeCalls++;
      return origFreeze(obj);
    }) as typeof Object.freeze;

    try {
      // Unique 6-field expression unlikely to be cached by earlier tests
      const canonical = '7 13 4 15 6 *';
      const spaced = '  7   13\t4   15  6  *  ';
      const tabbed = '7\t13\t4\t15\t6\t*';

      const r1 = getNextCronRun(canonical, from, 'UTC');
      freezeCalls = 0;
      const r2 = getNextCronRun(spaced, from, 'UTC');
      const r3 = getNextCronRun(tabbed, from, 'UTC');
      expect(r2).toBe(r1);
      expect(r3).toBe(r1);
      // Both whitespace variants must hit the same normalized cache entry (0 re-parses).
      expect(freezeCalls).toBe(0);

      // Fill past MAX_PARSED_CRON_CACHE (4096) with distinct valid 6-field expressions.
      const expressions: string[] = [];
      for (let h = 0; h < 24 && expressions.length < 4100; h++) {
        for (let m = 0; m < 60 && expressions.length < 4100; m++) {
          for (let s = 0; s < 60 && expressions.length < 4100; s++) {
            expressions.push(`${s} ${m} ${h} 1 1 *`);
          }
        }
      }

      for (const expr of expressions) {
        expect(getNextCronRun(expr, from, 'UTC')).toBeGreaterThan(from);
      }

      // The newest expression must still be cached (0 re-parses).
      freezeCalls = 0;
      getNextCronRun(expressions[expressions.length - 1], from, 'UTC');
      expect(freezeCalls).toBe(0);

      // The oldest expression (index 0) must have been evicted (requires re-parse).
      freezeCalls = 0;
      getNextCronRun(expressions[0], from, 'UTC');
      expect(freezeCalls).toBeGreaterThan(0);
    } finally {
      Object.freeze = origFreeze;
    }
  });

  test('FlowFailures: handles closed storage cleanly without double-call and clears non-RAM SQLite rows for flow parents', async () => {
    // 1. Closed storage with an in-memory failedChildrenValues entry calls deleteFlowFailure ONCE (not twice).
    const dir1 = makeTempDir('bq-flow-closed-');
    const qm1 = new QueueManager({ dataPath: join(dir1, 'closed.db') });
    managers.push(qm1);
    const storage1 = (qm1 as unknown as { storage: SqliteStorage }).storage;
    const parent1 = await qm1.push('closed-flow-q', { data: { role: 'parent' }, durable: true });
    const child1 = await qm1.push('closed-flow-child', {
      data: { role: 'child' },
      durable: true,
      maxAttempts: 1,
      parentId: parent1.id,
      continueParentOnFailure: true,
    });
    const pulledChild1 = await qm1.pull('closed-flow-child', 0);
    expect(pulledChild1?.id).toBe(child1.id);
    await qm1.fail(pulledChild1!.id, 'boom');
    const pulledParent1 = await qm1.pull('closed-flow-q', 0);
    expect(pulledParent1?.id).toBe(parent1.id);

    const origDelete1 = storage1.deleteFlowFailure.bind(storage1);
    let deleteCalls1 = 0;
    storage1.deleteFlowFailure = (...args) => {
      deleteCalls1++;
      return origDelete1(...args);
    };
    storage1.close();
    await expect(qm1.ack(parent1.id, { ok: 1 })).rejects.toThrow('Cannot use a closed database');
    expect(deleteCalls1).toBe(1);

    // 2. Flow parent with childrenIds and a SQLite flow_failures row NOT in RAM maps still deletes the row on ack().
    const dir2 = makeTempDir('bq-flow-sqlite-row-');
    const qm2 = new QueueManager({ dataPath: join(dir2, 'rows.db') });
    managers.push(qm2);
    const storage2 = (qm2 as unknown as { storage: SqliteStorage }).storage;
    const db2 = (storage2 as unknown as { db: Database }).db;
    const child2Id = jobId('orphan-child-id');
    const parent2 = await qm2.push('flow-row-q', {
      data: { role: 'parent' },
      durable: true,
      childrenIds: [child2Id],
    });
    storage2.saveFlowFailure({
      parentId: parent2.id,
      childId: child2Id,
      childQueue: 'flow-row-child',
      mode: 'remove',
      error: 'stale-row',
      createdAt: Date.now(),
    });
    const pulledParent2 = await qm2.pull('flow-row-q', 0);
    expect(pulledParent2?.id).toBe(parent2.id);
    await qm2.ack(parent2.id, { done: true });

    const countRow = db2
      .query<{ count: number }, [string]>(
        'SELECT COUNT(*) AS count FROM flow_failures WHERE parent_id = ?'
      )
      .get(String(parent2.id));
    expect(countRow?.count).toBe(0);
  });

  test('WorkerManager: unregisterByClientId keeps byClientId consistent on emit throw and listener re-entrancy', () => {
    const wm = new WorkerManager();
    try {
      // 1. If dashboardEmit throws on w1, w2 must remain indexed in byClientId and removable later.
      const w1 = wm.register('w1', ['q'], 1, { clientId: 'c1' });
      const w2 = wm.register('w2', ['q'], 1, { clientId: 'c1' });
      let threwOnce = false;
      wm.setDashboardEmit((event, data) => {
        if (event === 'worker:disconnected' && data.workerId === w1.id && !threwOnce) {
          threwOnce = true;
          throw new Error('dashboard emit boom');
        }
      });

      expect(() => wm.unregisterByClientId('c1')).toThrow('dashboard emit boom');
      expect(wm.get(w1.id)).toBeUndefined();
      expect(wm.get(w2.id)).toBeDefined();

      // Retry after transient dashboard error must still find and remove w2!
      expect(wm.unregisterByClientId('c1')).toBe(1);
      expect(wm.get(w2.id)).toBeUndefined();

      // 2. Re-entrant listener re-binding w4 to c2 must not lose w4 when unregistering c3.
      wm.setDashboardEmit(() => {});
      const w3 = wm.register('w3', ['q'], 1, { clientId: 'c3' });
      const w4 = wm.register('w4', ['q'], 1, { clientId: 'c3' });
      const unsub = wm.onRemove((removedId) => {
        if (removedId === w3.id) {
          wm.register('w4', ['q'], 1, { workerId: w4.id, clientId: 'c2' });
        }
      });
      try {
        expect(wm.unregisterByClientId('c3')).toBe(1);
        expect(wm.get(w3.id)).toBeUndefined();
        expect(wm.get(w4.id)?.clientId).toBe('c2');
        expect(wm.unregisterByClientId('c2')).toBe(1);
        expect(wm.get(w4.id)).toBeUndefined();
      } finally {
        unsub();
      }
    } finally {
      wm.stop();
    }
  });
});
