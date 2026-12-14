/**
 * Regression & invariant tests for:
 * 1. SQLite `WorkflowStore` WAL performance PRAGMAs + multi-step linear & saga recovery.
 * 2. `AgentJournal` preserving `PRAGMA synchronous = FULL` (`2`) while applying safe
 *    `cache_size = -16000` / `temp_store = MEMORY` (`2`) PRAGMAs and caching prepared statements.
 * 3. Preserving `PRAGMA synchronous = FULL` when WAL is refused.
 */

import { afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { AgentJournal } from '../src/agents';
import { shutdownManager } from '../src/client';
import { Engine, Workflow } from '../src/client/workflow';
import { resetClock } from '../src/client/workflow/clock';
import { initSqliteWorkflowSchema } from '../src/client/workflow/storeSchema';
import { WorkflowStore } from '../src/client/workflow/store';
import type { Execution } from '../src/client/workflow/types';

const tempDirs: string[] = [];

function createTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-repro-wf-pragmas-${prefix}-`));
  tempDirs.push(dir);
  return dir;
}

function makeExecution(overrides: Partial<Execution> = {}): Execution {
  return {
    id: 'wf_exec_1',
    workflowName: 'orders',
    state: 'running',
    input: { orderId: 101 },
    steps: {},
    currentNodeIndex: 0,
    signals: {},
    createdAt: 1_700_000_000_000,
    updatedAt: 1_700_000_000_000,
    ...overrides,
  };
}

beforeAll(() => {
  shutdownManager();
});

afterEach(() => {
  resetClock();
  shutdownManager();
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('Workflow SQLite PRAGMAs and AgentJournal safe PRAGMAs', () => {
  test('Test 1: WorkflowStore applies safe WAL performance PRAGMAs and preserves linear + saga durability & recovery', async () => {
    const dir = createTempDir('sqlite-wf');
    const dbPath = join(dir, 'workflow.db');
    const store = new WorkflowStore(dbPath);
    try {
      const db = store.getDatabase();
      const journalMode = db
        .query<{ journal_mode: string }, []>('PRAGMA journal_mode')
        .get()?.journal_mode;
      const synchronous = db
        .query<{ synchronous: number }, []>('PRAGMA synchronous')
        .get()?.synchronous;
      const cacheSize = db.query<{ cache_size: number }, []>('PRAGMA cache_size').get()?.cache_size;
      const tempStore = db.query<{ temp_store: number }, []>('PRAGMA temp_store').get()?.temp_store;
      const walAutocheckpoint = db
        .query<{ wal_autocheckpoint: number }, []>('PRAGMA wal_autocheckpoint')
        .get()?.wal_autocheckpoint;
      const journalSizeLimit = db
        .query<{ journal_size_limit: number }, []>('PRAGMA journal_size_limit')
        .get()?.journal_size_limit;
      const busyTimeout = db.query<{ timeout: number }, []>('PRAGMA busy_timeout').get()?.timeout;
      const mmapSize = db.query<{ mmap_size: number }, []>('PRAGMA mmap_size').get()?.mmap_size;

      expect(journalMode?.toLowerCase()).toBe('wal');
      expect(synchronous).toBe(1); // NORMAL
      expect(cacheSize).toBe(-64000);
      expect(tempStore).toBe(2); // MEMORY
      expect(walAutocheckpoint).toBe(8000);
      expect(journalSizeLimit).toBe(67108864);
      expect(busyTimeout).toBe(5000);
      expect(mmapSize).toBeGreaterThanOrEqual(0);
    } finally {
      store.close();
    }

    // Verify ':memory:' WorkflowStore also initializes and operates cleanly
    const memStore = new WorkflowStore(':memory:');
    try {
      const memDb = memStore.getDatabase();
      expect(
        memDb.query<{ journal_mode: string }, []>('PRAGMA journal_mode').get()?.journal_mode
      ).toBe('memory');
      expect(
        memDb.query<{ synchronous: number }, []>('PRAGMA synchronous').get()?.synchronous
      ).toBe(2);
      expect(memDb.query<{ cache_size: number }, []>('PRAGMA cache_size').get()?.cache_size).toBe(
        -64000
      );
      expect(memDb.query<{ temp_store: number }, []>('PRAGMA temp_store').get()?.temp_store).toBe(
        2
      );
      memStore.save(makeExecution({ id: 'wf_mem_1' }));
      expect(memStore.get('wf_mem_1')?.workflowName).toBe('orders');
    } finally {
      memStore.close();
    }

    // Execute a multi-step linear workflow and a compensating saga workflow, then reopen store
    const compensated: string[] = [];
    const linearWf = new Workflow<{ amount: number }>('linear-checkout')
      .step('validate', async (ctx) => ({ amount: ctx.input.amount }))
      .step('tax', async (ctx) => ({
        total: (ctx.steps.validate as { amount: number }).amount + 15,
      }))
      .step('receipt', async (ctx) => ({
        code: `R-${(ctx.steps.tax as { total: number }).total}`,
      }));

    const sagaWf = new Workflow<{ failShip: boolean }>('saga-checkout')
      .step('reserve', async () => ({ reservationId: 'res-1' }), {
        compensate: async () => {
          compensated.push('reserve');
        },
      })
      .step('charge', async () => ({ chargeId: 'chg-1' }), {
        compensate: async () => {
          compensated.push('charge');
        },
      })
      .step(
        'ship',
        async (ctx) => {
          if (ctx.input.failShip) throw new Error('carrier unavailable');
          return { trackingId: 'trk-1' };
        },
        { retry: 1 }
      );

    const engine = new Engine({
      embedded: true,
      dataPath: dbPath,
      queueName: `wf-pragmas-${crypto.randomUUID()}`,
    });
    let linearId = '';
    let sagaId = '';
    try {
      engine.register(linearWf);
      engine.register(sagaWf);

      const linearRun = await engine.start('linear-checkout', { amount: 85 });
      linearId = linearRun.id;
      const linearDone = await engine.waitForCompletion(linearId, { timeoutMs: 5_000 });
      expect(linearDone.state).toBe('completed');
      expect(linearDone.steps.receipt?.result).toEqual({ code: 'R-100' });

      const sagaRun = await engine.start('saga-checkout', { failShip: true });
      sagaId = sagaRun.id;
      const sagaDone = await engine.waitForCompletion(sagaId, { timeoutMs: 5_000 });
      expect(sagaDone.state).toBe('failed');
      expect(compensated).toEqual(['charge', 'reserve']);
    } finally {
      await engine.close();
    }

    // Reopen WorkflowStore on disk and verify full durability + interrupted run recovery
    const reopened = new WorkflowStore(dbPath);
    try {
      const persistedLinear = reopened.get(linearId);
      expect(persistedLinear?.state).toBe('completed');
      expect(persistedLinear?.steps.receipt?.result).toEqual({ code: 'R-100' });

      const persistedSaga = reopened.get(sagaId);
      expect(persistedSaga?.state).toBe('failed');
      expect(persistedSaga?.rollbackStatus).toBe('completed');
      expect(persistedSaga?.steps.reserve?.compensation?.status).toBe('compensated');

      // Seed an interrupted running execution at step 1 and recover via a new Engine
      reopened.save(
        makeExecution({
          id: 'wf_interrupted_linear',
          workflowName: 'linear-checkout',
          state: 'running',
          input: { amount: 200 },
          steps: { validate: { status: 'completed', result: { amount: 200 }, attempts: 1 } },
          currentNodeIndex: 1,
        })
      );
    } finally {
      reopened.close();
    }

    const recoveryEngine = new Engine({
      embedded: true,
      dataPath: dbPath,
      queueName: `wf-pragmas-recover-${crypto.randomUUID()}`,
    });
    try {
      recoveryEngine.register(linearWf);
      const recovered = await recoveryEngine.recover();
      expect(recovered.total).toBeGreaterThanOrEqual(1);
      expect(recovered.running).toBe(1);
      const recoveredDone = await recoveryEngine.waitForCompletion('wf_interrupted_linear', {
        timeoutMs: 5_000,
      });
      expect(recoveredDone.state).toBe('completed');
      expect(recoveredDone.steps.receipt?.result).toEqual({ code: 'R-215' });
    } finally {
      await recoveryEngine.close();
    }
  });

  test('Test 3: AgentJournal preserves PRAGMA synchronous = FULL (2), applies safe cache/temp PRAGMAs, and caches prepared statements', () => {
    const dir = createTempDir('agent-journal');
    const journalPath = join(dir, 'agent-journal.db');
    const journal = new AgentJournal(journalPath, { maxEventsPerRun: 2 });

    try {
      const db = (journal as unknown as { db: Database }).db;
      expect(
        db
          .query<{ journal_mode: string }, []>('PRAGMA journal_mode')
          .get()
          ?.journal_mode.toLowerCase()
      ).toBe('wal');
      // Documented durability contract: PRAGMA synchronous = FULL (2)
      expect(db.query<{ synchronous: number }, []>('PRAGMA synchronous').get()?.synchronous).toBe(
        2
      );
      expect(db.query<{ cache_size: number }, []>('PRAGMA cache_size').get()?.cache_size).toBe(
        -16000
      );
      expect(db.query<{ temp_store: number }, []>('PRAGMA temp_store').get()?.temp_store).toBe(2);
      expect(
        db.query<{ mmap_size: number }, []>('PRAGMA mmap_size').get()?.mmap_size
      ).toBeGreaterThanOrEqual(0);

      // Spy on db.query and db.prepare AFTER construction to verify statement caching
      const origQuery = db.query.bind(db);
      const origPrepare = db.prepare.bind(db);
      let runtimeCompileCalls = 0;
      (db as unknown as { query: typeof db.query }).query = ((
        ...args: Parameters<typeof db.query>
      ) => {
        runtimeCompileCalls++;
        return origQuery(...args);
      }) as typeof db.query;
      (db as unknown as { prepare: typeof db.prepare }).prepare = ((
        ...args: Parameters<typeof db.prepare>
      ) => {
        runtimeCompileCalls++;
        return origPrepare(...args);
      }) as typeof db.prepare;

      journal.checkpointSession('run-1', 'step-1', 'sess-1');
      expect(journal.getSession('run-1', 'step-1')).toBe('sess-1');

      const c1 = journal.append('run-1', 'step-1', { type: 'session', sessionId: 'sess-2' });
      expect(journal.getSession('run-1', 'step-1')).toBe('sess-2');
      const c2 = journal.append('run-1', 'step-1', { type: 'progress', message: 'p1' });
      const c3 = journal.append('run-1', 'step-1', { type: 'progress', message: 'p2' });
      expect(c3).toBeGreaterThan(c2);

      const replayed = journal.replay('run-1', { after: 0, limit: 10 });
      expect(replayed.gap).toEqual({ droppedThrough: c1 });
      expect(replayed.events.map((e) => e.cursor)).toEqual([c2, c3]);

      const runId = { executionId: 'run-1', stepId: 'step-1' };
      expect(journal.claimEffect(runId, 'tool:1', 'tok-a')).toBe(true);
      expect(journal.claimEffect(runId, 'tool:1', 'tok-b')).toBe(false);
      expect(journal.getEffect(runId, 'tool:1')).toEqual({
        token: 'tok-a',
        status: 'pending',
        result: null,
      });
      expect(journal.replacePending(runId, 'tool:1', 'tok-a', 'tok-b')).toBe(true);
      expect(journal.completeEffect(runId, 'tool:1', 'tok-b', { ok: 42 })).toBe(true);
      expect(journal.getEffect(runId, 'tool:1')?.status).toBe('completed');

      expect(runtimeCompileCalls).toBe(0);
    } finally {
      journal.close();
    }

    // Reopen and verify all durable records survived close()
    const reopened = new AgentJournal(journalPath, { maxEventsPerRun: 2 });
    try {
      expect(reopened.getSession('run-1', 'step-1')).toBe('sess-2');
      const replayed = reopened.replay('run-1', { after: 0, limit: 10 });
      expect(replayed.events.length).toBe(2);
      expect(reopened.getEffect({ executionId: 'run-1', stepId: 'step-1' }, 'tool:1')?.status).toBe(
        'completed'
      );
    } finally {
      reopened.close();
    }
  });

  test('Test 4 [MEDIUM #19]: does not downgrade PRAGMA synchronous to NORMAL or set wal_autocheckpoint when WAL is refused', () => {
    const rawDb = new Database(':memory:');
    const ranPragmas: string[] = [];
    const origRun = rawDb.run.bind(rawDb);
    const origQuery = rawDb.query.bind(rawDb);
    const wrappedDb = new Proxy(rawDb, {
      get(target, prop, receiver) {
        if (prop === 'run') {
          return (sql: string, ...rest: unknown[]) => {
            if (sql.includes('PRAGMA')) ranPragmas.push(sql);
            return (origRun as (...a: unknown[]) => unknown)(sql, ...rest);
          };
        }
        if (prop === 'query') {
          return (sql: string) => {
            if (sql.trim() === 'PRAGMA journal_mode') {
              return { get: () => ({ journal_mode: 'delete' }) };
            }
            if (sql.trim() === 'PRAGMA journal_mode = WAL') {
              ranPragmas.push(sql);
              return { get: () => ({ journal_mode: 'delete' }) };
            }
            return origQuery(sql);
          };
        }
        const val = Reflect.get(target, prop, receiver);
        return typeof val === 'function' ? val.bind(target) : val;
      },
    });
    try {
      initSqliteWorkflowSchema(wrappedDb);
      const joined = ranPragmas.join('\n');
      expect(joined).not.toContain('synchronous = NORMAL');
      expect(joined).not.toContain('wal_autocheckpoint');
      expect(joined).toContain('cache_size = -64000');
      expect(
        rawDb.query<{ synchronous: number }, []>('PRAGMA synchronous').get()?.synchronous
      ).toBe(2);
    } finally {
      rawDb.close();
    }
  });
});
