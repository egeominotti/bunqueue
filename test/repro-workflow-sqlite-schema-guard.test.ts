/**
 * Regression test for Workflow SQLite schema bootstrap & forward-compatibility guard
 * (`src/client/workflow/storeSchema.ts`).
 *
 * Verifies:
 * 1. Legacy v1 -> v2 upgrade backfills `needs_rollback` and records `workflow_schema_migrations`
 *    with `version = 2, min_compatible_version = 2`.
 * 2. Existing v2 databases without `workflow_schema_migrations` backfill the migrations table
 *    idempotently without re-running v2 backfill or losing rows.
 * 3. Non-duplicate-column `ALTER TABLE` failures (e.g. `SQLITE_READONLY`) are propagated cleanly
 *    instead of being swallowed by `addColumnIfMissing()`.
 * 4. Expand-and-contract additive `v3` (`min_compatible_version = 2`) opens and operates cleanly
 *    without running v2 DDL over v3, while breaking (`min = 3`, `NULL`, `<= 0`, mixed
 *    `(v3, min=0) + (v4, min=2)`, missing required v2 column/index, or `PRAGMA user_version = 99`
 *    without migrations table) fail closed.
 */

import { describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { WorkflowStore } from '../src/client/workflow/store';
import {
  WORKFLOW_SQLITE_SCHEMA_VERSION,
  initSqliteWorkflowSchema,
} from '../src/client/workflow/storeSchema';

async function withTempDir(run: (dir: string) => Promise<void>) {
  const dir = await mkdtemp(join(tmpdir(), 'bq-wf-sqlite-schema-'));
  try {
    await run(dir);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

describe('Workflow SQLite schema bootstrap and forward-compatibility guard', () => {
  test('migrates legacy v1 -> v2 with backfill and records workflow_schema_migrations', async () => {
    await withTempDir(async (dir) => {
      const dbPath = join(dir, 'legacy-v1.db');
      const raw = new Database(dbPath);
      raw.run(`
        CREATE TABLE workflow_executions (
          id TEXT PRIMARY KEY,
          workflow_name TEXT NOT NULL,
          state TEXT NOT NULL DEFAULT 'running',
          input BLOB, steps BLOB, current_node_index INTEGER NOT NULL DEFAULT 0,
          resolved_steps BLOB, signals BLOB, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
        );
        INSERT INTO workflow_executions (id, workflow_name, state, current_node_index, created_at, updated_at)
        VALUES ('legacy-failed-1', 'saga', 'failed', 1, 1000, 1000);
      `);
      raw.close();

      const store = new WorkflowStore(dbPath);
      try {
        expect(store.listRecoverable().some((e) => e.id === 'legacy-failed-1')).toBe(true);
      } finally {
        store.close();
      }

      const verify = new Database(dbPath, { readonly: true });
      try {
        const row = verify
          .query<{ version: number; min_compatible_version: number | null }, []>(
            'SELECT version, min_compatible_version FROM workflow_schema_migrations WHERE version = 2'
          )
          .get();
        expect(row).toEqual({
          version: WORKFLOW_SQLITE_SCHEMA_VERSION,
          min_compatible_version: WORKFLOW_SQLITE_SCHEMA_VERSION,
        });
      } finally {
        verify.close();
      }
    });
  });

  test('existing v2 DB without workflow_schema_migrations backfills migrations table without re-running v2 backfill or losing rows', async () => {
    await withTempDir(async (dir) => {
      const dbPath = join(dir, 'existing-v2.db');
      const init = new WorkflowStore(dbPath);
      init.close();

      // Drop migrations table and insert a failed row with explicit needs_rollback = 0
      // (if backfillV2Columns erroneously re-ran, it would flip needs_rollback back to 1!)
      const raw = new Database(dbPath);
      raw.run(`
        DROP TABLE workflow_schema_migrations;
        INSERT INTO workflow_executions (
          id, workflow_name, state, current_node_index, created_at, updated_at, needs_rollback
        ) VALUES ('v2-existing-row', 'saga', 'failed', 1, 1000, 1000, 0);
      `);
      raw.close();

      const reopened = new WorkflowStore(dbPath);
      try {
        expect(reopened.get('v2-existing-row')?.state).toBe('failed');
        expect(reopened.listRecoverable().some((e) => e.id === 'v2-existing-row')).toBe(false);
      } finally {
        reopened.close();
      }

      const verify = new Database(dbPath, { readonly: true });
      try {
        const row = verify
          .query<{ version: number; min_compatible_version: number | null }, []>(
            'SELECT version, min_compatible_version FROM workflow_schema_migrations WHERE version = 2'
          )
          .get();
        expect(row).toEqual({
          version: WORKFLOW_SQLITE_SCHEMA_VERSION,
          min_compatible_version: WORKFLOW_SQLITE_SCHEMA_VERSION,
        });
      } finally {
        verify.close();
      }
    });
  });

  test('propagates SQLITE_READONLY directly inside addColumnIfMissing instead of swallowing ALTER TABLE errors', () => {
    const db = new Database(':memory:');
    try {
      // Pre-create v1 tables, workflow_schema_migrations (with min_compatible_version so its
      // ALTER TABLE exercises duplicate-column swallowing), and all 7 BASE_INDEXES so every
      // statement before addColumnIfMissing(db, 'workflow_executions', 'meta BLOB') succeeds.
      db.run(`
        CREATE TABLE workflow_schema_migrations (
          version INTEGER PRIMARY KEY,
          applied_at INTEGER NOT NULL,
          min_compatible_version INTEGER
        );
        CREATE TABLE workflow_executions (
          id TEXT PRIMARY KEY,
          workflow_name TEXT NOT NULL,
          state TEXT NOT NULL DEFAULT 'running',
          input BLOB, steps BLOB, current_node_index INTEGER NOT NULL DEFAULT 0,
          resolved_steps BLOB, signals BLOB, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
        );
        CREATE TABLE workflow_executions_archive (
          id TEXT PRIMARY KEY,
          workflow_name TEXT NOT NULL,
          state TEXT NOT NULL,
          input BLOB, steps BLOB, current_node_index INTEGER NOT NULL DEFAULT 0,
          resolved_steps BLOB, signals BLOB, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
          archived_at INTEGER NOT NULL
        );
        CREATE INDEX idx_wf_name ON workflow_executions(workflow_name);
        CREATE INDEX idx_wf_state ON workflow_executions(state);
        CREATE INDEX idx_wf_created ON workflow_executions(created_at DESC, id DESC);
        CREATE INDEX idx_wf_name_created ON workflow_executions(workflow_name, created_at DESC, id DESC);
        CREATE INDEX idx_wf_state_created ON workflow_executions(state, created_at DESC, id DESC);
        CREATE INDEX idx_wf_name_state_created ON workflow_executions(workflow_name, state, created_at DESC, id DESC);
        CREATE INDEX idx_wf_state_updated ON workflow_executions(state, updated_at ASC, id ASC);
      `);

      const origRun = db.run.bind(db);
      let alterExecCalls = 0;
      (db as unknown as { run: (sql: string) => unknown }).run = (sql: string) => {
        if (/^ALTER TABLE workflow_executions ADD COLUMN\b/i.test(sql)) {
          alterExecCalls++;
          origRun('PRAGMA query_only = ON');
        }
        return origRun(sql);
      };

      expect(() => initSqliteWorkflowSchema(db)).toThrow(/readonly|read-only|SQLITE_READONLY/i);
      // Must fail on the very first ALTER TABLE without swallowing and continuing to V2_INDEXES
      expect(alterExecCalls).toBe(1);
    } finally {
      db.close();
    }
  });

  test('allows additive v3 (min_compatible_version <= 2) without downgrading DDL and fails closed on breaking, corrupted, or drifted future schemas', async () => {
    await withTempDir(async (dir) => {
      const dbPath = join(dir, 'expand-contract.db');
      const init = new WorkflowStore(dbPath);
      init.close();

      // 1. Additive v3 expand migration (new column + index, min_compatible_version = 2)
      const raw = new Database(dbPath);
      raw.run(`
        ALTER TABLE workflow_executions ADD COLUMN future_trace_id TEXT;
        CREATE INDEX idx_wf_future_trace ON workflow_executions(future_trace_id);
        INSERT INTO workflow_schema_migrations (version, applied_at, min_compatible_version)
        VALUES (3, ${Date.now()}, 2);
      `);
      raw.close();

      // v2 store opens cleanly and saves/loads executions on expanded v3 schema
      const store = new WorkflowStore(dbPath);
      try {
        store.save({
          id: 'wf-v3-compat',
          workflowName: 'deploy',
          state: 'running',
          input: { ok: true },
          steps: {},
          currentNodeIndex: 0,
          resolvedSteps: [],
          signals: {},
          createdAt: Date.now(),
          updatedAt: Date.now(),
        });
        expect(store.get('wf-v3-compat')?.workflowName).toBe('deploy');
      } finally {
        store.close();
      }

      // 2. Mixed corrupted (v3, min=0) + valid (v4, min=2) MUST fail closed
      const raw2 = new Database(dbPath);
      raw2.run(`
        UPDATE workflow_schema_migrations SET min_compatible_version = 0 WHERE version = 3;
        INSERT INTO workflow_schema_migrations (version, applied_at, min_compatible_version)
        VALUES (4, ${Date.now()}, 2);
      `);
      raw2.close();
      expect(() => new WorkflowStore(dbPath)).toThrow(
        `Workflow SQLite schema version 4 is newer than supported version ${WORKFLOW_SQLITE_SCHEMA_VERSION}`
      );

      // 3. Intermediate breaking (v3, min=3) + (v4, min=2) MUST fail closed
      const raw3 = new Database(dbPath);
      raw3.run(
        `UPDATE workflow_schema_migrations SET min_compatible_version = 3 WHERE version = 3`
      );
      raw3.close();
      expect(() => new WorkflowStore(dbPath)).toThrow(
        `Workflow SQLite schema version 4 is newer than supported version ${WORKFLOW_SQLITE_SCHEMA_VERSION}`
      );

      // 4. Drifted archive column (steps dropped) under compatible v3/v4 MUST fail closed!
      const raw4a = new Database(dbPath);
      raw4a.run(`
        UPDATE workflow_schema_migrations SET min_compatible_version = 2 WHERE version = 3;
        ALTER TABLE workflow_executions_archive DROP COLUMN steps;
      `);
      raw4a.close();
      expect(() => new WorkflowStore(dbPath)).toThrow(
        `Workflow SQLite schema version 4 is incompatible with supported version ${WORKFLOW_SQLITE_SCHEMA_VERSION}`
      );

      // Restore archive column, then drop required v2 index -> MUST still fail closed (never re-creates over v4!)
      const raw4b = new Database(dbPath);
      raw4b.run(`
        ALTER TABLE workflow_executions_archive ADD COLUMN steps BLOB;
        DROP INDEX idx_wf_recoverable;
      `);
      raw4b.close();
      expect(() => new WorkflowStore(dbPath)).toThrow(
        `Workflow SQLite schema version 4 is incompatible with supported version ${WORKFLOW_SQLITE_SCHEMA_VERSION}`
      );

      // 5. Legacy workflow DB with workflow_executions + PRAGMA user_version > 2 and no migrations table
      //    MUST fail closed AND close its SQLite handle cleanly (no leak)
      const userVerPath = join(dir, 'future-user-ver.db');
      const rawUv = new Database(userVerPath);
      rawUv.run(`
        CREATE TABLE workflow_executions (id TEXT PRIMARY KEY);
        PRAGMA user_version = 99;
      `);
      rawUv.close();

      const origClose = Database.prototype.close;
      let closeCalls = 0;
      Database.prototype.close = function (...args: Parameters<Database['close']>) {
        closeCalls++;
        return origClose.apply(this, args);
      };
      try {
        expect(() => new WorkflowStore(userVerPath)).toThrow(
          `Workflow SQLite schema version 99 is newer than supported version ${WORKFLOW_SQLITE_SCHEMA_VERSION}`
        );
        expect(closeCalls).toBe(1);
      } finally {
        Database.prototype.close = origClose;
      }

      // 6. Unrelated shared SQLite DB with PRAGMA user_version = 99 and NO workflow_executions table
      //    MUST initialize WorkflowStore cleanly without rejecting or altering user_version
      const sharedPath = join(dir, 'shared-host-app.db');
      const rawShared = new Database(sharedPath);
      rawShared.run('CREATE TABLE host_app_items (id TEXT PRIMARY KEY); PRAGMA user_version = 99;');
      rawShared.close();
      const sharedStore = new WorkflowStore(sharedPath);
      try {
        expect(sharedStore.get('missing')).toBeNull();
      } finally {
        sharedStore.close();
      }
      const verifyShared = new Database(sharedPath, { readonly: true });
      try {
        expect(
          verifyShared.query<{ user_version: number }, []>('PRAGMA user_version').get()
            ?.user_version
        ).toBe(99);
      } finally {
        verifyShared.close();
      }
    });
  });
});
