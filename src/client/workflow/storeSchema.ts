/**
 * SQLite schema initialization and additive migrations for `WorkflowStore`.
 *
 * Extracted from `store.ts` to keep table DDL, idempotent column migrations,
 * and partial-index backfills isolated and easy to audit.
 */

import type { Database } from 'bun:sqlite';
import { unpack } from './storeCodec';
import { executionNeedsRollback, type ExecutionMeta } from './storeExecutionCodec';
import type { ExecutionState } from './types';

const CREATE_TABLE = `
CREATE TABLE IF NOT EXISTS workflow_executions (
  id TEXT PRIMARY KEY,
  workflow_name TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'running',
  input BLOB,
  steps BLOB,
  current_node_index INTEGER NOT NULL DEFAULT 0,
  resolved_steps BLOB,
  signals BLOB,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
)`;

const CREATE_ARCHIVE_TABLE = `
CREATE TABLE IF NOT EXISTS workflow_executions_archive (
  id TEXT PRIMARY KEY,
  workflow_name TEXT NOT NULL,
  state TEXT NOT NULL,
  input BLOB,
  steps BLOB,
  current_node_index INTEGER NOT NULL DEFAULT 0,
  resolved_steps BLOB,
  signals BLOB,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  archived_at INTEGER NOT NULL
)`;

const BASE_INDEXES = [
  `CREATE INDEX IF NOT EXISTS idx_wf_name ON workflow_executions(workflow_name)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_state ON workflow_executions(state)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_created ON workflow_executions(created_at DESC, id DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_name_created ON workflow_executions(workflow_name, created_at DESC, id DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_state_created ON workflow_executions(state, created_at DESC, id DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_name_state_created ON workflow_executions(workflow_name, state, created_at DESC, id DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_state_updated ON workflow_executions(state, updated_at ASC, id ASC)`,
];

const V2_INDEXES = [
  `CREATE INDEX IF NOT EXISTS idx_wf_recoverable
    ON workflow_executions(updated_at ASC, id ASC)
    WHERE state IN ('running', 'waiting', 'compensating')
       OR (state IN ('failed', 'cancelled') AND needs_rollback = 1)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_active_by_name
    ON workflow_executions(workflow_name, created_at DESC, id DESC)
    WHERE state IN ('running', 'waiting', 'compensating', 'compensation-stuck')
       OR (state IN ('failed', 'cancelled') AND needs_rollback = 1)`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_wf_idempotency_key
    ON workflow_executions(workflow_name, idempotency_key)
    WHERE idempotency_key IS NOT NULL`,
];

function addColumnIfMissing(db: Database, table: string, columnSql: string): boolean {
  try {
    db.run(`ALTER TABLE ${table} ADD COLUMN ${columnSql}`);
    return true;
  } catch {
    return false;
  }
}

function backfillV2Columns(db: Database): void {
  const rows = db
    .query<{ id: string; state: ExecutionState; meta: Uint8Array | null }, []>(
      `SELECT id, state, meta FROM workflow_executions`
    )
    .all();
  if (rows.length === 0) return;

  const update = db.prepare(
    `UPDATE workflow_executions
     SET needs_rollback = ?, definition_hash = ?, idempotency_key = ?
     WHERE id = ?`
  );
  const tx = db.transaction(() => {
    for (const row of rows) {
      const meta = (unpack(row.meta) as ExecutionMeta | null) ?? {};
      const needsRollback = executionNeedsRollback({
        state: row.state,
        rollbackStatus: meta.rollbackStatus,
      })
        ? 1
        : 0;
      update.run(needsRollback, meta.definitionHash ?? null, meta.idempotencyKey ?? null, row.id);
    }
  });
  tx.immediate();
}

export function initSqliteWorkflowSchema(db: Database): void {
  db.run('PRAGMA journal_mode = WAL');
  // The Engine hands the SAME dataPath to this store and to its embedded
  // Queue/Worker, so two connections share one file. Five seconds matches the
  // server's own persistence layer.
  db.run('PRAGMA busy_timeout = 5000');
  db.run(CREATE_TABLE);
  db.run(CREATE_ARCHIVE_TABLE);
  for (const statement of BASE_INDEXES) db.run(statement);

  for (const table of ['workflow_executions', 'workflow_executions_archive']) {
    addColumnIfMissing(db, table, 'meta BLOB');
    addColumnIfMissing(db, table, 'idempotency_key TEXT');
    addColumnIfMissing(db, table, 'definition_hash TEXT');
  }
  const addedNeedsRollback = addColumnIfMissing(
    db,
    'workflow_executions',
    'needs_rollback INTEGER NOT NULL DEFAULT 0'
  );
  if (addedNeedsRollback) {
    backfillV2Columns(db);
  }
  for (const statement of V2_INDEXES) db.run(statement);
}
