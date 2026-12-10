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

export const WORKFLOW_SQLITE_SCHEMA_VERSION = 2;
/** Minimum workflow SQLite schema version compatible during expand-and-contract upgrades. */
export const WORKFLOW_SQLITE_MIN_COMPATIBLE_SCHEMA_VERSION = WORKFLOW_SQLITE_SCHEMA_VERSION;

const CREATE_MIGRATIONS_TABLE = `
CREATE TABLE IF NOT EXISTS workflow_schema_migrations (
  version INTEGER PRIMARY KEY,
  applied_at INTEGER NOT NULL,
  min_compatible_version INTEGER
)`;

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

const REQUIRED_EXEC_COLUMNS =
  'id,workflow_name,state,input,steps,current_node_index,resolved_steps,signals,meta,idempotency_key,definition_hash,needs_rollback,created_at,updated_at'.split(
    ','
  );
const REQUIRED_ARCHIVE_COLUMNS =
  'id,workflow_name,state,input,steps,current_node_index,resolved_steps,signals,meta,idempotency_key,definition_hash,created_at,updated_at,archived_at'.split(
    ','
  );
const REQUIRED_INDEX_NAMES =
  'idx_wf_name,idx_wf_state,idx_wf_created,idx_wf_name_created,idx_wf_state_created,idx_wf_name_state_created,idx_wf_state_updated,idx_wf_recoverable,idx_wf_active_by_name,idx_wf_idempotency_key'.split(
    ','
  );

function isDuplicateColumnError(error: unknown): boolean {
  return (
    error instanceof Error && /^duplicate column name: [A-Za-z_][A-Za-z0-9_]*$/i.test(error.message)
  );
}

function addColumnIfMissing(db: Database, table: string, columnSql: string): boolean {
  try {
    db.run(`ALTER TABLE ${table} ADD COLUMN ${columnSql}`);
    return true;
  } catch (error) {
    if (isDuplicateColumnError(error)) return false;
    throw error;
  }
}

function sqliteTableExists(db: Database, name: string): boolean {
  return (
    db
      .query<{ name: string }, [string]>(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?"
      )
      .get(name) !== null
  );
}

function sqliteColumns(db: Database, table: string): Set<string> {
  const rows = db.query<{ name: string }, []>(`PRAGMA table_info(${table})`).all();
  return new Set(rows.map((r) => r.name));
}

function hasCurrentSqliteWorkflowSchema(db: Database): boolean {
  if (
    !sqliteTableExists(db, 'workflow_executions') ||
    !sqliteTableExists(db, 'workflow_executions_archive')
  ) {
    return false;
  }
  const execCols = sqliteColumns(db, 'workflow_executions');
  if (!REQUIRED_EXEC_COLUMNS.every((c) => execCols.has(c))) return false;
  const archiveCols = sqliteColumns(db, 'workflow_executions_archive');
  if (!REQUIRED_ARCHIVE_COLUMNS.every((c) => archiveCols.has(c))) return false;
  const indexes = new Set(
    db
      .query<{ name: string }, []>(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'workflow_executions'"
      )
      .all()
      .map((r) => r.name)
  );
  return REQUIRED_INDEX_NAMES.every((name) => indexes.has(name));
}

type SqliteWorkflowCompatState = 'migrate' | 'current' | 'compatible-newer';

function evaluateSqliteWorkflowSchemaCompatibility(db: Database): {
  state: SqliteWorkflowCompatState;
  latest: number;
} {
  if (!sqliteTableExists(db, 'workflow_schema_migrations')) {
    if (sqliteTableExists(db, 'workflow_executions')) {
      const userVersion =
        db.query<{ user_version: number }, []>('PRAGMA user_version').get()?.user_version ?? 0;
      if (userVersion > WORKFLOW_SQLITE_SCHEMA_VERSION) {
        throw new Error(
          `Workflow SQLite schema version ${userVersion} is newer than supported version ${WORKFLOW_SQLITE_SCHEMA_VERSION}`
        );
      }
    }
    return { state: 'migrate', latest: 0 };
  }

  const cols = sqliteColumns(db, 'workflow_schema_migrations');
  const hasMinCol = cols.has('min_compatible_version');
  const rows = hasMinCol
    ? db
        .query<{ version: number; min_compatible_version: number | null }, []>(
          'SELECT version, min_compatible_version FROM workflow_schema_migrations'
        )
        .all()
    : db
        .query<{ version: number }, []>('SELECT version FROM workflow_schema_migrations')
        .all()
        .map((r) => ({ version: r.version, min_compatible_version: null }));

  let latest = 0;
  let hasCurrent = false;
  const newerRows: Array<{ version: number; min: number | null }> = [];
  for (const row of rows) {
    if (row.version > latest) latest = row.version;
    if (row.version === WORKFLOW_SQLITE_SCHEMA_VERSION) hasCurrent = true;
    if (row.version > WORKFLOW_SQLITE_SCHEMA_VERSION) {
      newerRows.push({ version: row.version, min: row.min_compatible_version });
    }
  }

  if (latest > WORKFLOW_SQLITE_SCHEMA_VERSION) {
    const allCompatible =
      hasMinCol &&
      newerRows.length > 0 &&
      newerRows.every(
        (r) =>
          r.min !== null &&
          Number.isSafeInteger(r.min) &&
          r.min >= 1 &&
          r.min <= WORKFLOW_SQLITE_SCHEMA_VERSION
      );
    if (allCompatible) return { state: 'compatible-newer', latest };
    throw new Error(
      `Workflow SQLite schema version ${latest} is newer than supported version ${WORKFLOW_SQLITE_SCHEMA_VERSION}`
    );
  }

  if (hasCurrent && hasMinCol && hasCurrentSqliteWorkflowSchema(db)) {
    return { state: 'current', latest };
  }
  return { state: 'migrate', latest };
}

function backfillV2Columns(db: Database): void {
  const rows = db
    .query<{ id: string; state: ExecutionState; meta: Uint8Array | null }, []>(
      'SELECT id, state, meta FROM workflow_executions'
    )
    .all();
  if (rows.length === 0) return;
  const update = db.prepare(
    'UPDATE workflow_executions SET needs_rollback = ?, definition_hash = ?, idempotency_key = ? WHERE id = ?'
  );
  for (const row of rows) {
    const meta = (unpack(row.meta) as ExecutionMeta | null) ?? {};
    const nr = executionNeedsRollback({ state: row.state, rollbackStatus: meta.rollbackStatus })
      ? 1
      : 0;
    update.run(nr, meta.definitionHash ?? null, meta.idempotencyKey ?? null, row.id);
  }
}

const WORKFLOW_SQLITE_WAL_PRAGMAS =
  'PRAGMA synchronous = NORMAL; PRAGMA wal_autocheckpoint = 8000;';
const WORKFLOW_SQLITE_COMMON_PRAGMAS =
  'PRAGMA journal_size_limit = 67108864; PRAGMA cache_size = -64000; PRAGMA temp_store = MEMORY; PRAGMA mmap_size = 268435456;';

function readJournalMode(db: Database, sql: string): string | undefined {
  return db.query<{ journal_mode: string }, []>(sql).get()?.journal_mode?.toLowerCase();
}

function applySqliteWorkflowPragmas(db: Database): void {
  let mode = readJournalMode(db, 'PRAGMA journal_mode');
  if (mode !== 'wal' && mode !== 'memory') mode = readJournalMode(db, 'PRAGMA journal_mode = WAL');
  if (mode === 'wal') db.run(WORKFLOW_SQLITE_WAL_PRAGMAS);
  db.run(WORKFLOW_SQLITE_COMMON_PRAGMAS);
}

function assertCompatibleState(
  db: Database,
  compat: { state: SqliteWorkflowCompatState; latest: number }
): boolean {
  if (compat.state === 'current') return true;
  if (compat.state !== 'compatible-newer') return false;
  if (!hasCurrentSqliteWorkflowSchema(db)) {
    throw new Error(
      `Workflow SQLite schema version ${compat.latest} is incompatible with supported version ${WORKFLOW_SQLITE_SCHEMA_VERSION}`
    );
  }
  return true;
}

export function initSqliteWorkflowSchema(db: Database): void {
  // Engine shares dataPath with embedded Queue/Worker; 5s matches server persistence.
  db.run('PRAGMA busy_timeout = 5000');
  if (assertCompatibleState(db, evaluateSqliteWorkflowSchemaCompatibility(db))) {
    applySqliteWorkflowPragmas(db);
    return;
  }
  applySqliteWorkflowPragmas(db);
  db.transaction(() => {
    if (assertCompatibleState(db, evaluateSqliteWorkflowSchemaCompatibility(db))) return;
    db.run(CREATE_MIGRATIONS_TABLE);
    addColumnIfMissing(db, 'workflow_schema_migrations', 'min_compatible_version INTEGER');
    db.run(CREATE_TABLE);
    db.run(CREATE_ARCHIVE_TABLE);
    for (const statement of BASE_INDEXES) db.run(statement);
    for (const table of ['workflow_executions', 'workflow_executions_archive']) {
      addColumnIfMissing(db, table, 'meta BLOB');
      addColumnIfMissing(db, table, 'idempotency_key TEXT');
      addColumnIfMissing(db, table, 'definition_hash TEXT');
    }
    if (addColumnIfMissing(db, 'workflow_executions', 'needs_rollback INTEGER NOT NULL DEFAULT 0'))
      backfillV2Columns(db);
    for (const statement of V2_INDEXES) db.run(statement);
    db.prepare(
      `INSERT INTO workflow_schema_migrations (version, applied_at, min_compatible_version)
       VALUES (?, ?, ?)
       ON CONFLICT (version) DO UPDATE SET
         min_compatible_version = CASE
           WHEN workflow_schema_migrations.min_compatible_version IS NULL
             OR workflow_schema_migrations.min_compatible_version < 1
           THEN excluded.min_compatible_version
           ELSE workflow_schema_migrations.min_compatible_version
         END`
    ).run(
      WORKFLOW_SQLITE_SCHEMA_VERSION,
      Date.now(),
      WORKFLOW_SQLITE_MIN_COMPATIBLE_SCHEMA_VERSION
    );
  }).immediate();
}
