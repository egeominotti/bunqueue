/**
 * Advisory-locked schema initialization and migrations for the PostgreSQL workflow store.
 *
 * Multiple Kubernetes pods booting simultaneously run `ensureWorkflowPostgresSchema`
 * concurrently; `pg_advisory_xact_lock` serializes DDL safely across replicas.
 */

import type { SQL, TransactionSQL } from 'bun';
import { postgresAdvisoryLockName } from '../../infrastructure/persistence/postgres/advisoryLocks';
import {
  backfillMinCompatibleVersionColumn,
  evaluatePostgresSchemaCompatibility,
} from '../../infrastructure/persistence/postgres/schemaCompatibility';
import { clock } from './clock';
import { runWorkflowPgTx } from './postgresConfig';
import { unpack } from './storeCodec';
import { executionNeedsRollback, type ExecutionMeta } from './storeExecutionCodec';
import type { ExecutionState } from './types';

export const WORKFLOW_POSTGRES_SCHEMA_VERSION = 2;
/** Minimum workflow engine schema version compatible during expand-and-contract rolling upgrades. */
export const WORKFLOW_POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = WORKFLOW_POSTGRES_SCHEMA_VERSION;

const SCHEMA_LOCK_NAME = postgresAdvisoryLockName('workflow', 'schema');

const V1_DDL_STATEMENTS: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS bunqueue_workflow_schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at BIGINT NOT NULL,
    min_compatible_version INTEGER
  )`,
  `ALTER TABLE bunqueue_workflow_schema_migrations
    ADD COLUMN IF NOT EXISTS min_compatible_version INTEGER`,
  `CREATE TABLE IF NOT EXISTS bunqueue_workflow_executions (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'running',
    input BYTEA,
    steps BYTEA,
    current_node_index INTEGER NOT NULL DEFAULT 0,
    resolved_steps BYTEA,
    signals BYTEA,
    meta BYTEA,
    parent_execution_id TEXT,
    wait_deadline_at BIGINT,
    lease_kind TEXT,
    lease_owner TEXT,
    lease_token TEXT,
    lease_node_index INTEGER,
    lease_until BIGINT,
    needs_rollback BOOLEAN NOT NULL DEFAULT FALSE,
    idempotency_key TEXT,
    definition_hash TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (namespace, id)
  )`,
  `CREATE TABLE IF NOT EXISTS bunqueue_workflow_executions_archive (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    state TEXT NOT NULL,
    input BYTEA,
    steps BYTEA,
    current_node_index INTEGER NOT NULL DEFAULT 0,
    resolved_steps BYTEA,
    signals BYTEA,
    meta BYTEA,
    parent_execution_id TEXT,
    idempotency_key TEXT,
    definition_hash TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    archived_at BIGINT NOT NULL,
    PRIMARY KEY (namespace, id)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_wf_pg_created
    ON bunqueue_workflow_executions (namespace, created_at DESC, id DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_pg_name_created
    ON bunqueue_workflow_executions (namespace, workflow_name, created_at DESC, id DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_pg_state_created
    ON bunqueue_workflow_executions (namespace, state, created_at DESC, id DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_pg_name_state_created
    ON bunqueue_workflow_executions (namespace, workflow_name, state, created_at DESC, id DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_pg_state_updated
    ON bunqueue_workflow_executions (namespace, state, updated_at ASC, id ASC)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_pg_parent
    ON bunqueue_workflow_executions (namespace, parent_execution_id, workflow_name, created_at ASC, id ASC)
    WHERE parent_execution_id IS NOT NULL`,
  `CREATE INDEX IF NOT EXISTS idx_wf_pg_wait_deadline
    ON bunqueue_workflow_executions (namespace, wait_deadline_at ASC, id ASC)
    WHERE state = 'waiting' AND wait_deadline_at IS NOT NULL`,
];

const V2_UPGRADE_STATEMENTS: readonly string[] = [
  `ALTER TABLE bunqueue_workflow_executions
    ADD COLUMN IF NOT EXISTS needs_rollback BOOLEAN NOT NULL DEFAULT FALSE`,
  `ALTER TABLE bunqueue_workflow_executions
    ADD COLUMN IF NOT EXISTS idempotency_key TEXT`,
  `ALTER TABLE bunqueue_workflow_executions
    ADD COLUMN IF NOT EXISTS definition_hash TEXT`,
  `ALTER TABLE bunqueue_workflow_executions_archive
    ADD COLUMN IF NOT EXISTS idempotency_key TEXT`,
  `ALTER TABLE bunqueue_workflow_executions_archive
    ADD COLUMN IF NOT EXISTS definition_hash TEXT`,
];

const V2_INDEX_STATEMENTS: readonly string[] = [
  `CREATE INDEX IF NOT EXISTS idx_wf_pg_recoverable
    ON bunqueue_workflow_executions (namespace, updated_at ASC, id ASC)
    WHERE state IN ('running', 'waiting', 'compensating')
       OR (state IN ('failed', 'cancelled') AND needs_rollback = TRUE)`,
  `CREATE INDEX IF NOT EXISTS idx_wf_pg_active_by_name
    ON bunqueue_workflow_executions (namespace, workflow_name, created_at DESC, id DESC)
    WHERE state IN ('running', 'waiting', 'compensating', 'compensation-stuck')
       OR (state IN ('failed', 'cancelled') AND needs_rollback = TRUE)`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_wf_pg_idempotency_key
    ON bunqueue_workflow_executions (namespace, workflow_name, idempotency_key)
    WHERE idempotency_key IS NOT NULL`,
];

async function backfillV2Columns(tx: TransactionSQL): Promise<void> {
  const rows = await tx<
    Array<{ namespace: string; id: string; state: ExecutionState; meta: Uint8Array | null }>
  >`
    SELECT namespace, id, state, meta
    FROM bunqueue_workflow_executions
    WHERE meta IS NOT NULL OR state IN ('failed', 'cancelled')
  `;
  for (const row of rows) {
    const meta = (unpack(row.meta) as ExecutionMeta | null) ?? {};
    const needsRollback = executionNeedsRollback({
      state: row.state,
      rollbackStatus: meta.rollbackStatus,
    });
    const defHash = meta.definitionHash ?? null;
    const idemKey = meta.idempotencyKey ?? null;
    if (needsRollback || defHash !== null || idemKey !== null) {
      await tx`
        UPDATE bunqueue_workflow_executions
        SET needs_rollback = ${needsRollback},
            definition_hash = ${defHash},
            idempotency_key = ${idemKey}
        WHERE namespace = ${row.namespace} AND id = ${row.id}
      `;
    }
  }
}

const REQUIRED_EXEC_COLUMNS =
  'namespace,id,workflow_name,state,input,steps,current_node_index,resolved_steps,signals,meta,parent_execution_id,wait_deadline_at,lease_kind,lease_owner,lease_token,lease_node_index,lease_until,needs_rollback,idempotency_key,definition_hash,created_at,updated_at'.split(
    ','
  );
const REQUIRED_ARCHIVE_COLUMNS =
  'namespace,id,workflow_name,state,input,steps,current_node_index,resolved_steps,signals,meta,parent_execution_id,idempotency_key,definition_hash,created_at,updated_at,archived_at'.split(
    ','
  );
const REQUIRED_INDEXES =
  'idx_wf_pg_created,idx_wf_pg_name_created,idx_wf_pg_state_created,idx_wf_pg_name_state_created,idx_wf_pg_state_updated,idx_wf_pg_parent,idx_wf_pg_wait_deadline,idx_wf_pg_recoverable,idx_wf_pg_active_by_name,idx_wf_pg_idempotency_key'.split(
    ','
  );

async function hasCurrentWorkflowSchema(tx: TransactionSQL): Promise<boolean> {
  const [check] = await tx<Array<{ ready: boolean }>>`
    SELECT (
      to_regclass('bunqueue_workflow_executions') IS NOT NULL
      AND to_regclass('bunqueue_workflow_executions_archive') IS NOT NULL
      AND (
        SELECT COUNT(*) = ${REQUIRED_EXEC_COLUMNS.length}
        FROM pg_attribute
        WHERE attrelid = to_regclass('bunqueue_workflow_executions')
          AND NOT attisdropped
          AND attname = ANY(${tx.array(REQUIRED_EXEC_COLUMNS, 'TEXT')})
      )
      AND (
        SELECT COUNT(*) = ${REQUIRED_ARCHIVE_COLUMNS.length}
        FROM pg_attribute
        WHERE attrelid = to_regclass('bunqueue_workflow_executions_archive')
          AND NOT attisdropped
          AND attname = ANY(${tx.array(REQUIRED_ARCHIVE_COLUMNS, 'TEXT')})
      )
      AND (
        SELECT COUNT(*) = ${REQUIRED_INDEXES.length}
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = to_regclass('bunqueue_workflow_executions')
          AND i.indisvalid
          AND i.indisready
          AND c.relname = ANY(${tx.array(REQUIRED_INDEXES, 'TEXT')})
      )
    ) AS ready
  `;
  return Boolean(check?.ready);
}

export async function ensureWorkflowPostgresSchema(sql: SQL): Promise<void> {
  await runWorkflowPgTx(sql, async (tx) => {
    await tx`SELECT pg_advisory_xact_lock(hashtextextended(${SCHEMA_LOCK_NAME}, 0))`;

    const compat = await evaluatePostgresSchemaCompatibility(
      tx,
      'bunqueue_workflow_schema_migrations',
      WORKFLOW_POSTGRES_SCHEMA_VERSION,
      'Workflow PostgreSQL'
    );
    if (
      compat.state === 'current' ||
      compat.state === 'backfill-min-col' ||
      compat.state === 'compatible-newer'
    ) {
      if (await hasCurrentWorkflowSchema(tx)) {
        if (compat.state === 'backfill-min-col') {
          await backfillMinCompatibleVersionColumn(
            tx,
            'bunqueue_workflow_schema_migrations',
            WORKFLOW_POSTGRES_SCHEMA_VERSION,
            WORKFLOW_POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION
          );
        }
        return;
      }
      if (compat.state === 'compatible-newer') {
        throw new Error(
          `Workflow PostgreSQL schema version ${compat.latest} is incompatible with supported version ${WORKFLOW_POSTGRES_SCHEMA_VERSION}`
        );
      }
    }

    for (const statement of V1_DDL_STATEMENTS) {
      await tx.unsafe(statement);
    }
    for (const statement of V2_UPGRADE_STATEMENTS) {
      await tx.unsafe(statement);
    }
    if (compat.latest === 1) {
      await backfillV2Columns(tx);
    }
    for (const statement of V2_INDEX_STATEMENTS) {
      await tx.unsafe(statement);
    }

    const appliedAt = clock().now();
    await tx`
      INSERT INTO bunqueue_workflow_schema_migrations (version, applied_at, min_compatible_version)
      VALUES (
        ${WORKFLOW_POSTGRES_SCHEMA_VERSION},
        ${appliedAt},
        ${WORKFLOW_POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION}
      )
      ON CONFLICT (version) DO UPDATE
        SET min_compatible_version = CASE
          WHEN bunqueue_workflow_schema_migrations.min_compatible_version IS NULL
            OR bunqueue_workflow_schema_migrations.min_compatible_version < 1
          THEN EXCLUDED.min_compatible_version
          ELSE bunqueue_workflow_schema_migrations.min_compatible_version
        END
    `;
  });
}
