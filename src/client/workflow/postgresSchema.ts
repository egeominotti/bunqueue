/**
 * Advisory-locked schema initialization for the PostgreSQL workflow store.
 *
 * Multiple Kubernetes pods booting simultaneously run `ensureWorkflowPostgresSchema`
 * concurrently; `pg_advisory_xact_lock` serializes DDL safely across replicas.
 */

import type { SQL } from 'bun';
import { postgresAdvisoryLockName } from '../../infrastructure/persistence/postgres/advisoryLocks';
import { clock } from './clock';
import { runWorkflowPgTx } from './postgresConfig';

export const WORKFLOW_POSTGRES_SCHEMA_VERSION = 1;

const SCHEMA_LOCK_NAME = postgresAdvisoryLockName('workflow', 'schema');

const DDL_STATEMENTS: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS bunqueue_workflow_schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at BIGINT NOT NULL
  )`,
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

export async function ensureWorkflowPostgresSchema(sql: SQL): Promise<void> {
  await runWorkflowPgTx(sql, async (tx) => {
    await tx`SELECT pg_advisory_xact_lock(hashtextextended(${SCHEMA_LOCK_NAME}, 0))`;

    const [migrationsTable] = await tx<Array<{ exists: boolean }>>`
      SELECT to_regclass('bunqueue_workflow_schema_migrations') IS NOT NULL AS exists
    `;
    if (migrationsTable?.exists) {
      const [latestRow] = await tx<Array<{ latest: number | string | null }>>`
        SELECT MAX(version) AS latest FROM bunqueue_workflow_schema_migrations
      `;
      const latest = Number(latestRow?.latest ?? 0);
      if (latest > WORKFLOW_POSTGRES_SCHEMA_VERSION) {
        throw new Error(
          `Workflow PostgreSQL schema version ${latest} is newer than supported version ${WORKFLOW_POSTGRES_SCHEMA_VERSION}`
        );
      }
      if (latest === WORKFLOW_POSTGRES_SCHEMA_VERSION) {
        const [tables] = await tx<Array<{ ready: boolean }>>`
          SELECT (
            to_regclass('bunqueue_workflow_executions') IS NOT NULL AND
            to_regclass('bunqueue_workflow_executions_archive') IS NOT NULL
          ) AS ready
        `;
        if (tables?.ready) return;
      }
    }

    for (const statement of DDL_STATEMENTS) {
      await tx.unsafe(statement);
    }

    const appliedAt = clock().now();
    await tx`
      INSERT INTO bunqueue_workflow_schema_migrations (version, applied_at)
      VALUES (${WORKFLOW_POSTGRES_SCHEMA_VERSION}, ${appliedAt})
      ON CONFLICT (version) DO NOTHING
    `;
  });
}
