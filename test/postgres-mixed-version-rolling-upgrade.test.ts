/**
 * Level 5 — Zero-Downtime Expand-and-Contract Mixed-Version PostgreSQL Schema Compatibility.
 *
 * Verifies that both Queue (`bunqueue_schema_migrations`) and Workflow Engine
 * (`bunqueue_workflow_schema_migrations`) support safe `RollingUpdate` mixed-version
 * fleets (`vN` + `vN+1`) when additive future schema versions declare
 * `min_compatible_version <= vN`, while failing closed whenever a future schema bump
 * is breaking (`min_compatible_version > vN` or `NULL`) or alters required `vN` objects.
 */

import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import {
  WORKFLOW_POSTGRES_SCHEMA_VERSION,
  ensureWorkflowPostgresSchema,
} from '../src/client/workflow/postgresSchema';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

function context(sql: SQL, url: string): PostgresContext {
  return {
    sql,
    config: {
      url,
      namespace: 'mixed-version',
      brokerId: 'broker-vN',
      poolSize: 2,
      leaseDurationMs: 30_000,
      pollIntervalMs: 25,
      maxQueueEvents: 100,
      maxMetricDataPoints: 100,
      maxCompletedJobs: 100,
      maxJobResults: 100,
    } as ResolvedPostgresStorageConfig,
  };
}

async function withIsolatedDatabase(run: (sql: SQL, url: string) => Promise<void>) {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_mixver_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const url = new URL(postgresUrl!);
  url.pathname = `/${name}`;
  let created = false;
  try {
    await admin.unsafe(`CREATE DATABASE "${name}"`).simple();
    created = true;
    const sql = new SQL(url.toString(), { max: 3 });
    try {
      await run(sql, url.toString());
    } finally {
      await sql.close({ timeout: 5 });
    }
  } finally {
    if (created) await admin.unsafe(`DROP DATABASE "${name}" WITH (FORCE)`).simple();
    await admin.close({ timeout: 5 });
  }
}

describe('PostgreSQL expand-and-contract mixed-version rolling upgrades', () => {
  test.skipIf(!postgresUrl)(
    'Queue PG: allows vN broker alongside additive vN+1 schema (min_compatible_version <= vN) without downgrading DDL and fails closed on breaking or drifted vN+1',
    async () => {
      await withIsolatedDatabase(async (sql, url) => {
        const ctx = context(sql, url);
        await initializePostgresSchema(ctx);

        // 1. min_compatible_version column exists and is populated for the current version
        const [meta] = await sql<{ version: number; min_compatible_version: number | null }[]>`
          SELECT version, min_compatible_version
          FROM bunqueue_schema_migrations
          WHERE version = ${POSTGRES_SCHEMA_VERSION}
        `;
        expect(Number(meta?.version)).toBe(POSTGRES_SCHEMA_VERSION);
        expect(Number(meta?.min_compatible_version)).toBe(POSTGRES_SCHEMA_VERSION);

        // 1b. Legacy v22 DB lacking min_compatible_version backfills ONLY the migrations table without dropping/recreating live indexes!
        const [oidBefore] = await sql<{ oid: string }[]>`
          SELECT to_regclass('bunqueue_jobs_live_unique_key_idx')::oid::text AS oid
        `;
        await sql
          .unsafe('ALTER TABLE bunqueue_schema_migrations DROP COLUMN min_compatible_version')
          .simple();
        await expect(initializePostgresSchema(ctx)).resolves.toBeUndefined();
        const [oidAfter] = await sql<{ oid: string }[]>`
          SELECT to_regclass('bunqueue_jobs_live_unique_key_idx')::oid::text AS oid
        `;
        expect(oidAfter.oid).toBe(oidBefore.oid);
        const [backfilled] = await sql<{ min_compatible_version: number | null }[]>`
          SELECT min_compatible_version FROM bunqueue_schema_migrations WHERE version = ${POSTGRES_SCHEMA_VERSION}
        `;
        expect(Number(backfilled?.min_compatible_version)).toBe(POSTGRES_SCHEMA_VERSION);

        // 2. Simulate an additive vN+1 expand migration (new nullable column + index, min_compatible_version = vN)
        const nextVer = POSTGRES_SCHEMA_VERSION + 1;
        await sql
          .unsafe(
            `ALTER TABLE bunqueue_jobs ADD COLUMN future_trace_id TEXT;
             CREATE INDEX bunqueue_jobs_future_trace_idx
               ON bunqueue_jobs(namespace, future_trace_id)
               WHERE future_trace_id IS NOT NULL;`
          )
          .simple();
        await sql`
          INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
          VALUES (${nextVer}, ${Date.now()}, ${POSTGRES_SCHEMA_VERSION})
        `;

        // vN broker initializes cleanly without throwing or clobbering vN+1 objects
        await expect(initializePostgresSchema(ctx)).resolves.toBeUndefined();
        const [preserved] = await sql<{ has_col: boolean; has_idx: boolean }[]>`
          SELECT
            EXISTS (
              SELECT 1 FROM pg_attribute
              WHERE attrelid = to_regclass('bunqueue_jobs')
                AND attname = 'future_trace_id' AND NOT attisdropped
            ) AS has_col,
            to_regclass('bunqueue_jobs_future_trace_idx') IS NOT NULL AS has_idx
        `;
        expect(preserved).toEqual({ has_col: true, has_idx: true });

        // Live vN PostgresQueueManager operates normally (push/pull/ack) against the vN+1 expanded schema
        const qm = new PostgresQueueManager({
          postgres: {
            url,
            namespace: 'rolling-ns',
            brokerId: 'rolling-vN',
            poolSize: 2,
            pollIntervalMs: 25,
          },
        });
        try {
          await qm.waitUntilReady();
          const pushed = await qm.push('rolling-q', { data: { ok: true }, durable: true });
          const pulled = await qm.pullWithLock('rolling-q', 'w1', 10_000);
          expect(pulled.job?.id).toBe(pushed.id);
          await qm.ack(pushed.id, { done: true }, pulled.token!);
          expect(await qm.getJobState(pushed.id)).toBe('completed');
        } finally {
          await qm.shutdownPostgres();
        }

        // 2b. Fresh DB initialized directly by vN+1 (without a vN migration row) still accepts vN when min_compatible_version <= vN
        await sql`DELETE FROM bunqueue_schema_migrations WHERE version = ${POSTGRES_SCHEMA_VERSION}`;
        await expect(initializePostgresSchema(ctx)).resolves.toBeUndefined();

        // 2c. Corrupted min_compatible_version <= 0 fails closed — EVEN when followed by a valid vN+2 row!
        await sql`
          UPDATE bunqueue_schema_migrations SET min_compatible_version = 0 WHERE version = ${nextVer}
        `;
        await expect(initializePostgresSchema(ctx)).rejects.toThrow(
          `PostgreSQL schema version ${nextVer} is newer than supported version ${POSTGRES_SCHEMA_VERSION}`
        );
        const newerValidVer = POSTGRES_SCHEMA_VERSION + 2;
        await sql`
          INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
          VALUES (${newerValidVer}, ${Date.now()}, ${POSTGRES_SCHEMA_VERSION})
        `;
        await expect(initializePostgresSchema(ctx)).rejects.toThrow(
          `PostgreSQL schema version ${newerValidVer} is newer than supported version ${POSTGRES_SCHEMA_VERSION}`
        );

        // 2d. Intermediate breaking vN+1 (min=vN+1) followed by additive vN+2 (min=vN) MUST still fail closed!
        await sql`
          UPDATE bunqueue_schema_migrations SET min_compatible_version = ${nextVer} WHERE version = ${nextVer}
        `;
        await expect(initializePostgresSchema(ctx)).rejects.toThrow(
          `PostgreSQL schema version ${newerValidVer} is newer than supported version ${POSTGRES_SCHEMA_VERSION}`
        );
        await sql`DELETE FROM bunqueue_schema_migrations WHERE version = ${newerValidVer}`;
        await sql`
          UPDATE bunqueue_schema_migrations
          SET min_compatible_version = ${POSTGRES_SCHEMA_VERSION}
          WHERE version = ${nextVer}
        `;

        // 3. If a vN+1 migration breaks a required vN object even while claiming min_compatible_version = vN, fail closed (never run vN DDL over vN+1!)
        await sql
          .unsafe('DROP TRIGGER bunqueue_events_register_commit ON bunqueue_events')
          .simple();
        await expect(initializePostgresSchema(ctx)).rejects.toThrow(
          `PostgreSQL schema version ${nextVer}`
        );
        // Verify vN did NOT re-create trigger over vN+1
        const [triggerMissing] = await sql<{ exists: boolean }[]>`
          SELECT EXISTS (
            SELECT 1 FROM pg_trigger
            WHERE tgrelid = to_regclass('bunqueue_events')
              AND tgname = 'bunqueue_events_register_commit' AND NOT tgisinternal
          ) AS exists
        `;
        expect(triggerMissing.exists).toBe(false);

        // 4. Breaking vN+2 migration (min_compatible_version > vN) fails closed
        const breakingVer = POSTGRES_SCHEMA_VERSION + 2;
        await sql`
          INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
          VALUES (${breakingVer}, ${Date.now()}, ${breakingVer})
        `;
        await expect(initializePostgresSchema(ctx)).rejects.toThrow(
          `PostgreSQL schema version ${breakingVer} is newer than supported version ${POSTGRES_SCHEMA_VERSION}`
        );
      });
    }
  );

  test.skipIf(!postgresUrl)(
    'Workflow PG: allows vN workflow engine alongside additive vN+1 schema (min_compatible_version <= vN) and fails closed on breaking or NULL min_compatible_version',
    async () => {
      await withIsolatedDatabase(async (sql, url) => {
        await ensureWorkflowPostgresSchema(sql);

        const [meta] = await sql<{ version: number; min_compatible_version: number | null }[]>`
          SELECT version, min_compatible_version
          FROM bunqueue_workflow_schema_migrations
          WHERE version = ${WORKFLOW_POSTGRES_SCHEMA_VERSION}
        `;
        expect(Number(meta?.version)).toBe(WORKFLOW_POSTGRES_SCHEMA_VERSION);
        expect(Number(meta?.min_compatible_version)).toBe(WORKFLOW_POSTGRES_SCHEMA_VERSION);

        // Legacy v2 workflow DB lacking min_compatible_version backfills migrations table without rebuilding live indexes!
        const [wfIdxBefore] = await sql<{ oid: string }[]>`
          SELECT to_regclass('idx_wf_pg_recoverable')::oid::text AS oid
        `;
        await sql
          .unsafe(
            'ALTER TABLE bunqueue_workflow_schema_migrations DROP COLUMN min_compatible_version'
          )
          .simple();
        await expect(ensureWorkflowPostgresSchema(sql)).resolves.toBeUndefined();
        const [wfIdxAfter] = await sql<{ oid: string }[]>`
          SELECT to_regclass('idx_wf_pg_recoverable')::oid::text AS oid
        `;
        expect(wfIdxAfter.oid).toBe(wfIdxBefore.oid);

        // Additive vN+1 expand migration
        const nextVer = WORKFLOW_POSTGRES_SCHEMA_VERSION + 1;
        await sql
          .unsafe('ALTER TABLE bunqueue_workflow_executions ADD COLUMN future_priority INTEGER')
          .simple();
        await sql`
          INSERT INTO bunqueue_workflow_schema_migrations (version, applied_at, min_compatible_version)
          VALUES (${nextVer}, ${Date.now()}, ${WORKFLOW_POSTGRES_SCHEMA_VERSION})
        `;

        // vN store initializes cleanly and saves/loads executions on expanded vN+1 schema
        await expect(ensureWorkflowPostgresSchema(sql)).resolves.toBeUndefined();
        const store = new PostgresWorkflowStore({
          url,
          namespace: 'wf-rolling',
          poolSize: 2,
        });
        try {
          await store.ensureReady();
          await store.save({
            id: 'wf-roll-1',
            workflowName: 'deploy-test',
            state: 'running',
            input: { step: 1 },
            steps: {},
            currentNodeIndex: 0,
            resolvedSteps: [],
            signals: {},
            createdAt: Date.now(),
            updatedAt: Date.now(),
          });
          expect((await store.get('wf-roll-1'))?.workflowName).toBe('deploy-test');
        } finally {
          await store.close();
        }

        // Missing required vN execution column, archive column, OR index under vN+1 fails closed (never downgrades vN+1)
        await sql
          .unsafe('ALTER TABLE bunqueue_workflow_executions DROP COLUMN definition_hash')
          .simple();
        await expect(ensureWorkflowPostgresSchema(sql)).rejects.toThrow(
          `Workflow PostgreSQL schema version ${nextVer}`
        );
        await sql
          .unsafe('ALTER TABLE bunqueue_workflow_executions ADD COLUMN definition_hash TEXT')
          .simple();
        await sql
          .unsafe('ALTER TABLE bunqueue_workflow_executions_archive DROP COLUMN steps')
          .simple();
        await expect(ensureWorkflowPostgresSchema(sql)).rejects.toThrow(
          `Workflow PostgreSQL schema version ${nextVer}`
        );
        await sql
          .unsafe('ALTER TABLE bunqueue_workflow_executions_archive ADD COLUMN steps BYTEA')
          .simple();
        await sql.unsafe('DROP INDEX idx_wf_pg_parent').simple();
        await expect(ensureWorkflowPostgresSchema(sql)).rejects.toThrow(
          `Workflow PostgreSQL schema version ${nextVer}`
        );

        // Breaking vN+2 with NULL min_compatible_version fails closed with exact legacy message
        const breakingVer = WORKFLOW_POSTGRES_SCHEMA_VERSION + 2;
        await sql`
          INSERT INTO bunqueue_workflow_schema_migrations (version, applied_at, min_compatible_version)
          VALUES (${breakingVer}, ${Date.now()}, NULL)
        `;
        await expect(ensureWorkflowPostgresSchema(sql)).rejects.toThrow(
          `Workflow PostgreSQL schema version ${breakingVer} is newer than supported version ${WORKFLOW_POSTGRES_SCHEMA_VERSION}`
        );
      });
    }
  );
});
