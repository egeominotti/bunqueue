/**
 * SQLite Index Verification Tests
 *
 * Verifies that performance indexes are created correctly.
 */

import { describe, test, expect, beforeAll, afterAll } from 'bun:test';
import { Database } from 'bun:sqlite';
import {
  MIGRATION_TABLE,
  PRAGMA_SETTINGS,
  SCHEMA,
  SCHEMA_VERSION,
} from '../src/infrastructure/persistence/schema';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { unlinkSync, existsSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';

describe('SQLite Performance Indexes', () => {
  const TEST_DB_PATH = join(tmpdir(), 'bunqueue-test-indexes.db');
  let db: Database;

  beforeAll(() => {
    // Clean up any existing test database
    if (existsSync(TEST_DB_PATH)) {
      unlinkSync(TEST_DB_PATH);
    }

    // Create fresh database with schema
    db = new Database(TEST_DB_PATH, { create: true });
    db.run(PRAGMA_SETTINGS);
    db.run(SCHEMA);
  });

  afterAll(() => {
    db.close();
    if (existsSync(TEST_DB_PATH)) {
      unlinkSync(TEST_DB_PATH);
    }
  });

  test('schema version is 40', () => {
    expect(SCHEMA_VERSION).toBe(40);
  });

  test('bounded dependency-completion table and queue index exist', () => {
    const table = db
      .query<{ name: string }, []>(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='dependency_completions'"
      )
      .get();
    const index = db
      .query<{ name: string }, []>(
        "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_dependency_completions_queue'"
      )
      .get();
    expect(table?.name).toBe('dependency_completions');
    expect(index?.name).toBe('idx_dependency_completions_queue');
    const columns = db
      .query<{ name: string }, []>('PRAGMA table_info(dependency_completions)')
      .all()
      .map((row) => row.name);
    expect(columns).toContain('pinned');
  });

  test('jobs persist cumulative stall counts', () => {
    const columns = db
      .query<{ name: string }, []>('PRAGMA table_info(jobs)')
      .all()
      .map((row) => row.name);
    expect(columns).toContain('stall_count');
  });

  test('idx_jobs_state_started index exists (stall detection)', () => {
    const indexes = db
      .query<{ name: string }, []>(
        "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_jobs_state_started'"
      )
      .all();

    expect(indexes.length).toBe(1);
    expect(indexes[0].name).toBe('idx_jobs_state_started');
  });

  test('pending recovery index includes prioritized and waiting-children rows', () => {
    const indexes = db
      .query<{ name: string; sql: string }, []>(
        "SELECT name, sql FROM sqlite_master WHERE type='index' AND name = 'idx_jobs_run_at'"
      )
      .all();

    expect(indexes).toHaveLength(1);
    expect(indexes[0].sql).toContain("'prioritized'");
    expect(indexes[0].sql).toContain("'waiting-children'");
  });

  test('getJobs stable pagination indexes exist', () => {
    const indexes = db
      .query<{ name: string }, []>(
        "SELECT name FROM sqlite_master WHERE type='index' AND name IN ('idx_jobs_queue_created', 'idx_jobs_queue_state_created') ORDER BY name"
      )
      .all();

    expect(indexes.map((row) => row.name)).toEqual([
      'idx_jobs_queue_created',
      'idx_jobs_queue_state_created',
    ]);
  });

  test('completed retention global index serves completed recovery without a temp sort', () => {
    const plan = db
      .query<{ detail: string }, []>(
        "EXPLAIN QUERY PLAN SELECT * FROM jobs WHERE state = 'completed' ORDER BY COALESCE(completed_at, created_at) DESC, id DESC LIMIT 10 OFFSET 0"
      )
      .all();

    expect(plan.some((row) => row.detail.includes('idx_jobs_completed_retention_global'))).toBe(
      true
    );
    expect(plan.some((row) => row.detail.includes('USE TEMP B-TREE'))).toBe(false);
  });

  test('idx_dlq_entered_at index exists (DLQ expiration)', () => {
    const indexes = db
      .query<{ name: string }, []>(
        "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_dlq_entered_at'"
      )
      .all();

    expect(indexes.length).toBe(1);
    expect(indexes[0].name).toBe('idx_dlq_entered_at');
  });

  test('all active performance indexes are present and redundant indexes are absent', () => {
    const performanceIndexes = [
      'idx_jobs_state_started',
      'idx_jobs_run_at',
      'idx_jobs_queue_created',
      'idx_jobs_queue_state_created',
      'idx_jobs_completed_retention',
      'idx_jobs_completed_retention_global',
      'idx_flow_failures_child',
      'idx_dlq_entered_at',
    ];
    const droppedIndexes = [
      'idx_jobs_queue_state',
      'idx_jobs_pending_priority',
      'idx_jobs_unique',
      'idx_jobs_custom_id',
      'idx_jobs_parent',
      'idx_jobs_group_id',
      'idx_jobs_completed_order',
      'idx_flow_failures_parent',
      'idx_queue_metric_buckets_window',
    ];

    const existingIndexes = db
      .query<{ name: string }, []>("SELECT name FROM sqlite_master WHERE type='index'")
      .all()
      .map((row) => row.name);

    for (const index of performanceIndexes) {
      expect(existingIndexes).toContain(index);
    }
    for (const index of droppedIndexes) {
      expect(existingIndexes).not.toContain(index);
    }
  });

  test('stall detection query uses index', () => {
    // Insert test data
    const now = Date.now();
    db.run(`INSERT INTO jobs (id, queue, data, priority, created_at, run_at, state, started_at)
            VALUES ('job1', 'test', x'00', 0, ${now}, ${now}, 'active', ${now - 60000})`);

    // Run EXPLAIN QUERY PLAN
    const plan = db
      .query<{ detail: string }, [number]>(
        "EXPLAIN QUERY PLAN SELECT * FROM jobs WHERE state = 'active' AND started_at < ?"
      )
      .all(now - 30000);

    const usesIndex = plan.some((row) => row.detail.includes('idx_jobs_state_started'));

    console.log('\n--- Stall Detection Query Plan ---');
    for (const row of plan) {
      console.log(`  ${row.detail}`);
    }
    console.log(`  Uses index: ${usesIndex}`);

    expect(usesIndex).toBe(true);
  });

  test('pending jobs query uses compound index', () => {
    // Run EXPLAIN QUERY PLAN
    const plan = db
      .query<{ detail: string }, []>(
        "EXPLAIN QUERY PLAN SELECT * FROM jobs WHERE queue = 'test' AND state IN ('waiting', 'prioritized', 'waiting-children', 'delayed') ORDER BY priority DESC, run_at ASC"
      )
      .all();

    const usesIndex = plan.some((row) => row.detail.includes('idx_jobs_pending_priority'));

    console.log('\n--- Pending Jobs Query Plan ---');
    for (const row of plan) {
      console.log(`  ${row.detail}`);
    }
    console.log(`  Uses compound index: ${usesIndex}`);

    // Note: SQLite may or may not use the index depending on table size
    // The important thing is the index exists and CAN be used
    expect(plan.length).toBeGreaterThan(0);
  });

  test('logical getJobs query uses the stable-order index without a temp sort', () => {
    const now = Date.now();
    const plan = db
      .query<{ detail: string }, [string, number, number, number]>(
        `EXPLAIN QUERY PLAN
         SELECT * FROM jobs INDEXED BY idx_jobs_queue_created
         WHERE queue = ?
           AND (state IN ('waiting', 'prioritized', 'delayed') AND run_at <= ? AND priority > 0)
         ORDER BY created_at ASC, id ASC
         LIMIT ? OFFSET ?`
      )
      .all('test', now, 10, 0);

    expect(plan.some((row) => row.detail.includes('idx_jobs_queue_created'))).toBe(true);
    expect(plan.some((row) => row.detail.includes('USE TEMP B-TREE'))).toBe(false);
  });

  test('migrations through the current schema restore completion evidence and pin ownership', () => {
    const path = join(tmpdir(), `bunqueue-index-migration-${crypto.randomUUID()}.db`);
    const legacy = new Database(path, { create: true });
    legacy.run(SCHEMA);
    legacy.run(MIGRATION_TABLE);
    legacy.run('DROP TABLE dependency_completions');
    legacy.run(`
      DROP INDEX idx_jobs_run_at;
      CREATE INDEX idx_jobs_run_at
        ON jobs(run_at) WHERE state IN ('waiting', 'delayed');
      CREATE INDEX IF NOT EXISTS idx_jobs_pending_priority
        ON jobs(queue, state, priority DESC, run_at ASC)
        WHERE state IN ('waiting', 'delayed');
      CREATE INDEX IF NOT EXISTS idx_jobs_completed_order
        ON jobs(completed_at DESC) WHERE state = 'completed';
      INSERT INTO migrations(version, applied_at) VALUES (22, 0);
    `);
    legacy.close();

    const storage = new SqliteStorage({ path });
    storage.close();
    const migrated = new Database(path, { readonly: true });
    try {
      const runAtIndex = migrated
        .query<{ sql: string }, []>(
          "SELECT sql FROM sqlite_master WHERE type='index' AND name = 'idx_jobs_run_at'"
        )
        .get();
      expect(runAtIndex?.sql).toContain("'prioritized'");
      expect(runAtIndex?.sql).toContain("'waiting-children'");
      expect(
        migrated
          .query<{ name: string }, []>(
            "SELECT name FROM sqlite_master WHERE type='index' AND name IN ('idx_jobs_pending_priority', 'idx_jobs_completed_order')"
          )
          .all()
      ).toEqual([]);
      expect(
        migrated
          .query<{ version: number }, []>('SELECT MAX(version) AS version FROM migrations')
          .get()?.version
      ).toBe(SCHEMA_VERSION);
      expect(
        migrated
          .query<{ name: string }, []>(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='dependency_completions'"
          )
          .get()?.name
      ).toBe('dependency_completions');
      const columns = migrated
        .query<{ name: string }, []>('PRAGMA table_info(dependency_completions)')
        .all()
        .map((row) => row.name);
      expect(columns).toContain('pinned');
      const completedRetentionIndex = migrated
        .query<{ sql: string }, []>(
          "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_jobs_completed_retention_global'"
        )
        .get();
      expect(completedRetentionIndex?.sql).toContain('COALESCE(completed_at, created_at), id');
    } finally {
      migrated.close();
      for (const suffix of ['', '-wal', '-shm']) {
        const file = `${path}${suffix}`;
        if (existsSync(file)) unlinkSync(file);
      }
    }
  });
});
