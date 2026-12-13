/**
 * Regression & EXPLAIN QUERY PLAN verification for SQLite schema v38:
 * - Replaces write-only `queue_events` row+BLOB journal with exact persisted `queue_event_counts`
 * - Drops 9 redundant / zero-query indexes while preserving index-backed plans
 * - Verifies v37 -> v38 migration preserves retained counts and is idempotent
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventType } from '../src/domain/types/queue';
import {
  MIGRATION_TABLE,
  PRAGMA_SETTINGS,
  SCHEMA,
  SCHEMA_VERSION,
} from '../src/infrastructure/persistence/schema';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';

const DROPPED_INDEXES = [
  'idx_jobs_queue_state',
  'idx_jobs_pending_priority',
  'idx_jobs_unique',
  'idx_jobs_custom_id',
  'idx_jobs_parent',
  'idx_jobs_group_id',
  'idx_jobs_completed_order',
  'idx_flow_failures_parent',
  'idx_queue_metric_buckets_window',
  'idx_queue_events_queue_id',
] as const;

const KEPT_JOBS_INDEXES = [
  'idx_jobs_queue_created',
  'idx_jobs_queue_state_created',
  'idx_jobs_run_at',
  'idx_jobs_state_started',
  'idx_jobs_completed_retention',
  'idx_jobs_completed_retention_global',
] as const;

const tempDirs: string[] = [];

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function tempDbPath(name = 'queue.db'): string {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-v38-sqlite-'));
  tempDirs.push(dir);
  return join(dir, name);
}

describe('SQLite schema v38 write-amplification & index pruning', () => {
  test('fresh v38 schema creates queue_event_counts and omits queue_events + 9 redundant indexes', () => {
    expect(SCHEMA_VERSION).toBeGreaterThanOrEqual(38);
    const db = new Database(':memory:');
    try {
      db.run(PRAGMA_SETTINGS);
      db.run(SCHEMA);

      const tables = new Set(
        db
          .query<{ name: string }, []>("SELECT name FROM sqlite_master WHERE type = 'table'")
          .all()
          .map((row) => row.name)
      );
      expect(tables.has('queue_event_counts')).toBe(true);
      expect(tables.has('queue_events')).toBe(false);

      const indexes = new Set(
        db
          .query<{ name: string }, []>("SELECT name FROM sqlite_master WHERE type = 'index'")
          .all()
          .map((row) => row.name)
      );
      for (const dropped of DROPPED_INDEXES) {
        expect(indexes.has(dropped)).toBe(false);
      }
      for (const kept of KEPT_JOBS_INDEXES) {
        expect(indexes.has(kept)).toBe(true);
      }
    } finally {
      db.close();
    }
  });

  test('EXPLAIN QUERY PLAN preserves index-backed scans with zero temp B-tree regressions', () => {
    const db = new Database(':memory:');
    try {
      db.run(PRAGMA_SETTINGS);
      db.run(SCHEMA);

      const explain = (sql: string) =>
        db
          .query<{ detail: string }, []>(`EXPLAIN QUERY PLAN ${sql}`)
          .all()
          .map((row) => row.detail)
          .join(' | ');

      const completedPlan = explain(
        "SELECT * FROM jobs WHERE state = 'completed' ORDER BY COALESCE(completed_at, created_at) DESC, id DESC LIMIT 10 OFFSET 0"
      );
      expect(completedPlan).toContain('idx_jobs_completed_retention_global');
      expect(completedPlan).not.toContain('USE TEMP B-TREE');

      const queueStatePlan = explain(
        "SELECT * FROM jobs WHERE queue = 'q1' AND state = 'waiting' ORDER BY created_at ASC, id ASC LIMIT 10 OFFSET 0"
      );
      expect(queueStatePlan).toContain('idx_jobs_queue_state_created');
      expect(queueStatePlan).not.toContain('USE TEMP B-TREE');

      const flowFailurePlan = explain("SELECT * FROM flow_failures WHERE parent_id = 'p1'");
      expect(flowFailurePlan).toContain('sqlite_autoindex_flow_failures_1');

      const metricBucketsPlan = explain(
        "SELECT minute, count FROM queue_metric_buckets WHERE queue = 'q1' AND type = 'completed' ORDER BY minute DESC LIMIT 10"
      );
      expect(metricBucketsPlan).toContain('sqlite_autoindex_queue_metric_buckets_1');
      expect(metricBucketsPlan).not.toContain('USE TEMP B-TREE');
    } finally {
      db.close();
    }
  });

  test('migrates v37 queue_events counts to queue_event_counts and drops legacy table + indexes', () => {
    const dbPath = tempDbPath('legacy-v37.db');
    const legacy = new Database(dbPath, { create: true });
    legacy.run(PRAGMA_SETTINGS);
    legacy.run(SCHEMA);
    legacy.run(MIGRATION_TABLE);
    legacy.run(`
      DROP TABLE IF EXISTS queue_event_counts;
      CREATE TABLE queue_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        queue TEXT NOT NULL,
        event_type TEXT NOT NULL,
        job_id TEXT NOT NULL,
        occurred_at INTEGER NOT NULL,
        payload BLOB
      );
      CREATE INDEX idx_queue_events_queue_id ON queue_events(queue, id DESC);
      CREATE INDEX idx_jobs_queue_state ON jobs(queue, state);
      CREATE INDEX idx_jobs_pending_priority
        ON jobs(queue, state, priority DESC, run_at ASC)
        WHERE state IN ('waiting', 'prioritized', 'waiting-children', 'delayed');
      CREATE INDEX idx_jobs_unique ON jobs(queue, unique_key) WHERE unique_key IS NOT NULL;
      CREATE INDEX idx_jobs_custom_id ON jobs(custom_id) WHERE custom_id IS NOT NULL;
      CREATE INDEX idx_jobs_parent ON jobs(parent_id) WHERE parent_id IS NOT NULL;
      CREATE INDEX idx_jobs_group_id ON jobs(group_id) WHERE group_id IS NOT NULL;
      CREATE INDEX idx_jobs_completed_order ON jobs(completed_at DESC, id DESC) WHERE state = 'completed';
      CREATE INDEX idx_flow_failures_parent ON flow_failures(parent_id);
      CREATE INDEX idx_queue_metric_buckets_window ON queue_metric_buckets(queue, type, minute DESC);
      INSERT INTO migrations(version, applied_at) VALUES (37, 0);
    `);
    const insertLegacy = legacy.prepare(
      'INSERT INTO queue_events (queue, event_type, job_id, occurred_at, payload) VALUES (?, ?, ?, ?, ?)'
    );
    for (let i = 0; i < 7; i++) insertLegacy.run('alpha', 'pushed', `a-${i}`, 1000 + i, null);
    for (let i = 0; i < 3; i++) insertLegacy.run('beta', 'completed', `b-${i}`, 2000 + i, null);
    legacy.close();

    const storage = new SqliteStorage({ path: dbPath });
    try {
      expect(storage.countQueueEvents('alpha')).toBe(7);
      expect(storage.countQueueEvents('beta')).toBe(3);
      expect(storage.trimQueueEvents('alpha', 4)).toBe(3);
      expect(storage.countQueueEvents('alpha')).toBe(4);
      expect(storage.trimQueueEvents('alpha', 10)).toBe(0);
    } finally {
      storage.close();
    }

    const verify = new Database(dbPath, { readonly: true });
    try {
      expect(
        verify
          .query<{ version: number }, []>('SELECT MAX(version) AS version FROM migrations')
          .get()?.version
      ).toBeGreaterThanOrEqual(38);
      expect(
        verify
          .query<{ name: string }, []>(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'queue_events'"
          )
          .get()
      ).toBeNull();
      const remainingIndexes = new Set(
        verify
          .query<{ name: string }, []>("SELECT name FROM sqlite_master WHERE type = 'index'")
          .all()
          .map((row) => row.name)
      );
      for (const dropped of DROPPED_INDEXES) {
        expect(remainingIndexes.has(dropped)).toBe(false);
      }
    } finally {
      verify.close();
    }

    // Reopen verifies persisted counts survive restarts
    const reopened = new SqliteStorage({ path: dbPath });
    try {
      expect(reopened.countQueueEvents('alpha')).toBe(4);
      expect(reopened.countQueueEvents('beta')).toBe(3);
    } finally {
      reopened.close();
    }
  });

  test('migrates v37 DB cleanly even if queue_events table was already dropped', () => {
    const dbPath = tempDbPath('partial-v37.db');
    const legacy = new Database(dbPath, { create: true });
    legacy.run(PRAGMA_SETTINGS);
    legacy.run(SCHEMA);
    legacy.run(MIGRATION_TABLE);
    legacy.run(
      'DROP TABLE IF EXISTS queue_events; INSERT INTO migrations(version, applied_at) VALUES (37, 0);'
    );
    legacy.close();

    const storage = new SqliteStorage({ path: dbPath });
    try {
      expect(storage.countQueueEvents('missing')).toBe(0);
    } finally {
      storage.close();
    }
  });

  test('skips SQLite writes on capped non-terminal batches and enforces maxEvents = 0 & trim semantics', () => {
    const dbPath = tempDbPath('capped-writes.db');
    const storage = new SqliteStorage({ path: dbPath });
    try {
      const store = (
        storage as unknown as {
          telemetryStore: {
            statements: { upsertEventCount: { run: (...args: unknown[]) => unknown } };
          };
        }
      ).telemetryStore;
      expect(store.statements.upsertEventCount).toBeDefined();

      let upsertCalls = 0;
      const origRun = store.statements.upsertEventCount.run.bind(store.statements.upsertEventCount);
      store.statements.upsertEventCount.run = (...args: unknown[]) => {
        upsertCalls++;
        return origRun(...args);
      };

      const now = Date.now();
      storage.recordQueueEventsBatch(
        Array.from({ length: 5 }, (_, i) => ({
          eventType: EventType.Pushed,
          queue: 'hot',
          jobId: `j-${i}`,
          timestamp: now + i,
        })),
        3,
        10
      );
      expect(storage.countQueueEvents('hot')).toBe(3);
      expect(upsertCalls).toBe(1);

      // Already at cap (3): non-terminal batch performs 0 SQLite count upserts
      storage.recordQueueEventsBatch(
        Array.from({ length: 20 }, (_, i) => ({
          eventType: EventType.Pushed,
          queue: 'hot',
          jobId: `j-capped-${i}`,
          timestamp: now + 100 + i,
        })),
        3,
        10
      );
      expect(upsertCalls).toBe(1);
      expect(storage.countQueueEvents('hot')).toBe(3);

      // Trim down to 1, then 0
      expect(storage.trimQueueEvents('hot', 1)).toBe(2);
      expect(storage.countQueueEvents('hot')).toBe(1);
      expect(storage.trimQueueEvents('hot', 0)).toBe(1);
      expect(storage.countQueueEvents('hot')).toBe(0);

      // Recording with maxEvents = 0 clears any retained count while still updating terminal metrics
      storage.recordQueueEvent(
        { eventType: EventType.Pushed, queue: 'zero-cap', jobId: 'z-1', timestamp: now },
        5,
        10
      );
      expect(storage.countQueueEvents('zero-cap')).toBe(1);
      storage.recordQueueEvent(
        { eventType: EventType.Completed, queue: 'zero-cap', jobId: 'z-1', timestamp: now + 1 },
        0,
        10
      );
      expect(storage.countQueueEvents('zero-cap')).toBe(0);
      expect(storage.getQueueMetrics('zero-cap', 'completed', 10).meta.count).toBe(1);
    } finally {
      storage.close();
    }
  });

  test('0-write telemetry fast paths and no-op trim/clear never falsely clear diskFull', () => {
    const dbPath = tempDbPath('disk-full-guard.db');
    const storage = new SqliteStorage({ path: dbPath });
    try {
      const now = Date.now();
      // Fill queue 'hot' to cap = 2
      storage.recordQueueEventsBatch(
        [
          { eventType: EventType.Pushed, queue: 'hot', jobId: 'h-1', timestamp: now },
          { eventType: EventType.Pushed, queue: 'hot', jobId: 'h-2', timestamp: now + 1 },
        ],
        2,
        10
      );
      expect(storage.countQueueEvents('hot')).toBe(2);

      // Force SQLITE_FULL state via internal setDiskFull helper (same path as safeWrite catch)
      const stateInternals = storage as unknown as {
        setDiskFull: (msg: string) => void;
        telemetryStore: { eventCounts: { clear: () => void } };
      };
      stateInternals.setDiskFull('SQLITE_FULL: database or disk is full');
      expect(storage.diskFull).toBe(true);

      // 1. Capped non-terminal event batch (allQueuesAtCap fast path: 0 SQLite writes)
      storage.recordQueueEvent(
        { eventType: EventType.Pushed, queue: 'hot', jobId: 'h-3', timestamp: now + 2 },
        2,
        10
      );
      expect(storage.diskFull).toBe(true);

      // 2. Empty event batch (0 SQLite writes)
      storage.recordQueueEventsBatch([], 2, 10);
      expect(storage.diskFull).toBe(true);

      // 3. Cache miss where DB is already at cap (read-only transaction: next === current)
      stateInternals.telemetryStore.eventCounts.clear();
      storage.recordQueueEvent(
        { eventType: EventType.Pushed, queue: 'hot', jobId: 'h-4', timestamp: now + 3 },
        2,
        10
      );
      expect(storage.diskFull).toBe(true);

      // 4. maxEvents = 0 on queue with current = 0 (0 SQLite writes)
      storage.recordQueueEvent(
        { eventType: EventType.Pushed, queue: 'empty-zero', jobId: 'e-1', timestamp: now + 4 },
        0,
        10
      );
      expect(storage.diskFull).toBe(true);

      // 5. No-op trimQueueEvents (current <= maxLength: 0 SQLite writes)
      expect(storage.trimQueueEvents('hot', 10)).toBe(0);
      expect(storage.diskFull).toBe(true);

      // 6. No-op clearQueueTelemetry on nonexistent queue (0 deleted rows)
      storage.clearQueueTelemetry('never-existed');
      expect(storage.diskFull).toBe(true);

      // 7. An actual SQLite write (terminal Completed metric update) DOES clear diskFull
      storage.recordQueueEvent(
        { eventType: EventType.Completed, queue: 'hot', jobId: 'h-1', timestamp: now + 5 },
        2,
        10
      );
      expect(storage.diskFull).toBe(false);
    } finally {
      storage.close();
    }
  });

  test('normalizes non-finite maxEvents, maxMetricDataPoints, and maxLength safely', () => {
    const dbPath = tempDbPath('non-finite-limits.db');
    const storage = new SqliteStorage({ path: dbPath });
    try {
      const now = Date.now();
      // NaN / -Infinity limits do not violate NOT NULL constraints
      expect(() =>
        storage.recordQueueEvent(
          { eventType: EventType.Pushed, queue: 'nan-q', jobId: 'n-1', timestamp: now },
          Number.NaN,
          Number.NaN
        )
      ).not.toThrow();
      expect(storage.countQueueEvents('nan-q')).toBe(0);

      expect(() =>
        storage.recordQueueEvent(
          { eventType: EventType.Completed, queue: 'neg-q', jobId: 'n-2', timestamp: now },
          Number.NEGATIVE_INFINITY,
          Number.NEGATIVE_INFINITY
        )
      ).not.toThrow();
      expect(storage.countQueueEvents('neg-q')).toBe(0);
      expect(storage.getQueueMetrics('neg-q', 'completed', Number.NaN).data).toEqual([]);

      // +Infinity preserves counts cleanly as finite safe integer
      storage.recordQueueEvent(
        { eventType: EventType.Pushed, queue: 'inf-q', jobId: 'i-1', timestamp: now },
        Number.POSITIVE_INFINITY,
        Number.POSITIVE_INFINITY
      );
      expect(storage.countQueueEvents('inf-q')).toBe(1);
      expect(storage.trimQueueEvents('inf-q', Number.POSITIVE_INFINITY)).toBe(0);
      expect(storage.countQueueEvents('inf-q')).toBe(1);
      expect(storage.trimQueueEvents('inf-q', Number.NaN)).toBe(1);
      expect(storage.countQueueEvents('inf-q')).toBe(0);
    } finally {
      storage.close();
    }
  });
});
