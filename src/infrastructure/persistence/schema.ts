import { DEPENDENCY_COMPLETION_SCHEMA } from './dependencyCompletionSchema';
import {
  COMPLETED_JOB_COUNTS_TABLE,
  COMPLETED_JOB_COUNT_TRIGGERS,
  COMPLETED_JOB_RETENTION_INDEX,
} from './completedJobCountSchema';
/** SQLite PRAGMA settings for optimal performance */
export const PRAGMA_SETTINGS = `
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA wal_autocheckpoint = 8000;
PRAGMA journal_size_limit = 67108864;
PRAGMA cache_size = -64000;
PRAGMA temp_store = MEMORY;
PRAGMA mmap_size = 268435456;
PRAGMA page_size = 4096;
PRAGMA busy_timeout = 5000;
`;
/** Relay namespace-partitioned tables (schema v41). */
export const RELAY_SCHEMA = `
CREATE TABLE IF NOT EXISTS relay_nodes (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    info TEXT NOT NULL,
    registered_at INTEGER NOT NULL,
    lease_until INTEGER NOT NULL,
    last_heartbeat INTEGER,
    inbox_max_length INTEGER NOT NULL,
    dropped INTEGER NOT NULL DEFAULT 0,
    next_seq INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (namespace, id)
);
CREATE INDEX IF NOT EXISTS idx_relay_nodes_lease
    ON relay_nodes(namespace, lease_until);
CREATE INDEX IF NOT EXISTS idx_relay_nodes_registered
    ON relay_nodes(namespace, registered_at, id);

CREATE TABLE IF NOT EXISTS relay_subscriptions (
    namespace TEXT NOT NULL,
    node_id TEXT NOT NULL,
    endpoint_id TEXT NOT NULL,
    pattern TEXT NOT NULL,
    PRIMARY KEY (namespace, node_id, endpoint_id, pattern)
);
CREATE INDEX IF NOT EXISTS idx_relay_subscriptions_pattern
    ON relay_subscriptions(namespace, pattern, node_id, endpoint_id);

CREATE TABLE IF NOT EXISTS relay_retained (
    namespace TEXT NOT NULL,
    topic TEXT NOT NULL,
    mid TEXT NOT NULL,
    ts INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (namespace, topic)
);
CREATE INDEX IF NOT EXISTS idx_relay_retained_expires
    ON relay_retained(namespace, expires_at, topic);

CREATE TABLE IF NOT EXISTS relay_inbox (
    namespace TEXT NOT NULL,
    node_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    mid TEXT NOT NULL,
    topic TEXT NOT NULL,
    data TEXT NOT NULL,
    ts INTEGER NOT NULL,
    endpoint_ids TEXT NOT NULL,
    PRIMARY KEY (namespace, node_id, seq)
);
`;
/** Main schema creation. */
export const SCHEMA = `
-- Jobs table (using UUIDv7 for job IDs)
-- Uses BLOB for data fields (MessagePack serialization for ~2-3x faster than JSON)
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    queue TEXT NOT NULL,
    name TEXT,
    data BLOB NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    run_at INTEGER NOT NULL,
    started_at INTEGER,
    completed_at INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    backoff INTEGER NOT NULL DEFAULT 1000,
    ttl INTEGER,
    timeout INTEGER,
    unique_key TEXT,
    custom_id TEXT,
    depends_on BLOB,
    parent_id TEXT,
    children_ids BLOB,
    tags BLOB,
    state TEXT NOT NULL DEFAULT 'waiting',
    lifo INTEGER NOT NULL DEFAULT 0,
    group_id TEXT,
    progress INTEGER DEFAULT 0,
    progress_msg TEXT,
    remove_on_complete INTEGER DEFAULT 0,
    remove_on_fail INTEGER DEFAULT 0,
    fail_parent_on_failure INTEGER NOT NULL DEFAULT 0,
    remove_dependency_on_failure INTEGER NOT NULL DEFAULT 0,
    continue_parent_on_failure INTEGER NOT NULL DEFAULT 0,
    ignore_dependency_on_failure INTEGER NOT NULL DEFAULT 0,
    stall_timeout INTEGER,
    last_heartbeat INTEGER,
    stall_count INTEGER NOT NULL DEFAULT 0,
    timeline BLOB,
    stacktrace BLOB,
    dlq_retry_state BLOB,
    extended_options BLOB,
    checkpoint_result BLOB
);

-- Indexes for common queries
-- Stable createdAt/id pagination for unfiltered and logical-state queue views
CREATE INDEX IF NOT EXISTS idx_jobs_queue_created
    ON jobs(queue, created_at, id);
CREATE INDEX IF NOT EXISTS idx_jobs_queue_state_created
    ON jobs(queue, state, created_at, id);
CREATE INDEX IF NOT EXISTS idx_jobs_run_at
    ON jobs(run_at) WHERE state IN ('waiting', 'prioritized', 'waiting-children', 'delayed');

-- Durable outbox/state for terminal child failure propagation.
CREATE TABLE IF NOT EXISTS flow_failures (
    parent_id TEXT NOT NULL,
    child_id TEXT NOT NULL,
    child_queue TEXT NOT NULL,
    mode TEXT NOT NULL,
    error TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (parent_id, child_id)
);
CREATE INDEX IF NOT EXISTS idx_flow_failures_child
    ON flow_failures(child_id);

${DEPENDENCY_COMPLETION_SCHEMA}

-- Job results storage (BLOB for MessagePack)
CREATE TABLE IF NOT EXISTS job_results (
    job_id TEXT PRIMARY KEY,
    result BLOB,
    completed_at INTEGER NOT NULL
);

-- Dead letter queue (BLOB for MessagePack - stores full DlqEntry)
CREATE TABLE IF NOT EXISTS dlq (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL,
    queue TEXT NOT NULL,
    entry BLOB NOT NULL,
    entered_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dlq_queue ON dlq(queue);
CREATE INDEX IF NOT EXISTS idx_dlq_job_id ON dlq(job_id);
CREATE INDEX IF NOT EXISTS idx_dlq_entered_at ON dlq(entered_at);

-- Performance indexes for recovery and retention operations
-- Active-job recovery ordering on startup
CREATE INDEX IF NOT EXISTS idx_jobs_state_started
    ON jobs(state, started_at) WHERE state = 'active';
${COMPLETED_JOB_RETENTION_INDEX}

${COMPLETED_JOB_COUNTS_TABLE}
${COMPLETED_JOB_COUNT_TRIGGERS}

-- Cron jobs (BLOB for MessagePack)
CREATE TABLE IF NOT EXISTS cron_jobs (
    name TEXT PRIMARY KEY,
    queue TEXT NOT NULL,
    job_name TEXT,
    data BLOB NOT NULL,
    schedule TEXT,
    repeat_every INTEGER,
    priority INTEGER NOT NULL DEFAULT 0,
    next_run INTEGER NOT NULL,
    executions INTEGER NOT NULL DEFAULT 0,
    max_limit INTEGER,
    timezone TEXT,
    unique_key TEXT,
    dedup BLOB,
    skip_missed_on_restart INTEGER NOT NULL DEFAULT 0,
    skip_if_no_worker INTEGER NOT NULL DEFAULT 0,
    prevent_overlap INTEGER NOT NULL DEFAULT 1,
    job_options BLOB
);

-- Queue state persistence (optional)
CREATE TABLE IF NOT EXISTS queue_state (
    name TEXT PRIMARY KEY,
    paused INTEGER NOT NULL DEFAULT 0,
    rate_limit INTEGER,
    concurrency_limit INTEGER,
    concurrency_expires_at INTEGER,
    rate_limit_duration INTEGER,
    rate_limit_expires_at INTEGER,
    stall_enabled INTEGER,
    stall_interval INTEGER,
    max_stalls INTEGER,
    stall_grace_period INTEGER,
    dlq_config BLOB
);

-- Durable per-group overrides. Runtime rate windows remain in-memory in the
-- embedded single-broker engine, matching the existing queue-level limiter.
CREATE TABLE IF NOT EXISTS group_state (
    queue TEXT NOT NULL,
    group_id TEXT NOT NULL,
    rate_limit INTEGER,
    rate_duration INTEGER,
    concurrency_limit INTEGER,
    concurrency_expires_at INTEGER,
    paused INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, group_id)
);

-- Exact per-queue retained lifecycle event counts for trimEvents(), bounded by
-- QueueManagerConfig.maxQueueEvents without persisting write-only event rows.
CREATE TABLE IF NOT EXISTS queue_event_counts (
    queue TEXT PRIMARY KEY,
    count INTEGER NOT NULL CHECK (count >= 0)
);

-- Cumulative terminal counters are separate from bounded minute buckets so
-- pruning old data points never resets meta.count.
CREATE TABLE IF NOT EXISTS queue_metrics_meta (
    queue TEXT NOT NULL,
    type TEXT NOT NULL CHECK (type IN ('completed', 'failed')),
    total_count INTEGER NOT NULL DEFAULT 0,
    prev_ts INTEGER NOT NULL DEFAULT 0,
    prev_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, type)
);
CREATE TABLE IF NOT EXISTS queue_metric_buckets (
    queue TEXT NOT NULL,
    type TEXT NOT NULL CHECK (type IN ('completed', 'failed')),
    minute INTEGER NOT NULL,
    count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, type, minute)
);
${RELAY_SCHEMA}
`;
/** Migration version table */
export const MIGRATION_TABLE = `
CREATE TABLE IF NOT EXISTS migrations (
    version INTEGER PRIMARY KEY,
    applied_at INTEGER NOT NULL
);
`;
/** Current schema version */
export const SCHEMA_VERSION = 41;
