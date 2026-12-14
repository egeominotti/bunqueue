import type { Database } from 'bun:sqlite';
import { rawJobDataBytes, timelineForImmediatePack, type Job } from '../../domain/types/job';
import { getDlqRetryState } from '../../domain/types/dlq';
import { encodeJobOptions } from './jobOptionsBlob';
import { pack, persistedJobStateForWrite, persistedStallCount } from './sqliteSerializer';
import type { BatchInsertResult } from './types/batch';

const COLUMNS_PER_ROW = 39;
// SQLite 3.32+ supports 32,766 bind parameters; 128 * 38 = 4,864 keeps chunks large and bounded.
const MAX_ROWS_PER_INSERT = Math.min(128, Math.floor(32_766 / COLUMNS_PER_ROW));
const SMALL_STMT_CACHE_LIMIT = 32;
const MAX_REMAINDER_STMT_CACHE = 16;

function isConstraintError(error: Error): boolean {
  const code = (error as { code?: string }).code ?? '';
  return code.startsWith('SQLITE_CONSTRAINT') || /constraint failed/i.test(error.message);
}

/** Multi-row SQLite insert manager with per-row failure isolation. */
export class BatchInsertManager {
  private readonly db: Database;
  private readonly cache = new Map<number, ReturnType<Database['prepare']>>();
  private readonly remainderCache = new Map<number, ReturnType<Database['prepare']>>();
  private readonly batchTx: (jobs: Job[], now: number) => void;

  constructor(db: Database) {
    this.db = db;
    this.batchTx = db.transaction((jobs: Job[], now: number) => {
      for (let offset = 0; offset < jobs.length; offset += MAX_ROWS_PER_INSERT) {
        const end = Math.min(offset + MAX_ROWS_PER_INSERT, jobs.length);
        this.insertJobsChunk(jobs, offset, end, now);
      }
    });
  }

  insertJobsBatch(jobs: Job[]): BatchInsertResult {
    if (jobs.length === 0) return { transient: [], conflicts: [] };
    const now = Date.now();

    try {
      this.batchTx(jobs, now);
      return { transient: [], conflicts: [] };
    } catch (error) {
      const batchError = error instanceof Error ? error : new Error(String(error));
      return this.insertRowByRow(jobs, now, batchError);
    }
  }

  private insertRowByRow(jobs: Job[], now: number, batchError: Error): BatchInsertResult {
    const transient: Job[] = [];
    const conflicts: Job[] = [];
    for (let i = 0; i < jobs.length; i++) {
      const job = jobs[i];
      try {
        this.insertJobsChunk(jobs, i, i + 1, now);
      } catch (error) {
        const rowError = error instanceof Error ? error : new Error(String(error));
        if (isConstraintError(rowError)) conflicts.push(job);
        else transient.push(job);
      }
    }
    return { transient, conflicts, error: batchError };
  }

  private getBatchInsertStmt(size: number): ReturnType<Database['prepare']> {
    let statement = this.cache.get(size) ?? this.remainderCache.get(size);
    if (!statement) {
      const rowPlaceholder = `(${Array(COLUMNS_PER_ROW).fill('?').join(', ')})`;
      const placeholders = Array(size).fill(rowPlaceholder).join(', ');
      const sql = `INSERT INTO jobs (
        id, queue, name, data, priority, created_at, run_at, attempts, max_attempts,
        backoff, ttl, timeout, unique_key, custom_id, depends_on, parent_id,
        children_ids, tags, state, lifo, group_id, remove_on_complete, remove_on_fail,
        fail_parent_on_failure, remove_dependency_on_failure,
        continue_parent_on_failure, ignore_dependency_on_failure,
        stall_timeout, stall_count, timeline, dlq_retry_state, extended_options,
        started_at, completed_at, progress, progress_msg, last_heartbeat, stacktrace, checkpoint_result
      ) VALUES ${placeholders}
      ON CONFLICT(id) DO UPDATE SET
        queue=excluded.queue, name=excluded.name, data=excluded.data, priority=excluded.priority,
        created_at=excluded.created_at, run_at=excluded.run_at, attempts=excluded.attempts,
        max_attempts=excluded.max_attempts, backoff=excluded.backoff, ttl=excluded.ttl,
        timeout=excluded.timeout, unique_key=excluded.unique_key, custom_id=excluded.custom_id,
        depends_on=excluded.depends_on, parent_id=excluded.parent_id, children_ids=excluded.children_ids,
        tags=excluded.tags, state=excluded.state, lifo=excluded.lifo, group_id=excluded.group_id,
        remove_on_complete=excluded.remove_on_complete, remove_on_fail=excluded.remove_on_fail,
        fail_parent_on_failure=excluded.fail_parent_on_failure,
        remove_dependency_on_failure=excluded.remove_dependency_on_failure,
        continue_parent_on_failure=excluded.continue_parent_on_failure,
        ignore_dependency_on_failure=excluded.ignore_dependency_on_failure,
        stall_timeout=excluded.stall_timeout, stall_count=excluded.stall_count,
        timeline=excluded.timeline, dlq_retry_state=excluded.dlq_retry_state,
        extended_options=excluded.extended_options,
        started_at=excluded.started_at, completed_at=excluded.completed_at,
        progress=excluded.progress, progress_msg=excluded.progress_msg,
        last_heartbeat=excluded.last_heartbeat, stacktrace=excluded.stacktrace,
        checkpoint_result=excluded.checkpoint_result`;
      statement = this.db.prepare(sql);
      if (size <= SMALL_STMT_CACHE_LIMIT || size === MAX_ROWS_PER_INSERT) {
        this.cache.set(size, statement);
      } else {
        if (this.remainderCache.size >= MAX_REMAINDER_STMT_CACHE) {
          const oldestKey = this.remainderCache.keys().next().value;
          if (oldestKey !== undefined) {
            this.remainderCache.get(oldestKey)?.finalize();
            this.remainderCache.delete(oldestKey);
          }
        }
        this.remainderCache.set(size, statement);
      }
    }
    return statement;
  }

  private insertJobsChunk(jobs: Job[], start: number, end: number, now: number): void {
    const count = end - start;
    const statement = this.getBatchInsertStmt(count);
    const values: unknown[] = new Array<unknown>(count * COLUMNS_PER_ROW);
    let cursor = 0;
    for (let i = start; i < end; i++) {
      const job = jobs[i];
      const state = persistedJobStateForWrite(job, now);
      const dlqRetryState = getDlqRetryState(job);
      const tl = timelineForImmediatePack(job);
      values[cursor++] = job.id;
      values[cursor++] = job.queue;
      values[cursor++] = job.name;
      values[cursor++] = rawJobDataBytes(job) ?? pack(job.data);
      values[cursor++] = job.priority;
      values[cursor++] = job.createdAt;
      values[cursor++] = job.runAt;
      values[cursor++] = job.attempts;
      values[cursor++] = job.maxAttempts;
      values[cursor++] = job.backoff;
      values[cursor++] = job.ttl;
      values[cursor++] = job.timeout;
      values[cursor++] = job.uniqueKey;
      values[cursor++] = job.customId;
      values[cursor++] = job.dependsOn.length > 0 ? pack(job.dependsOn) : null;
      values[cursor++] = job.parentId;
      values[cursor++] = job.childrenIds.length > 0 ? pack(job.childrenIds) : null;
      values[cursor++] = job.tags.length > 0 ? pack(job.tags) : null;
      values[cursor++] = state;
      values[cursor++] = job.lifo ? 1 : 0;
      values[cursor++] = job.groupId;
      values[cursor++] = job.removeOnComplete === true ? 1 : 0;
      values[cursor++] = job.removeOnFail === true ? 1 : 0;
      values[cursor++] = job.failParentOnFailure ? 1 : 0;
      values[cursor++] = job.removeDependencyOnFailure ? 1 : 0;
      values[cursor++] = job.continueParentOnFailure ? 1 : 0;
      values[cursor++] = job.ignoreDependencyOnFailure ? 1 : 0;
      values[cursor++] = job.stallTimeout;
      values[cursor++] = persistedStallCount(job);
      values[cursor++] = tl ? pack(tl) : null;
      values[cursor++] = dlqRetryState ? pack(dlqRetryState) : null;
      values[cursor++] = encodeJobOptions(job);
      values[cursor++] = job.startedAt;
      values[cursor++] = job.completedAt;
      values[cursor++] = state === 'completed' ? 100 : (job.progress ?? 0);
      values[cursor++] = job.progressMessage ?? null;
      values[cursor++] = job.lastHeartbeat ?? job.createdAt;
      values[cursor++] = job.stacktrace ? pack(job.stacktrace) : null;
      values[cursor++] = job.checkpointResult !== undefined ? pack(job.checkpointResult) : null;
    }
    statement.run(...(values as (string | number | bigint | null | Uint8Array)[]));
  }
}
