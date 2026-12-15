import { getDlqRetryState, setDlqRetryState } from '../../../domain/types/dlq';
import type { Job, JobId } from '../../../domain/types/job';
import type { DependencyCompletionRecord } from '../dependencyCompletionStore';
import type { DurableAdmissionMetadata } from '../types/admission';
import { encodeJobOptions } from '../jobOptionsBlob';
import { pack, persistedStallCount } from '../sqliteSerializer';
import { SqliteJobs } from './jobs';
import {
  DELETE_QUEUE_FLOW_FAILURES_SQL,
  DELETE_QUEUE_JOB_RESULTS_FROM_DLQ_SQL,
  DELETE_QUEUE_JOB_RESULTS_FROM_JOBS_SQL,
} from './queueDeletionSql';

export interface QueueDeletionResult {
  bufferedJobIds: JobId[];
  dependencyCompletions: DependencyCompletionRecord[];
}

/** Non-terminal job field and scheduling mutations. */
export abstract class SqliteMutations extends SqliteJobs {
  updateForRetry(job: Job): void {
    this.writeBuffer.setPendingState(job.id, 'waiting');
    this.flushIfBuffered(job.id);
    const dlqRetryState = getDlqRetryState(job);
    this.writeBuffer.updatePending(job.id, (buffered) => {
      buffered.attempts = job.attempts;
      buffered.stallCount = persistedStallCount(job);
      buffered.runAt = job.runAt;
      buffered.startedAt = null;
      buffered.timeline = job.timeline;
      buffered.stacktrace = job.stacktrace;
      setDlqRetryState(buffered, dlqRetryState);
    });
    this.safeWrite(() => {
      const res = this.db
        .query(
          'UPDATE jobs SET attempts = ?, stall_count = ?, run_at = ?, state = ?, started_at = NULL, timeline = ?, stacktrace = ?, dlq_retry_state = ? WHERE id = ?'
        )
        .run(
          job.attempts,
          persistedStallCount(job),
          job.runAt,
          'waiting',
          job.timeline.length > 0 ? pack(job.timeline) : null,
          job.stacktrace && job.stacktrace.length > 0 ? pack(job.stacktrace) : null,
          dlqRetryState ? pack(dlqRetryState) : null,
          job.id
        );
      return res.changes > 0;
    });
  }

  /** Atomically move a completed job back to waiting and retire its old result. */
  requeueCompletedJob(job: Job): void {
    this.flushIfBuffered(job.id);
    const dlqRetryState = getDlqRetryState(job);
    const sql =
      "UPDATE jobs SET attempts = ?, max_attempts = ?, backoff = ?, stall_count = ?, run_at = ?, state = 'waiting', started_at = NULL, completed_at = NULL, progress = ?, progress_msg = ?, last_heartbeat = ?, timeline = ?, dlq_retry_state = ?, extended_options = ? WHERE id = ? AND state = 'completed'";
    this.safeWrite(() => {
      this.db.transaction(() => {
        const result = this.db
          .query(sql)
          .run(
            job.attempts,
            job.maxAttempts,
            job.backoff,
            persistedStallCount(job),
            job.runAt,
            job.progress,
            job.progressMessage,
            job.lastHeartbeat,
            job.timeline.length > 0 ? pack(job.timeline) : null,
            dlqRetryState ? pack(dlqRetryState) : null,
            encodeJobOptions(job),
            job.id
          );
        if (result.changes === 0)
          throw new Error(`Completed job is not persisted: ${String(job.id)}`);
        this.statements.get('deleteJobResult')!.run(job.id);
        this.db.query('DELETE FROM flow_failures WHERE parent_id = ?').run(job.id);
      })();
    });
  }

  deleteJob(jobId: JobId): void {
    this.safeWrite(() => {
      let changes = 0;
      this.db.transaction((id: JobId) => {
        changes = this.runDeleteJobRows(id);
      })(jobId);
      return changes > 0;
    });
    this.writeBuffer.removePending(jobId);
  }

  /** Commit every durable queue-owned deletion before removing buffered jobs. */
  deleteJobsForQueue(
    queue: string,
    referencedDependencyIds: ReadonlySet<JobId>,
    dependencyRetentionLimit: number
  ): QueueDeletionResult {
    let dependencyCompletions: DependencyCompletionRecord[] = [];
    this.safeWrite(() => {
      this.db.transaction(() => {
        this.db.query(DELETE_QUEUE_JOB_RESULTS_FROM_JOBS_SQL).run(queue, queue);
        this.db.query(DELETE_QUEUE_JOB_RESULTS_FROM_DLQ_SQL).run(queue, queue, queue);
        this.db
          .query(DELETE_QUEUE_FLOW_FAILURES_SQL)
          .run(queue, queue, queue, queue, queue, queue, queue, queue);
        this.db.query('DELETE FROM jobs WHERE queue = ?').run(queue);
        this.db.query('DELETE FROM dlq WHERE queue = ?').run(queue);
        this.db.query('DELETE FROM dependency_completions WHERE queue = ?').run(queue);
        dependencyCompletions = this.dependencyCompletionStore.reconcilePinsInTransaction(
          referencedDependencyIds,
          dependencyRetentionLimit
        );
        this.telemetryStore.deleteQueueTelemetryRows(queue);
        this.db.query('DELETE FROM queue_state WHERE name = ?').run(queue);
        this.db.query('DELETE FROM group_state WHERE queue = ?').run(queue);
      })();
    });
    this.telemetryStore.markQueueTelemetryCleared(queue);
    return {
      bufferedJobIds: this.writeBuffer.removePendingForQueue(queue),
      dependencyCompletions,
    };
  }

  /**
   * Retire a pending dedup owner and insert its successor in one transaction. The
   * retirement deletes the persisted owner, so the successor is never buffered: a
   * crash inside the flush window would otherwise erase both. `_durable` is accepted
   * for call-site symmetry and does not change the write path.
   */
  replaceJob(
    oldJobId: JobId,
    newJob: Job,
    _durable?: boolean,
    admission?: DurableAdmissionMetadata
  ): void {
    this.safeWrite(() => {
      this.db.transaction(() => {
        this.runDeleteJobRows(oldJobId);
        this.runAdmissionMetadata(admission);
        this.runInsertJobStmt(newJob);
      })();
    });
    this.writeBuffer.removePending(oldJobId);
    this.writeBuffer.removePending(newJob.id);
    this.finalizeAdmissionMetadata(admission);
  }

  /** Move an active owner's dedup key to its successor in one transaction. */
  transferActiveDedupJob(
    oldJobId: JobId,
    newJob: Job,
    _durable?: boolean,
    admission?: DurableAdmissionMetadata
  ): void {
    this.safeWrite(() => {
      this.db.transaction(() => {
        this.runClearActiveDedupKey(oldJobId);
        this.runAdmissionMetadata(admission);
        this.runInsertJobStmt(newJob);
      })();
    });
    this.writeBuffer.removePending(newJob.id);
    this.finalizeAdmissionMetadata(admission);
  }

  protected runDeleteJobRows(jobId: JobId): number {
    const r1 = this.statements.get('deleteJob')!.run(jobId);
    const r2 = this.statements.get('deleteJobResult')!.run(jobId);
    const r3 = this.db.query('DELETE FROM flow_failures WHERE parent_id = ?').run(jobId);
    return r1.changes + r2.changes + r3.changes;
  }

  protected runClearActiveDedupKey(jobId: JobId): void {
    const result = this.db
      .query("UPDATE jobs SET unique_key = NULL WHERE id = ? AND state = 'active'")
      .run(jobId);
    if (result.changes === 0) {
      throw new Error(`Active deduplication owner is not persisted: ${String(jobId)}`);
    }
  }

  updateJobData(jobId: JobId, data: unknown): void {
    this.flushIfBuffered(jobId);
    this.writeBuffer.updatePending(jobId, (job) => {
      (job as { data: unknown }).data = data;
    });
    this.safeWrite(
      () =>
        this.db.query('UPDATE jobs SET data = ? WHERE id = ?').run(pack(data), jobId).changes > 0
    );
  }

  clearJobUniqueKey(jobId: JobId): void {
    this.flushIfBuffered(jobId);
    this.writeBuffer.updatePending(jobId, (job) => {
      (job as { uniqueKey: string | null }).uniqueKey = null;
    });
    this.safeWrite(
      () => this.db.query('UPDATE jobs SET unique_key = NULL WHERE id = ?').run(jobId).changes > 0
    );
  }

  updateJobPriority(jobId: JobId, priority: number, lifo: boolean): void {
    this.flushIfBuffered(jobId);
    this.writeBuffer.updatePending(jobId, (job) => {
      const mutable = job as { priority: number; lifo: boolean };
      mutable.priority = priority;
      mutable.lifo = lifo;
    });
    this.safeWrite(
      () =>
        this.db
          .query('UPDATE jobs SET priority = ?, lifo = ? WHERE id = ?')
          .run(priority, lifo ? 1 : 0, jobId).changes > 0
    );
  }

  updateJobProgress(
    jobId: JobId,
    progress: number,
    message: string | null,
    lastHeartbeat: number
  ): void {
    this.flushIfBuffered(jobId);
    this.writeBuffer.updatePending(jobId, (job) => {
      job.progress = progress;
      job.progressMessage = message;
      job.lastHeartbeat = lastHeartbeat;
    });
    this.safeWrite(
      () =>
        this.statements.get('updateJobProgress')!.run(progress, message, lastHeartbeat, jobId)
          .changes > 0
    );
  }

  updateRunAt(jobId: JobId, runAt: number): void {
    const state = runAt > Date.now() ? 'delayed' : 'waiting';
    this.writeBuffer.setPendingState(jobId, state);
    this.flushIfBuffered(jobId);
    this.writeBuffer.updatePending(jobId, (job) => {
      job.runAt = runAt;
      job.startedAt = null;
    });
    this.safeWrite(
      () =>
        this.db
          .query('UPDATE jobs SET run_at = ?, state = ?, started_at = NULL WHERE id = ?')
          .run(runAt, state, jobId).changes > 0
    );
  }

  updateRunAtBatch(jobIds: readonly JobId[], runAt: number): void {
    if (jobIds.length === 0) return;
    const state = runAt > Date.now() ? 'delayed' : 'waiting';
    let hasPending = false;
    for (const id of jobIds) hasPending = this.writeBuffer.setPendingState(id, state) || hasPending;
    if (hasPending) {
      this.flushPendingBatch();
      for (const id of jobIds) {
        this.writeBuffer.updatePending(id, (job) => {
          job.runAt = runAt;
          job.startedAt = null;
        });
      }
    }
    this.safeWrite(() => {
      let changes = 0;
      const stmt = this.db.query(
        'UPDATE jobs SET run_at = ?, state = ?, started_at = NULL WHERE id = ?'
      );
      this.db.transaction((ids: readonly JobId[]) => {
        for (const id of ids) changes += stmt.run(runAt, state, id).changes;
      })(jobIds);
      return changes > 0;
    });
  }

  updateJobChildrenIds(jobId: JobId, childrenIds: JobId[]): void {
    this.flushIfBuffered(jobId);
    this.writeBuffer.updatePending(jobId, (job) => {
      job.childrenIds = childrenIds;
    });
    this.safeWrite(
      () =>
        this.db
          .query('UPDATE jobs SET children_ids = ? WHERE id = ?')
          .run(childrenIds.length > 0 ? pack(childrenIds) : null, jobId).changes > 0
    );
  }
}
