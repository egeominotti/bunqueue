import { getDlqRetryState } from '../../../domain/types/dlq';
import type { Job, JobId } from '../../../domain/types/job';
import type { DependencyCompletionRecord } from '../dependencyCompletionStore';
import type { DurableAdmissionMetadata } from '../types/admission';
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
    this.safeWrite(() => {
      this.db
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
    });
  }

  /** Atomically move a completed job back to waiting and retire its old result. */
  requeueCompletedJob(job: Job): void {
    this.flushIfBuffered(job.id);
    const dlqRetryState = getDlqRetryState(job);
    this.safeWrite(() => {
      const transaction = this.db.transaction(() => {
        const result = this.db
          .prepare(
            `UPDATE jobs SET
               attempts = ?, stall_count = ?, run_at = ?, state = 'waiting',
               started_at = NULL, completed_at = NULL, progress = ?,
               progress_msg = ?, last_heartbeat = ?, timeline = ?,
               dlq_retry_state = ?
             WHERE id = ? AND state = 'completed'`
          )
          .run(
            job.attempts,
            persistedStallCount(job),
            job.runAt,
            job.progress,
            job.progressMessage,
            job.lastHeartbeat,
            job.timeline.length > 0 ? pack(job.timeline) : null,
            dlqRetryState ? pack(dlqRetryState) : null,
            job.id
          );
        if (result.changes === 0) {
          throw new Error(`Completed job is not persisted: ${String(job.id)}`);
        }
        this.statements.get('deleteJobResult')!.run(job.id);
      });
      transaction();
    });
  }

  deleteJob(jobId: JobId): void {
    this.safeWrite(() => {
      const transaction = this.db.transaction((id: JobId) => {
        this.runDeleteJobRows(id);
      });
      transaction(jobId);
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
        this.db.prepare(DELETE_QUEUE_JOB_RESULTS_FROM_JOBS_SQL).run(queue, queue);
        this.db.prepare(DELETE_QUEUE_JOB_RESULTS_FROM_DLQ_SQL).run(queue, queue, queue);
        this.db
          .prepare(DELETE_QUEUE_FLOW_FAILURES_SQL)
          .run(queue, queue, queue, queue, queue, queue, queue, queue);
        this.db.prepare('DELETE FROM jobs WHERE queue = ?').run(queue);
        this.db.prepare('DELETE FROM dlq WHERE queue = ?').run(queue);
        this.db.prepare('DELETE FROM dependency_completions WHERE queue = ?').run(queue);
        dependencyCompletions = this.dependencyCompletionStore.reconcilePinsInTransaction(
          referencedDependencyIds,
          dependencyRetentionLimit
        );
        this.telemetryStore.deleteQueueTelemetryRows(queue);
        this.db.prepare('DELETE FROM queue_state WHERE name = ?').run(queue);
        this.db.prepare('DELETE FROM group_state WHERE queue = ?').run(queue);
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
      const transaction = this.db.transaction(() => {
        this.runDeleteJobRows(oldJobId);
        this.runAdmissionMetadata(admission);
        this.runInsertJobStmt(newJob);
      });
      transaction();
    });
    this.writeBuffer.removePending(oldJobId);
    this.finalizeAdmissionMetadata(admission);
  }

  /**
   * Move an active owner's dedup key to its successor in one transaction. Clearing
   * the persisted key (and any custom-ID retirement) commits with the successor row,
   * so a crash never leaves the key unowned. `_durable` does not change the write path.
   */
  transferActiveDedupJob(
    oldJobId: JobId,
    newJob: Job,
    _durable?: boolean,
    admission?: DurableAdmissionMetadata
  ): void {
    this.safeWrite(() => {
      const transaction = this.db.transaction(() => {
        this.runClearActiveDedupKey(oldJobId);
        this.runAdmissionMetadata(admission);
        this.runInsertJobStmt(newJob);
      });
      transaction();
    });
    this.finalizeAdmissionMetadata(admission);
  }

  protected runDeleteJobRows(jobId: JobId): void {
    this.statements.get('deleteJob')!.run(jobId);
    this.statements.get('deleteJobResult')!.run(jobId);
    this.db.query('DELETE FROM flow_failures WHERE parent_id = ?').run(jobId);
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
    this.safeWrite(() => {
      this.db.prepare('UPDATE jobs SET data = ? WHERE id = ?').run(pack(data), jobId);
    });
  }

  clearJobUniqueKey(jobId: JobId): void {
    this.flushIfBuffered(jobId);
    this.safeWrite(() => {
      this.db.prepare('UPDATE jobs SET unique_key = NULL WHERE id = ?').run(jobId);
    });
  }

  updateJobPriority(jobId: JobId, priority: number, lifo: boolean): void {
    this.flushIfBuffered(jobId);
    this.safeWrite(() => {
      this.db
        .prepare('UPDATE jobs SET priority = ?, lifo = ? WHERE id = ?')
        .run(priority, lifo ? 1 : 0, jobId);
    });
  }

  updateJobProgress(
    jobId: JobId,
    progress: number,
    message: string | null,
    lastHeartbeat: number
  ): void {
    this.flushIfBuffered(jobId);
    this.safeWrite(() => {
      this.statements.get('updateJobProgress')!.run(progress, message, lastHeartbeat, jobId);
    });
  }

  updateRunAt(jobId: JobId, runAt: number): void {
    const state = runAt > Date.now() ? 'delayed' : 'waiting';
    this.writeBuffer.setPendingState(jobId, state);
    this.flushIfBuffered(jobId);
    this.safeWrite(() => {
      this.db
        .prepare('UPDATE jobs SET run_at = ?, state = ?, started_at = NULL WHERE id = ?')
        .run(runAt, state, jobId);
    });
  }

  updateJobChildrenIds(jobId: JobId, childrenIds: JobId[]): void {
    this.flushIfBuffered(jobId);
    this.safeWrite(() => {
      this.db
        .prepare('UPDATE jobs SET children_ids = ? WHERE id = ?')
        .run(childrenIds.length > 0 ? pack(childrenIds) : null, jobId);
    });
  }
}
