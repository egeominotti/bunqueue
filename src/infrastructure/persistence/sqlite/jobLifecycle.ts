import { getDlqRetryState } from '../../../domain/types/dlq';
import {
  assertWellFormedJobId,
  rawJobDataBytes,
  type Job,
  type JobId,
  type JobTimelineEntry,
} from '../../../domain/types/job';
import { encodeJobOptions } from '../jobOptionsBlob';
import {
  pack,
  persistedJobStateForWrite,
  persistedStallCount,
  queuedJobState,
} from '../sqliteSerializer';
import type { DurableAdmissionMetadata } from '../types/admission';
import type { ActiveJobWrite, CompletedJobWrite } from '../types/sqlite';
import { SqliteAdmission } from './admission';

const UPDATE_JOB_STATE_WITH_OPTIONS_SQL =
  'UPDATE jobs SET state = ?, started_at = ?, timeline = ?, extended_options = ? WHERE id = ?';

/** Buffered admission and lifecycle state persistence. */
export abstract class SqliteJobLifecycle extends SqliteAdmission {
  private markActiveBatchTx: ((updates: readonly ActiveJobWrite[]) => number) | null = null;
  private markCompletedBatchTx: ((updates: readonly CompletedJobWrite[]) => number) | null = null;
  private updateJobStateWithOptionsStmt: ReturnType<SqliteAdmission['db']['prepare']> | null = null;
  /**
   * Buffer a plain admission. A durable admission, or one that retires a previous
   * generation, commits the retirement and the successor row in one transaction.
   */
  insertJob(job: Job, durable?: boolean, admission?: DurableAdmissionMetadata): void {
    assertWellFormedJobId(job.id);
    if (durable || this.retiresGeneration(admission)) {
      this.insertJobImmediate(job, admission);
      return;
    }
    this.commitBufferedAdmissionMetadata(admission);
    this.writeBuffer.add(job);
  }

  insertJobImmediate(job: Job, admission?: DurableAdmissionMetadata): void {
    if (!this.hasAdmissionMetadata(admission)) {
      this.safeWrite(() => this.runInsertJobStmt(job));
      this.writeBuffer.removePending(job.id);
      return;
    }
    this.safeWrite(() => {
      const transaction = this.db.transaction(() => {
        this.runAdmissionMetadata(admission);
        this.runInsertJobStmt(job);
      });
      transaction();
    });
    this.finalizeAdmissionMetadata(admission);
    this.writeBuffer.removePending(job.id);
  }

  protected runInsertJobStmt(job: Job): void {
    assertWellFormedJobId(job.id);
    const dlqRetryState = getDlqRetryState(job);
    const state = persistedJobStateForWrite(job);
    this.statements
      .get('insertJob')!
      .run(
        job.id,
        job.queue,
        job.name,
        rawJobDataBytes(job) ?? pack(job.data),
        job.priority,
        job.createdAt,
        job.runAt,
        job.attempts,
        job.maxAttempts,
        job.backoff,
        job.ttl,
        job.timeout,
        job.uniqueKey,
        job.customId,
        job.dependsOn.length > 0 ? pack(job.dependsOn) : null,
        job.parentId,
        job.childrenIds.length > 0 ? pack(job.childrenIds) : null,
        job.tags.length > 0 ? pack(job.tags) : null,
        state,
        job.lifo ? 1 : 0,
        job.groupId,
        job.removeOnComplete === true ? 1 : 0,
        job.removeOnFail === true ? 1 : 0,
        job.failParentOnFailure ? 1 : 0,
        job.removeDependencyOnFailure ? 1 : 0,
        job.continueParentOnFailure ? 1 : 0,
        job.ignoreDependencyOnFailure ? 1 : 0,
        job.stallTimeout,
        persistedStallCount(job),
        job.timeline.length > 0 ? pack(job.timeline) : null,
        dlqRetryState ? pack(dlqRetryState) : null,
        encodeJobOptions(job),
        job.startedAt,
        job.completedAt,
        state === 'completed' ? 100 : (job.progress ?? 0),
        job.progressMessage ?? null,
        job.lastHeartbeat ?? job.createdAt,
        job.stacktrace ? pack(job.stacktrace) : null
      );
  }

  protected flushIfBuffered(jobId: JobId): void {
    if (!this.writeBuffer.hasPending(String(jobId))) return;
    try {
      this.writeBuffer.flushIfReady();
    } catch {
      // Flush errors are already reported by the buffer callbacks.
    }
  }

  protected flushPendingBatch(): void {
    try {
      this.writeBuffer.flushIfReady();
    } catch {
      // Flush errors are already reported by the buffer callbacks.
    }
  }

  private getActiveWithOptionsStmt() {
    return (this.updateJobStateWithOptionsStmt ??= this.db.prepare(
      UPDATE_JOB_STATE_WITH_OPTIONS_SQL
    ));
  }

  private applyActiveToBuffered(
    jobId: JobId,
    startedAt: number | null,
    timeline?: JobTimelineEntry[],
    job?: Job
  ): void {
    this.writeBuffer.updatePending(jobId, (buffered) => {
      buffered.startedAt = startedAt;
      if (timeline) buffered.timeline = timeline;
      if (job) {
        if (job.processedBy !== undefined) buffered.processedBy = job.processedBy;
        else delete buffered.processedBy;
      }
    });
  }

  markActive(
    jobId: JobId,
    startedAt: number,
    timeline?: JobTimelineEntry[],
    job?: Job,
    updateOptions?: boolean
  ): void {
    this.writeBuffer.setPendingState(jobId, 'active');
    this.flushIfBuffered(jobId);
    this.applyActiveToBuffered(jobId, startedAt, timeline, job);
    this.safeWrite(() => {
      const packedTimeline = timeline && timeline.length > 0 ? pack(timeline) : null;
      const shouldUpdateOptions = Boolean(job && (updateOptions || job.processedBy !== undefined));
      const res = shouldUpdateOptions
        ? this.getActiveWithOptionsStmt().run(
            'active',
            startedAt,
            packedTimeline,
            encodeJobOptions(job!),
            jobId
          )
        : this.statements.get('updateJobState')!.run('active', startedAt, packedTimeline, jobId);
      return res.changes > 0;
    });
  }

  markActiveBatch(updates: readonly ActiveJobWrite[]): void {
    if (updates.length === 0) return;
    let hasPending = false;
    for (const update of updates) {
      hasPending = this.writeBuffer.setPendingState(update.jobId, 'active') || hasPending;
    }
    if (hasPending) {
      this.flushPendingBatch();
      for (const u of updates) this.applyActiveToBuffered(u.jobId, u.startedAt, u.timeline, u.job);
    }
    const tx = (this.markActiveBatchTx ??= this.db.transaction(
      (batch: readonly ActiveJobWrite[]) => {
        const statement = this.statements.get('updateJobState')!;
        let changes = 0;
        for (let i = 0; i < batch.length; i++) {
          const u = batch[i];
          const timeline = u.timeline?.length ? pack(u.timeline) : null;
          const opts =
            u.job && (u.updateOptions || u.job.processedBy !== undefined)
              ? encodeJobOptions(u.job)
              : null;
          const res = opts
            ? this.getActiveWithOptionsStmt().run('active', u.startedAt, timeline, opts, u.jobId)
            : statement.run('active', u.startedAt, timeline, u.jobId);
          changes += res.changes;
        }
        return changes;
      }
    ));
    this.safeWrite(() => tx(updates) > 0);
  }

  /**
   * Persist an active job's return to its queue without a charged attempt (a worker
   * disconnect release): the queued state the live broker holds it in, `started_at`
   * cleared, attempts and stall count untouched. A job still in the WriteBuffer keeps
   * that state when its insert lands, so startup recovery never sees it as `active`.
   */
  markReleased(job: Job): void {
    const state = queuedJobState(job);
    this.writeBuffer.setPendingState(job.id, state);
    this.flushIfBuffered(job.id);
    this.applyActiveToBuffered(job.id, null, job.timeline, job);
    this.safeWrite(() => {
      const timeline = job.timeline.length > 0 ? pack(job.timeline) : null;
      return (
        this.getActiveWithOptionsStmt().run(state, null, timeline, encodeJobOptions(job), job.id)
          .changes > 0
      );
    });
  }

  markWaitingChildren(jobId: JobId, timeline?: JobTimelineEntry[], job?: Job): void {
    this.writeBuffer.setPendingState(jobId, 'waiting-children');
    this.flushIfBuffered(jobId);
    this.writeBuffer.updatePending(jobId, (buffered) => {
      buffered.startedAt = null;
      if (timeline) buffered.timeline = timeline;
      if (job?.manuallyParked !== undefined) buffered.manuallyParked = job.manuallyParked;
      if (job?.childrenIds) buffered.childrenIds = job.childrenIds;
      if (job?.dependsOn) (buffered as { dependsOn: JobId[] }).dependsOn = job.dependsOn;
    });
    this.safeWrite(() => {
      const res = this.db
        .query(
          'UPDATE jobs SET state = ?, started_at = NULL, timeline = ?, children_ids = COALESCE(?, children_ids), depends_on = COALESCE(?, depends_on), extended_options = COALESCE(?, extended_options) WHERE id = ?'
        )
        .run(
          'waiting-children',
          timeline && timeline.length > 0 ? pack(timeline) : null,
          job && job.childrenIds.length > 0 ? pack(job.childrenIds) : null,
          job && job.dependsOn.length > 0 ? pack(job.dependsOn) : null,
          job ? encodeJobOptions(job) : null,
          jobId
        );
      return res.changes > 0;
    });
  }

  markCompleted(jobId: JobId, completedAt: number, timeline?: JobTimelineEntry[]): void {
    this.writeBuffer.setPendingState(jobId, 'completed');
    this.flushIfBuffered(jobId);
    this.writeBuffer.updatePending(jobId, (buffered) => {
      buffered.completedAt = completedAt;
      if (timeline) buffered.timeline = timeline;
    });
    this.safeWrite(() => {
      const res = this.statements
        .get('completeJob')!
        .run(
          'completed',
          completedAt,
          timeline && timeline.length > 0 ? pack(timeline) : null,
          jobId
        );
      return res.changes > 0;
    });
  }

  markCompletedBatch(updates: readonly CompletedJobWrite[]): void {
    if (updates.length === 0) return;
    let hasPending = false;
    for (const update of updates) {
      hasPending = this.writeBuffer.setPendingState(update.jobId, 'completed') || hasPending;
    }
    if (hasPending) {
      this.flushPendingBatch();
      for (const update of updates) {
        this.writeBuffer.updatePending(update.jobId, (buffered) => {
          buffered.completedAt = update.completedAt;
          if (update.timeline) buffered.timeline = update.timeline;
        });
      }
    }
    const tx = (this.markCompletedBatchTx ??= this.db.transaction(
      (batch: readonly CompletedJobWrite[]) => {
        const statement = this.statements.get('completeJob')!;
        let changes = 0;
        for (let i = 0; i < batch.length; i++) {
          const u = batch[i];
          const timeline = u.timeline?.length ? pack(u.timeline) : null;
          changes += statement.run('completed', u.completedAt, timeline, u.jobId).changes;
        }
        return changes;
      }
    ));
    this.safeWrite(() => tx(updates) > 0);
  }
}
