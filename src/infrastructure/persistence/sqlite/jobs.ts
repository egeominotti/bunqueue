import type { DlqEntry } from '../../../domain/types/dlq';
import type { FlowFailureRecord } from '../../../domain/types/flow';
import type { Job, JobId } from '../../../domain/types/job';
import { pack, reconstructDlqEntry, unpack } from '../sqliteSerializer';
import { encodeJobOptions } from '../jobOptionsBlob';
import { SqliteJobLifecycle } from './jobLifecycle';

/** DLQ persistence layered on buffered job lifecycle writes. */
export abstract class SqliteJobs extends SqliteJobLifecycle {
  updateJobOptions(job: Job): void {
    this.flushIfBuffered(job.id);
    this.safeWrite(() => {
      this.db
        .query('UPDATE jobs SET extended_options = ? WHERE id = ?')
        .run(encodeJobOptions(job), job.id);
    });
  }
  markFailed(job: Job, error: string | null): void {
    this.flushIfBuffered(job.id);
    this.safeWrite(() => {
      this.statements.get('insertDlq')!.run(job.id, job.queue, pack({ job, error }), Date.now());
    });
  }

  saveDlqEntry(entry: DlqEntry): void {
    this.safeWrite(() => {
      this.statements
        .get('insertDlq')!
        .run(entry.job.id, entry.job.queue, pack(entry), entry.enteredAt);
    });
  }

  commitFailedJob(
    jobId: JobId,
    entry: DlqEntry | null,
    flowFailure: FlowFailureRecord | null
  ): void {
    this.safeWrite(() => {
      const transaction = this.db.transaction(() => {
        if (entry) {
          this.statements
            .get('insertDlq')!
            .run(entry.job.id, entry.job.queue, pack(entry), entry.enteredAt);
        }
        if (flowFailure) {
          this.db
            .query(
              `INSERT INTO flow_failures
               (parent_id, child_id, child_queue, mode, error, created_at)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(parent_id, child_id) DO UPDATE SET
                 child_queue=excluded.child_queue, mode=excluded.mode,
                 error=excluded.error, created_at=excluded.created_at`
            )
            .run(
              flowFailure.parentId,
              flowFailure.childId,
              flowFailure.childQueue,
              flowFailure.mode,
              flowFailure.error,
              flowFailure.createdAt
            );
        }
        this.statements.get('deleteJob')!.run(jobId);
        this.statements.get('deleteJobResult')!.run(jobId);
        this.db.query('DELETE FROM flow_failures WHERE parent_id = ?').run(jobId);
      });
      transaction();
    });
    this.writeBuffer.removePending(jobId);
  }

  deleteDlqEntry(jobId: JobId): void {
    this.safeWrite(() => {
      this.statements.get('deleteDlqEntry')!.run(jobId);
    });
  }

  requeueDlqJob(job: Job): void {
    this.requeueDlqJobs([job]);
  }

  requeueDlqJobs(jobs: readonly Job[]): void {
    if (jobs.length === 0) return;
    this.safeWrite(() => {
      const deleteDlq = this.statements.get('deleteDlqEntry')!;
      const deleteParentFailures = this.db.query('DELETE FROM flow_failures WHERE parent_id = ?');
      const deleteChildFailures = this.db.query(
        "DELETE FROM flow_failures WHERE child_id = ? AND mode IN ('fail', 'remove')"
      );
      const transaction = this.db.transaction((batch: readonly Job[]) => {
        for (const job of batch) {
          deleteDlq.run(job.id);
          deleteParentFailures.run(job.id);
          deleteChildFailures.run(job.id);
          this.runInsertJobStmt(job);
        }
      });
      transaction(jobs);
    });
    for (const job of jobs) this.writeBuffer.removePending(job.id);
  }

  clearDlqQueue(queue: string): void {
    this.safeWrite(() => {
      this.statements.get('clearDlqQueue')!.run(queue);
    });
  }

  purgeDlqEntries(
    queue: string,
    dlqJobIds: readonly JobId[],
    terminalJobIds: readonly JobId[],
    clearQueue: boolean
  ): void {
    this.safeWrite(() => {
      const deleteDlq = this.statements.get('deleteDlqEntryForQueue')!;
      const clearDlq = this.statements.get('clearDlqQueue')!;
      const deleteJob = this.statements.get('deleteJob')!;
      const deleteResult = this.statements.get('deleteJobResult')!;
      const deleteFlowFailures = this.db.query('DELETE FROM flow_failures WHERE parent_id = ?');
      const transaction = this.db.transaction(() => {
        if (clearQueue) clearDlq.run(queue);
        else for (const jobId of dlqJobIds) deleteDlq.run(jobId, queue);
        for (const jobId of terminalJobIds) {
          deleteJob.run(jobId);
          deleteResult.run(jobId);
          deleteFlowFailures.run(jobId);
        }
      });
      transaction();
    });
    for (const jobId of terminalJobIds) this.writeBuffer.removePending(jobId);
  }

  /** Remove only a stale `jobs` row without touching DLQ-owned results or flow failures. */
  deleteStaleJobRow(jobId: JobId): void {
    this.safeWrite(() => this.statements.get('deleteJob')!.run(jobId).changes > 0);
    this.writeBuffer.removePending(jobId);
  }

  loadDlq(): Map<string, DlqEntry[]> {
    interface DbDlqRow {
      job_id: string;
      queue: string;
      entry: Uint8Array;
      entered_at: number;
    }
    const rows = this.statements.get('loadDlq')!.all() as DbDlqRow[];
    const result = new Map<string, DlqEntry[]>();
    for (const row of rows) {
      const entry = unpack<DlqEntry | null>(row.entry, null, `loadDlq:${row.job_id}`);
      if (!entry?.job) continue;
      const reconstructedEntry = reconstructDlqEntry(entry);
      let queueEntries = result.get(row.queue);
      if (!queueEntries) {
        queueEntries = [];
        result.set(row.queue, queueEntries);
      }
      queueEntries.push(reconstructedEntry);
    }
    return result;
  }
}
