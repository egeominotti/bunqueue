import type { DlqEntry } from '../../../domain/types/dlq';
import { assertWellFormedJobId, type Job, type JobId } from '../../../domain/types/job';
import type { DependencyCompletionRecord } from '../dependencyCompletionStore';
import { pack, reconstructDlqEntry, rowToJob, unpack } from '../sqliteSerializer';
import type { DbJob } from '../statements';
import type { CompletionWrite, CompletionWriteOutcome } from '../types/sqlite';
import { SqliteFlows } from './flows';
import {
  runCommitRemoveUnprocessedChildren,
  type RemoveUnprocessedChildrenCommit,
} from './removeUnprocessedSql';

/** Direct job/result lookup and payload-free dependency completion records. */
export abstract class SqliteRecords extends SqliteFlows {
  getJob(id: JobId): Job | null {
    const row = this.statements.get('getJob')!.get(id) as DbJob | null;
    return row ? rowToJob(row) : null;
  }

  storeResult(jobId: JobId, result: unknown): void {
    this.safeWrite(() => {
      this.statements.get('insertResult')!.run(jobId, pack(result), Date.now());
    });
  }

  /**
   * Run the statements of a scalar storeResult()/markCompleted() sequence in one
   * transaction: same statements, arguments and order, stopping at the first throw as
   * the scalar loop does, then commit the writes that succeeded, which is exactly what
   * their autocommits kept. Returns `undefined`, with nothing written, when that cannot
   * be reproduced (a job still buffered, an open transaction, a failed BEGIN or COMMIT,
   * or SQLite rolling the transaction back itself): the caller then runs the scalar
   * writes. The caller settles each write through settleCompletionWrite().
   */
  commitCompletionWrites(writes: readonly CompletionWrite[]): CompletionWriteOutcome | undefined {
    try {
      // A closed database throws here although its prepared statements still run.
      if (this.db.inTransaction) return undefined;
    } catch {
      return undefined;
    }
    for (const write of writes) {
      if (this.writeBuffer.hasPending(String(write.jobId))) return undefined;
    }
    try {
      this.db.run('BEGIN');
    } catch {
      return undefined;
    }
    let outcome: CompletionWriteOutcome = null;
    for (let index = 0; index < writes.length; index++) {
      const write = writes[index];
      try {
        if (write.kind === 'result') {
          this.statements.get('insertResult')!.run(write.jobId, pack(write.result), Date.now());
        } else {
          const timeline = write.timeline.length > 0 ? pack(write.timeline) : null;
          this.statements
            .get('completeJob')!
            .run('completed', write.completedAt, timeline, write.jobId);
        }
      } catch (error) {
        outcome = { failedAt: index, error };
        break;
      }
    }
    try {
      if (!this.db.inTransaction) return undefined;
      this.db.run('COMMIT');
    } catch {
      try {
        this.db.run('ROLLBACK');
      } catch {
        // The transaction is already gone.
      }
      return undefined;
    }
    return outcome;
  }

  /** Account one committed write exactly as its scalar safeWrite() call would have. */
  settleCompletionWrite(error: { error: unknown } | null): void {
    this.safeWrite(() => {
      if (error) throw error.error;
    });
  }

  getResult(jobId: JobId): unknown {
    const row = this.statements.get('getResult')!.get(jobId) as { result: Uint8Array } | null;
    return row ? unpack(row.result, null, `getResult:${jobId}`) : null;
  }

  hasResult(jobId: JobId): boolean {
    const row = this.db
      .query<{ job_id: string }, [string]>('SELECT job_id FROM job_results WHERE job_id = ?')
      .get(String(jobId));
    return row !== null;
  }

  hasDlqEntry(jobId: JobId): boolean {
    const row = this.db
      .query<{ job_id: string }, [string]>('SELECT job_id FROM dlq WHERE job_id = ? LIMIT 1')
      .get(String(jobId));
    return row !== null;
  }

  getDlqEntry(jobId: JobId): DlqEntry | null {
    const row = this.db
      .query<{ entry: Uint8Array }, [string]>(
        'SELECT entry FROM dlq WHERE job_id = ? ORDER BY entered_at DESC, id DESC LIMIT 1'
      )
      .get(String(jobId));
    if (!row) return null;
    const entry = unpack<DlqEntry | null>(row.entry, null, `getDlqEntry:${String(jobId)}`);
    return entry?.job ? reconstructDlqEntry(entry) : null;
  }

  loadDlqJobIds(): Set<JobId> {
    const rows = this.db.query<{ job_id: string }, []>('SELECT job_id FROM dlq').all();
    return new Set(rows.map((row) => row.job_id as JobId));
  }

  getJobStateRaw(jobId: JobId): string | null {
    const row = this.db
      .query<{ state: string }, [string]>('SELECT state FROM jobs WHERE id = ?')
      .get(String(jobId));
    return row?.state ?? null;
  }

  loadCompletedJobIds(requested: Iterable<JobId>): Set<JobId> {
    const ids = new Set<JobId>();
    const requestedIds: JobId[] = [];
    for (const id of new Set(requested)) {
      const bufferedState = this.getBufferedJobState(id);
      if (bufferedState === null) requestedIds.push(id);
      else if (bufferedState === 'completed') ids.add(id);
    }
    for (let offset = 0; offset < requestedIds.length; offset += 500) {
      const chunk = requestedIds.slice(offset, offset + 500);
      const placeholders = chunk.map(() => '?').join(',');
      const rows = this.db
        .query<{ id: string }, string[]>(
          `SELECT id FROM jobs WHERE state = 'completed' AND id IN (${placeholders})`
        )
        .all(...chunk);
      for (const row of rows) ids.add(row.id as JobId);
    }
    return ids;
  }

  commitRemovedCompletion(
    job: Pick<Job, 'id' | 'queue'>,
    retentionLimit: number,
    pinned: boolean,
    completedAt: number = Date.now()
  ): void {
    this.safeWrite(() => {
      this.dependencyCompletionStore.commit(
        { jobId: job.id, queue: job.queue, completedAt, pinned },
        retentionLimit
      );
    });
    this.writeBuffer.removePending(job.id);
  }

  commitRemovedCompletionsBatch(
    records: readonly DependencyCompletionRecord[],
    retentionLimit: number
  ): void {
    if (records.length === 0) return;
    this.safeWrite(() => {
      this.dependencyCompletionStore.commitBatch(records, retentionLimit);
    });
    for (let i = 0; i < records.length; i++) this.writeBuffer.removePending(records[i].jobId);
  }

  loadDependencyCompletions(): DependencyCompletionRecord[] {
    return this.dependencyCompletionStore.load();
  }

  unpinDependencyCompletions(
    jobIds: Iterable<JobId>,
    retentionLimit: number
  ): DependencyCompletionRecord[] {
    let records: DependencyCompletionRecord[] = [];
    this.safeWrite(() => {
      records = this.dependencyCompletionStore.unpin(jobIds, retentionLimit);
    });
    return records;
  }

  reconcileDependencyCompletionPins(
    referenced: ReadonlySet<JobId>,
    retentionLimit: number
  ): DependencyCompletionRecord[] {
    let records: DependencyCompletionRecord[] = [];
    this.safeWrite(() => {
      records = this.dependencyCompletionStore.reconcilePins(referenced, retentionLimit);
    });
    return records;
  }

  deleteDependencyCompletion(jobId: JobId): boolean {
    let deleted = false;
    this.safeWrite(() => {
      deleted = this.dependencyCompletionStore.delete(jobId);
    });
    return deleted;
  }

  deleteDependencyCompletionsForQueue(queue: string): JobId[] {
    let deleted: JobId[] = [];
    this.safeWrite(() => {
      deleted = this.dependencyCompletionStore.deleteForQueue(queue);
    });
    return deleted;
  }

  insertJobsBatch(jobs: Job[], durable?: boolean): void {
    for (const job of jobs) assertWellFormedJobId(job.id);
    if (durable) {
      this.safeWrite(() => {
        const transaction = this.db.transaction((batch: Job[]) => {
          for (const job of batch) this.runInsertJobStmt(job);
        });
        transaction(jobs);
      });
      for (const job of jobs) this.writeBuffer.removePending(job.id);
      return;
    }
    this.writeBuffer.addBatch(jobs);
  }

  /** Atomically admit a flow batch and clear any stale flow_failures for reused IDs (P4-3). */
  insertFlowJobsBatch(jobs: Job[]): void {
    for (const job of jobs) assertWellFormedJobId(job.id);
    this.safeWrite(() => {
      const clearFailures = this.statements.get('deleteFlowFailuresForAdmission')!;
      const transaction = this.db.transaction((batch: Job[]) => {
        for (const job of batch) {
          clearFailures.run(job.id, job.id);
          this.runInsertJobStmt(job);
        }
      });
      transaction(jobs);
    });
    for (const job of jobs) this.writeBuffer.removePending(job.id);
  }

  /** Atomically commit removeUnprocessedChildren deletes, detaches, and parent update (P4-5). */
  commitRemoveUnprocessedChildren(input: RemoveUnprocessedChildrenCommit): void {
    for (const id of input.deleteIds) this.flushIfBuffered(id);
    for (const child of input.detachChildren) this.flushIfBuffered(child.id);
    if (input.parentUpdate) {
      if (input.parentUpdate.state) {
        this.writeBuffer.setPendingState(input.parentUpdate.id, input.parentUpdate.state);
      }
      this.flushIfBuffered(input.parentUpdate.id);
    }
    this.safeWrite(() => {
      runCommitRemoveUnprocessedChildren(this.db, (id) => this.runDeleteJobRows(id), input);
    });
    for (const id of input.deleteIds) this.writeBuffer.removePending(id);
  }

  /** Pin completed dependency proofs in SQLite (used by pushBatch forward-dep reconciliation). */
  pinDependencyCompletionsBatch(ids: readonly JobId[]): void {
    if (ids.length === 0) return;
    this.safeWrite(() => {
      const pinStmt = this.statements.get('pinDependencyCompletionForAdmission')!;
      this.db.transaction(() => {
        for (const id of ids) pinStmt.run(id);
      })();
    });
  }
}
