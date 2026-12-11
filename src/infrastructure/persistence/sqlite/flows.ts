import type { DlqEntry } from '../../../domain/types/dlq';
import type { FlowFailureMode, FlowFailureRecord } from '../../../domain/types/flow';
import type { Job, JobId } from '../../../domain/types/job';
import type { DurableAdmissionMetadata } from '../types/admission';
import { pack, unpack } from '../sqliteSerializer';
import { encodeJobOptions } from '../jobOptionsBlob';
import { SqliteMutations } from './mutations';

export type FlowLinkWriteMode =
  | { readonly type: 'update' }
  | { readonly type: 'insert' }
  | { readonly type: 'replace'; readonly previousJobId: JobId }
  | { readonly type: 'transfer-active'; readonly previousJobId: JobId };

/** Atomic persistence for parent/child relationships and failure outbox rows. */
export abstract class SqliteFlows extends SqliteMutations {
  updateFlowLink(
    child: Job,
    parent: Job,
    parentState: 'waiting-children' | 'waiting' | 'prioritized' | 'delayed' | 'active',
    completionPins?: readonly JobId[]
  ): void {
    const admission = completionPins?.length ? { completionPins } : undefined;
    this.commitFlowLink(child, parent, parentState, { type: 'update' }, admission);
  }

  commitFlowLink(
    child: Job,
    parent: Job,
    parentState: 'waiting-children' | 'waiting' | 'prioritized' | 'delayed' | 'active',
    mode: FlowLinkWriteMode,
    admission?: DurableAdmissionMetadata
  ): void {
    if (mode.type === 'update' && admission?.retireGenerationId !== undefined) {
      throw new Error('Durable admission metadata requires an inserting flow-link mode');
    }
    this.writeBuffer.setPendingState(parent.id, parentState);
    if (mode.type === 'update') this.flushIfBuffered(child.id);
    if (mode.type === 'replace') this.flushIfBuffered(mode.previousJobId);
    this.flushIfBuffered(parent.id);
    this.safeWrite(() => {
      const transaction = this.db.transaction(() => {
        this.runAdmissionMetadata(admission);
        if (mode.type === 'update') {
          this.db
            .prepare('UPDATE jobs SET parent_id = ?, data = ? WHERE id = ?')
            .run(child.parentId, pack(child.data), child.id);
        } else {
          if (mode.type === 'replace') this.runDeleteJobRows(mode.previousJobId);
          if (mode.type === 'transfer-active') {
            this.runClearActiveDedupKey(mode.previousJobId);
          }
          this.runInsertJobStmt(child);
        }
        const parentUpdate = this.db
          .prepare(
            `UPDATE jobs
             SET children_ids = ?, depends_on = ?, data = ?, state = ?, timeline = ?,
                 extended_options = COALESCE(?, extended_options)
             WHERE id = ?`
          )
          .run(
            parent.childrenIds.length > 0 ? pack(parent.childrenIds) : null,
            parent.dependsOn.length > 0 ? pack(parent.dependsOn) : null,
            pack(parent.data),
            parentState,
            parent.timeline.length > 0 ? pack(parent.timeline) : null,
            parent.manuallyParked === undefined ? null : encodeJobOptions(parent),
            parent.id
          );
        if (parentUpdate.changes !== 1) {
          throw new Error(`Flow parent is no longer persisted: ${String(parent.id)}`);
        }
      });
      transaction();
    });
    if (mode.type === 'replace') this.writeBuffer.removePending(mode.previousJobId);
    if (mode.type !== 'update') this.writeBuffer.removePending(child.id);
    this.finalizeAdmissionMetadata(admission);
  }

  backpatchFlowChild(
    child: Pick<Job, 'id' | 'parentId' | 'data'>,
    previousParentId: JobId | null
  ): void {
    this.flushIfBuffered(child.id);
    this.safeWrite(() => {
      const transaction = this.db.transaction(() => {
        let persisted =
          this.db
            .prepare('UPDATE jobs SET parent_id = ?, data = ? WHERE id = ?')
            .run(child.parentId, pack(child.data), child.id).changes > 0;

        const dlqRows = this.db
          .query<{ id: number; entry: Uint8Array }, [string]>(
            'SELECT id, entry FROM dlq WHERE job_id = ?'
          )
          .all(String(child.id));
        for (const row of dlqRows) {
          const entry = unpack<DlqEntry | null>(
            row.entry,
            null,
            `backpatchFlowChild:${String(child.id)}`
          );
          if (!entry?.job) continue;
          const updated = {
            ...entry,
            job: { ...entry.job, parentId: child.parentId, data: child.data },
          };
          this.db.prepare('UPDATE dlq SET entry = ? WHERE id = ?').run(pack(updated), row.id);
          persisted = true;
        }

        if (!persisted) {
          throw new Error(`Flow child is no longer persisted: ${String(child.id)}`);
        }

        if (previousParentId && child.parentId && previousParentId !== child.parentId) {
          const failure = this.db
            .query<
              { child_queue: string; mode: string; error: string; created_at: number },
              [string, string]
            >(
              `SELECT child_queue, mode, error, created_at
               FROM flow_failures
               WHERE parent_id = ? AND child_id = ?`
            )
            .get(String(previousParentId), String(child.id));
          if (failure) {
            this.db
              .prepare(
                `INSERT INTO flow_failures
                 (parent_id, child_id, child_queue, mode, error, created_at)
                 VALUES (?, ?, ?, ?, ?, ?)
                 ON CONFLICT(parent_id, child_id) DO UPDATE SET
                   child_queue=excluded.child_queue, mode=excluded.mode,
                   error=excluded.error, created_at=excluded.created_at`
              )
              .run(
                child.parentId,
                child.id,
                failure.child_queue,
                failure.mode,
                failure.error,
                failure.created_at
              );
            this.db
              .prepare('DELETE FROM flow_failures WHERE parent_id = ? AND child_id = ?')
              .run(previousParentId, child.id);
          }
        }
      });
      transaction();
    });
  }

  removeFlowLink(
    child: Pick<Job, 'id' | 'parentId' | 'data'>,
    parent: Pick<Job, 'id' | 'childrenIds' | 'dependsOn' | 'data' | 'runAt'>,
    parentState: 'waiting-children' | 'waiting' | 'prioritized'
  ): void {
    this.writeBuffer.setPendingState(parent.id, parentState);
    this.flushIfBuffered(child.id);
    this.flushIfBuffered(parent.id);
    this.safeWrite(() => {
      const transaction = this.db.transaction(() => {
        this.db
          .prepare('UPDATE jobs SET parent_id = ?, data = ? WHERE id = ?')
          .run(child.parentId, pack(child.data), child.id);
        this.db
          .prepare(
            `UPDATE jobs
             SET children_ids = ?, depends_on = ?, data = ?, run_at = ?, state = ?
             WHERE id = ?`
          )
          .run(
            parent.childrenIds.length > 0 ? pack(parent.childrenIds) : null,
            parent.dependsOn.length > 0 ? pack(parent.dependsOn) : null,
            pack(parent.data),
            parent.runAt,
            parentState,
            parent.id
          );
        this.db
          .prepare('DELETE FROM flow_failures WHERE parent_id = ? AND child_id = ?')
          .run(parent.id, child.id);
      });
      transaction();
    });
  }

  saveFlowFailure(record: FlowFailureRecord): void {
    this.safeWrite(() => {
      this.db
        .prepare(
          `INSERT INTO flow_failures
           (parent_id, child_id, child_queue, mode, error, created_at)
           VALUES (?, ?, ?, ?, ?, ?)
           ON CONFLICT(parent_id, child_id) DO UPDATE SET
             child_queue=excluded.child_queue, mode=excluded.mode,
             error=excluded.error, created_at=excluded.created_at`
        )
        .run(
          record.parentId,
          record.childId,
          record.childQueue,
          record.mode,
          record.error,
          record.createdAt
        );
    });
  }

  /** Insert outbox records in one transaction; an existing record is kept as written. */
  insertMissingFlowFailures(records: readonly FlowFailureRecord[]): void {
    if (records.length === 0) return;
    this.safeWrite(() => {
      const insert = this.db.prepare(
        `INSERT INTO flow_failures (parent_id, child_id, child_queue, mode, error, created_at)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(parent_id, child_id) DO NOTHING`
      );
      this.db.transaction(() => {
        for (const r of records) {
          insert.run(r.parentId, r.childId, r.childQueue, r.mode, r.error, r.createdAt);
        }
      })();
    });
  }

  loadFlowFailures(): FlowFailureRecord[] {
    const rows = this.db
      .query<
        {
          parent_id: string;
          child_id: string;
          child_queue: string;
          mode: string;
          error: string;
          created_at: number;
        },
        []
      >('SELECT * FROM flow_failures ORDER BY created_at, parent_id, child_id')
      .all();
    return rows.map((row) => ({
      parentId: row.parent_id as JobId,
      childId: row.child_id as JobId,
      childQueue: row.child_queue,
      mode: row.mode as FlowFailureMode,
      error: row.error,
      createdAt: row.created_at,
    }));
  }

  deleteFlowFailure(parentId: JobId, childId?: JobId): void {
    this.safeWrite(() => {
      // Runs on every single-job completion and failure: `query` compiles it once.
      if (childId) {
        this.db
          .query('DELETE FROM flow_failures WHERE parent_id = ? AND child_id = ?')
          .run(parentId, childId);
      } else {
        this.db.query('DELETE FROM flow_failures WHERE parent_id = ?').run(parentId);
      }
    });
  }

  updateFlowParentResolution(
    job: Pick<Job, 'id' | 'dependsOn' | 'runAt' | 'priority' | 'timeline'>,
    stateOverride?: 'waiting-children' | 'waiting' | 'prioritized' | 'delayed'
  ): void {
    const state =
      stateOverride ??
      (job.dependsOn.length > 0
        ? 'waiting-children'
        : job.runAt > Date.now()
          ? 'delayed'
          : job.priority > 0
            ? 'prioritized'
            : 'waiting');
    this.writeBuffer.setPendingState(job.id, state);
    this.flushIfBuffered(job.id);
    this.safeWrite(() => {
      this.db
        .prepare('UPDATE jobs SET depends_on = ?, run_at = ?, state = ?, timeline = ? WHERE id = ?')
        .run(
          job.dependsOn.length > 0 ? pack(job.dependsOn) : null,
          job.runAt,
          state,
          job.timeline.length > 0 ? pack(job.timeline) : null,
          job.id
        );
    });
  }
}
