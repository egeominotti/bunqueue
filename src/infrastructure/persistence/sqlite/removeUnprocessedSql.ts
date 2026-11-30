import type { Database } from 'bun:sqlite';
import type { Job, JobId } from '../../../domain/types/job';
import { pack } from '../sqliteSerializer';

export interface RemoveUnprocessedChildrenCommit {
  parentId: JobId;
  deleteIds: readonly JobId[];
  detachChildren: ReadonlyArray<{ id: JobId; data: unknown }>;
  removedChildIds: readonly JobId[];
  parentUpdate: {
    id: JobId;
    childrenIds: readonly JobId[];
    dependsOn: readonly JobId[];
    data: unknown;
    state: 'waiting-children' | 'waiting' | 'prioritized' | 'delayed' | null;
    timeline: Job['timeline'] | null;
  } | null;
}

/**
 * Execute the atomic SQLite transaction for `removeUnprocessedChildren`:
 * deletes unprotected pending children, detaches shared children, clears stale
 * flow_failures entries, and updates parent metadata + optional promotion.
 */
export function runCommitRemoveUnprocessedChildren(
  db: Database,
  deleteJobRows: (id: JobId) => number,
  input: RemoveUnprocessedChildrenCommit
): void {
  const detachStmt = db.prepare('UPDATE jobs SET parent_id = NULL, data = ? WHERE id = ?');
  const deleteFailureStmt = db.prepare(
    'DELETE FROM flow_failures WHERE parent_id = ? AND child_id = ?'
  );
  db.transaction(() => {
    for (const id of input.deleteIds) deleteJobRows(id);
    for (const child of input.detachChildren) detachStmt.run(pack(child.data), child.id);
    for (const childId of input.removedChildIds) deleteFailureStmt.run(input.parentId, childId);
    const p = input.parentUpdate;
    if (p) {
      db.prepare(
        `UPDATE jobs
         SET children_ids = ?, depends_on = ?, data = ?,
             state = COALESCE(?, state), timeline = COALESCE(?, timeline)
         WHERE id = ?`
      ).run(
        p.childrenIds.length > 0 ? pack(p.childrenIds) : null,
        p.dependsOn.length > 0 ? pack(p.dependsOn) : null,
        pack(p.data),
        p.state,
        p.timeline && p.timeline.length > 0 ? pack(p.timeline) : null,
        p.id
      );
    }
  })();
}
