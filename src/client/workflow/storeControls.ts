/**
 * SQLite operational controls, stats, and health probe helpers for `WorkflowStore`.
 *
 * Extracted from `store.ts` so the core SQLite store stays concise and under the
 * 300-line source boundary.
 */

import type { Database } from 'bun:sqlite';
import { isLive } from './admission';
import { clock } from './clock';
import { decodeExecution, packExecutionMeta } from './storeExecutionCodec';
import { archivedExecutionCount } from './storeMaintenance';
import type { Execution, ExecutionState, WorkflowEngineStats } from './types';

export interface StoreCancelOutcome {
  readonly found: boolean;
  readonly cancelled: boolean;
  readonly state: ExecutionState;
  readonly willCompensate: boolean;
  readonly exec?: Execution;
}

export function cancelSqliteExecution(
  db: Database,
  id: string,
  reason: string,
  willCompensateFn: (exec: Execution) => boolean
): StoreCancelOutcome {
  const read = db.prepare(`SELECT * FROM workflow_executions WHERE id = ?`);
  const update = db.prepare(
    `UPDATE workflow_executions
     SET state = 'cancelled', meta = ?, needs_rollback = ?, updated_at = ?
     WHERE id = ? AND state IN ('running', 'waiting')`
  );
  const tx = db.transaction((): StoreCancelOutcome => {
    const row = read.get(id) as Record<string, unknown> | null;
    if (!row) return { found: false, cancelled: false, state: 'failed', willCompensate: false };
    const exec = decodeExecution(row);
    if (!isLive(exec.state)) {
      return { found: true, cancelled: false, state: exec.state, willCompensate: false };
    }
    const willCompensate = willCompensateFn(exec);
    exec.state = 'cancelled';
    exec.cancelled = true;
    exec.failureReason = reason;
    exec.rollbackStatus = willCompensate ? undefined : 'not-applicable';
    exec.updatedAt = clock().now();
    const res = update.run(packExecutionMeta(exec), willCompensate ? 1 : 0, exec.updatedAt, id) as {
      changes: number;
    };
    if (res.changes !== 1) {
      const latest = read.get(id) as Record<string, unknown> | null;
      return {
        found: latest !== null,
        cancelled: false,
        state: (latest?.state as ExecutionState | undefined) ?? exec.state,
        willCompensate: false,
      };
    }
    return { found: true, cancelled: true, state: 'cancelled', willCompensate, exec };
  });
  return tx.immediate();
}

export function getSqliteWorkflowStats(db: Database, workflowName?: string): WorkflowEngineStats {
  const rows =
    workflowName !== undefined
      ? db
          .query<{ state: ExecutionState; needs_rollback: number; cnt: number }, [string]>(
            `SELECT state, needs_rollback, COUNT(*) AS cnt
             FROM workflow_executions
             WHERE workflow_name = ?
             GROUP BY state, needs_rollback`
          )
          .all(workflowName)
      : db
          .query<{ state: ExecutionState; needs_rollback: number; cnt: number }, []>(
            `SELECT state, needs_rollback, COUNT(*) AS cnt
             FROM workflow_executions
             GROUP BY state, needs_rollback`
          )
          .all();

  const stats: WorkflowEngineStats = {
    running: 0,
    waiting: 0,
    completed: 0,
    failed: 0,
    cancelled: 0,
    compensating: 0,
    compensationStuck: 0,
    needsRollback: 0,
    archived:
      workflowName !== undefined
        ? (db
            .query<{ cnt: number }, [string]>(
              `SELECT COUNT(*) AS cnt FROM workflow_executions_archive WHERE workflow_name = ?`
            )
            .get(workflowName)?.cnt ?? 0)
        : archivedExecutionCount(db),
    total: 0,
  };

  for (const row of rows) {
    const count = Number(row.cnt);
    stats.total += count;
    if (row.needs_rollback === 1) stats.needsRollback += count;
    switch (row.state) {
      case 'running':
        stats.running += count;
        break;
      case 'waiting':
        stats.waiting += count;
        break;
      case 'completed':
        stats.completed += count;
        break;
      case 'failed':
        stats.failed += count;
        break;
      case 'cancelled':
        stats.cancelled += count;
        break;
      case 'compensating':
        stats.compensating += count;
        break;
      case 'compensation-stuck':
        stats.compensationStuck += count;
        break;
    }
  }
  return stats;
}

export function probeSqliteStore(db: Database): void {
  db.query('SELECT 1').get();
}
