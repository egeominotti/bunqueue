/**
 * WorkflowStore - SQLite persistence for workflow executions
 */

import { Database } from 'bun:sqlite';
import { pack } from './storeCodec';
import { SignalCoordinator, type ParkOptions } from './storeSignals';
import { WaitExpiry, type WaitExpiryOutcome } from './storeWaitExpiry';
import type {
  Execution,
  ExecutionListOptions,
  ExecutionState,
  ParkOutcome,
  SignalOutcome,
} from './types';
import { clock } from './clock';
import {
  decodeExecution,
  executionNeedsRollback,
  packExecutionMeta,
  parentDrivesChild,
} from './storeExecutionCodec';
import { archivedExecutionCount, archiveExecutions, cleanupExecutions } from './storeMaintenance';
import { ExecutionListing } from './storeListing';
import { initSqliteWorkflowSchema } from './storeSchema';

export class WorkflowStore {
  private readonly db: Database;
  private readonly stmts: {
    upsert: ReturnType<Database['prepare']>;
    findByIdempotencyKey: ReturnType<Database['prepare']>;
    get: ReturnType<Database['prepare']>;
    updateState: ReturnType<Database['prepare']>;
    childrenByName: ReturnType<Database['prepare']>;
    listActiveByName: ReturnType<Database['prepare']>;
    listRecoverable: ReturnType<Database['prepare']>;
    remove: ReturnType<Database['prepare']>;
  };
  /** Sole owner of the `signals` column — see storeSignals.ts */
  private readonly signals: SignalCoordinator;
  private readonly waitExpiry: WaitExpiry;
  private readonly listing: ExecutionListing;

  constructor(dbPath?: string) {
    this.db = new Database(dbPath ?? ':memory:', { create: true });
    try {
      initSqliteWorkflowSchema(this.db);

      this.stmts = {
        upsert: this.db.prepare(`
        INSERT INTO workflow_executions
        (id, workflow_name, state, input, steps, current_node_index, resolved_steps, signals,
         created_at, updated_at, meta, needs_rollback, idempotency_key, definition_hash)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `),
        findByIdempotencyKey: this.db.prepare(
          `SELECT id FROM workflow_executions WHERE workflow_name = ? AND idempotency_key = ?`
        ),
        get: this.db.prepare(`SELECT * FROM workflow_executions WHERE id = ?`),
        // NOTE: `signals` is deliberately absent. That column is owned exclusively by
        // recordSignal()/parkForSignal() — see the comment on `update()`.
        updateState: this.db.prepare(`
        UPDATE workflow_executions
        SET state = ?, steps = ?, current_node_index = ?, resolved_steps = ?, updated_at = ?,
            meta = ?, needs_rollback = ?, definition_hash = ?
        WHERE id = ?
      `),
        childrenByName: this.db.prepare(
          `SELECT * FROM workflow_executions WHERE workflow_name = ? ORDER BY created_at ASC, id ASC`
        ),
        listActiveByName: this.db.prepare(
          `SELECT * FROM workflow_executions
         WHERE workflow_name = ?
           AND (state IN ('running', 'waiting', 'compensating', 'compensation-stuck')
                OR (state IN ('failed', 'cancelled') AND needs_rollback = 1))`
        ),
        listRecoverable: this.db.prepare(
          `SELECT * FROM workflow_executions
         WHERE state IN ('running', 'waiting', 'compensating')
            OR (state IN ('failed', 'cancelled') AND needs_rollback = 1)
         ORDER BY updated_at ASC, id ASC`
        ),
        remove: this.db.prepare(`DELETE FROM workflow_executions WHERE id = ?`),
      };

      this.signals = new SignalCoordinator(this.db);
      this.waitExpiry = new WaitExpiry(this.db);
      this.listing = new ExecutionListing(this.db);
    } catch (error) {
      try {
        this.db.close();
      } catch {
        // Ignore close errors while propagating initialization failure
      }
      throw error;
    }
  }

  /**
   * Insert a fresh execution. A plain INSERT exposes id collisions instead of
   * replacing live runs. This is the only signal writer outside SignalCoordinator and
   * is safe because callers pass a new execution with no signals.
   */
  save(exec: Execution): void {
    if (Object.keys(exec.signals).length > 0) {
      throw new Error(
        'WorkflowStore.save() is for new executions only; it would overwrite delivered signals. Use update().'
      );
    }
    this.stmts.upsert.run(
      exec.id,
      exec.workflowName,
      exec.state,
      pack(exec.input),
      pack(exec.steps),
      exec.currentNodeIndex,
      exec.resolvedSteps ? pack(exec.resolvedSteps) : null,
      pack(exec.signals),
      exec.createdAt,
      exec.updatedAt,
      packExecutionMeta(exec),
      executionNeedsRollback(exec) ? 1 : 0,
      exec.idempotencyKey ?? null,
      exec.definitionHash ?? null
    );
  }

  /**
   * Atomically insert an execution carrying `idempotencyKey`, or return the existing
   * execution ID if `(workflowName, idempotencyKey)` was already created.
   */
  saveIdempotent(exec: Execution): { id: string; deduplicated: boolean } {
    if (!exec.idempotencyKey) {
      this.save(exec);
      return { id: exec.id, deduplicated: false };
    }
    const key = exec.idempotencyKey;
    const tx = this.db.transaction((): { id: string; deduplicated: boolean } => {
      const existing = this.stmts.findByIdempotencyKey.get(exec.workflowName, key) as {
        id: string;
      } | null;
      if (existing) return { id: existing.id, deduplicated: true };
      this.save(exec);
      return { id: exec.id, deduplicated: false };
    });
    return tx.immediate();
  }

  get(id: string): Execution | null {
    const row = this.stmts.get.get(id) as Record<string, unknown> | null;
    return row ? decodeExecution(row) : null;
  }

  findChild(parentExecutionId: string, workflowName: string): Execution | null {
    const rows = this.stmts.childrenByName.all(workflowName) as Record<string, unknown>[];
    return (
      rows.map(decodeExecution).find((child) => child.parentExecutionId === parentExecutionId) ??
      null
    );
  }

  /** Remove an execution whose initial queue publication failed. */
  remove(id: string): boolean {
    const result = this.stmts.remove.run(id) as { changes: number };
    return result.changes === 1;
  }

  /**
   * Persist the step-level columns of an execution.
   *
   * Deliberately does NOT write `signals`. Signal payloads are owned exclusively by
   * `recordSignal()`/`parkForSignal()` inside immediate transactions.
   */
  update(exec: Execution): void {
    exec.updatedAt = clock().now();
    this.stmts.updateState.run(
      exec.state,
      pack(exec.steps),
      exec.currentNodeIndex,
      exec.resolvedSteps ? pack(exec.resolvedSteps) : null,
      exec.updatedAt,
      packExecutionMeta(exec),
      executionNeedsRollback(exec) ? 1 : 0,
      exec.definitionHash ?? null,
      exec.id
    );
  }

  /** Record a signal payload and atomically claim the single resume for a parked run. */
  recordSignal(
    id: string,
    event: string,
    payload: unknown,
    shouldResume?: (
      workflowName: string,
      currentNodeIndex: number,
      definitionHash?: string
    ) => boolean
  ): SignalOutcome {
    return this.signals.record(id, event, payload, shouldResume);
  }

  /** Restore the wait claim if publishing its resume job failed. */
  restoreSignalWait(id: string, event: string, nodeIndex: number): boolean {
    return this.signals.restoreWaiting(id, event, nodeIndex);
  }

  /** Park a running execution at a `waitFor`, unless the awaited signal is already present. */
  parkForSignal(id: string, event: string, options?: ParkOptions): ParkOutcome {
    return this.signals.park(id, event, options);
  }

  /** Park a running execution at a durable `.sleep()` / `.sleepUntil()` node. */
  parkForSleep(id: string, options: { nodeIndex: number; steps: Execution['steps'] }): boolean {
    return this.signals.parkSleep(id, options);
  }

  /** Fail a timed-out `waitFor` only while its signal is still absent. */
  expireWait(failed: Execution, event: string, nodeIndex: number): WaitExpiryOutcome {
    return this.waitExpiry.claim(failed, event, nodeIndex);
  }

  list(workflowName?: string, state?: ExecutionState, options?: ExecutionListOptions): Execution[] {
    return this.listing.list(workflowName, state, options);
  }

  /** Runs whose registered definition must remain available and structurally stable. */
  listActive(workflowName: string): Execution[] {
    const rows = this.stmts.listActiveByName.all(workflowName) as Record<string, unknown>[];
    return rows
      .map(decodeExecution)
      .filter(
        (exec) =>
          (exec.state !== 'failed' && exec.state !== 'cancelled') ||
          exec.rollbackStatus === undefined
      );
  }

  /** Root and orphan executions that recovery may drive. */
  listRecoverable({ includeOwnedWaits = false } = {}): Execution[] {
    const rows = this.stmts.listRecoverable.all() as Record<string, unknown>[];
    const all = rows.map(decodeExecution);
    return all.filter((execution) => {
      if (
        (execution.state === 'failed' || execution.state === 'cancelled') &&
        execution.rollbackStatus !== undefined
      ) {
        return false;
      }
      if (!execution.parentExecutionId) return true;
      const parent = this.get(execution.parentExecutionId);
      if (execution.state === 'waiting') return includeOwnedWaits || parent === null;
      return !parentDrivesChild(parent, execution);
    });
  }

  /** Delete executions at least `maxAgeMs` old in terminal states (cutoff inclusive). */
  cleanup(maxAgeMs: number, states: string[] = ['completed', 'failed', 'cancelled']): number {
    return cleanupExecutions(this.db, maxAgeMs, states);
  }

  /** Archive executions at least `maxAgeMs` old to the archive table (cutoff inclusive). */
  archive(maxAgeMs: number, states: string[] = ['completed', 'failed', 'cancelled']): number {
    return archiveExecutions(this.db, maxAgeMs, states);
  }

  /** Get archived execution count */
  getArchivedCount(): number {
    return archivedExecutionCount(this.db);
  }

  /** Expose underlying Database handle for internal SQLite control/stats helpers. */
  getDatabase(): Database {
    return this.db;
  }

  close(): void {
    this.db.close();
  }
}
