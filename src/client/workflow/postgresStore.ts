/**
 * PostgresWorkflowStore — native Bun.SQL persistence and multi-pod coordination
 * for `bunqueue/workflow` executions.
 */

import { SQL } from 'bun';
import { clock } from './clock';
import { decodePostgresExecution, packNullable, type PostgresExecutionRow } from './postgresCodec';
import {
  resolveWorkflowPostgresOptions,
  type ResolvedWorkflowPostgresOptions,
  type WorkflowPostgresOptions,
} from './postgresConfig';
import { PostgresLeaseCoordinator } from './postgresLeases';
import {
  archivedPostgresExecutionCount,
  archivePostgresExecutions,
  cleanupPostgresExecutions,
} from './postgresMaintenance';
import {
  listActivePostgresExecutions,
  listPostgresExecutions,
  listRecoverablePostgresExecutions,
  updateUnleasedPostgresExecution,
  wakeWaitingPostgresExecution,
} from './postgresQueries';
import { ensureWorkflowPostgresSchema } from './postgresSchema';
import { PostgresSignalCoordinator } from './postgresSignals';
import type {
  ExpiredWaitCandidate,
  NodeClaimOutcome,
  StoreCompensationClaim,
  StoreExpireWaitOptions,
  StoreParkOptions,
  WorkflowStoreBackend,
} from './storeBackend';
import { pack } from './storeCodec';
import { packExecutionMeta } from './storeExecutionCodec';
import type { WaitExpiryOutcome } from './storeWaitExpiry';
import type {
  Execution,
  ExecutionListOptions,
  ExecutionState,
  ParkOutcome,
  SignalOutcome,
} from './types';

export class PostgresWorkflowStore implements WorkflowStoreBackend {
  readonly isAsync = true;
  readonly config: ResolvedWorkflowPostgresOptions;

  private readonly sql: SQL;
  private readonly signals: PostgresSignalCoordinator;
  private readonly leases: PostgresLeaseCoordinator;
  private initPromise: Promise<void> | null = null;
  private closed = false;

  constructor(options: string | WorkflowPostgresOptions) {
    this.config = resolveWorkflowPostgresOptions(options);
    this.sql = new SQL(this.config.url, {
      max: this.config.poolSize,
      connectionTimeout: 10,
      idleTimeout: 30,
      maxLifetime: 3600,
      connection: {
        application_name: `bunqueue:${this.config.ownerId}`.slice(0, 63),
        statement_timeout: this.config.statementTimeoutMs,
        lock_timeout: this.config.lockTimeoutMs,
        idle_in_transaction_session_timeout: this.config.idleTransactionTimeoutMs,
      },
    });
    this.signals = new PostgresSignalCoordinator(this.sql, this.config.namespace);
    this.leases = new PostgresLeaseCoordinator(this.sql, this.config);
  }

  async ensureReady(): Promise<void> {
    if (this.closed) throw new Error('PostgresWorkflowStore is closed');
    if (!this.initPromise) {
      this.initPromise = ensureWorkflowPostgresSchema(this.sql).catch((error) => {
        this.initPromise = null;
        throw error;
      });
    }
    await this.initPromise;
  }

  async save(exec: Execution): Promise<void> {
    if (Object.keys(exec.signals).length > 0) {
      throw new Error(
        'WorkflowStore.save() is for new executions only; it would overwrite delivered signals. Use update().'
      );
    }
    await this.ensureReady();
    await this.sql`
      INSERT INTO bunqueue_workflow_executions (
        namespace, id, workflow_name, state, input, steps, current_node_index,
        resolved_steps, signals, meta, parent_execution_id, created_at, updated_at
      ) VALUES (
        ${this.config.namespace},
        ${exec.id},
        ${exec.workflowName},
        ${exec.state},
        ${pack(exec.input)},
        ${pack(exec.steps)},
        ${exec.currentNodeIndex},
        ${packNullable(exec.resolvedSteps)},
        ${pack(exec.signals)},
        ${packExecutionMeta(exec)},
        ${exec.parentExecutionId ?? null},
        ${exec.createdAt},
        ${exec.updatedAt}
      )
    `;
  }

  async get(id: string): Promise<Execution | null> {
    await this.ensureReady();
    const [row] = await this.sql<PostgresExecutionRow[]>`
      SELECT *
      FROM bunqueue_workflow_executions
      WHERE namespace = ${this.config.namespace} AND id = ${id}
    `;
    return row ? decodePostgresExecution(row) : null;
  }

  async findChild(parentExecutionId: string, workflowName: string): Promise<Execution | null> {
    await this.ensureReady();
    const [row] = await this.sql<PostgresExecutionRow[]>`
      SELECT *
      FROM bunqueue_workflow_executions
      WHERE namespace = ${this.config.namespace}
        AND parent_execution_id = ${parentExecutionId}
        AND workflow_name = ${workflowName}
      ORDER BY created_at ASC, id ASC
      LIMIT 1
    `;
    return row ? decodePostgresExecution(row) : null;
  }

  async remove(id: string): Promise<boolean> {
    await this.ensureReady();
    const deleted = await this.sql<Array<{ id: string }>>`
      DELETE FROM bunqueue_workflow_executions
      WHERE namespace = ${this.config.namespace} AND id = ${id}
      RETURNING id
    `;
    return deleted.length === 1;
  }

  async update(exec: Execution): Promise<void> {
    await this.ensureReady();
    exec.updatedAt = clock().now();
    const clearDeadline = exec.state !== 'waiting';
    await this.sql`
      UPDATE bunqueue_workflow_executions
      SET state = ${exec.state},
          steps = ${pack(exec.steps)},
          current_node_index = ${exec.currentNodeIndex},
          resolved_steps = ${packNullable(exec.resolvedSteps)},
          meta = ${packExecutionMeta(exec)},
          parent_execution_id = ${exec.parentExecutionId ?? null},
          wait_deadline_at = CASE WHEN ${clearDeadline} THEN NULL ELSE wait_deadline_at END,
          updated_at = ${exec.updatedAt}
      WHERE namespace = ${this.config.namespace} AND id = ${exec.id}
    `;
  }

  async updateIfUnleased(
    exec: Execution,
    expectedState: ExecutionState,
    expectedNodeIndex: number
  ): Promise<boolean> {
    await this.ensureReady();
    return await updateUnleasedPostgresExecution(
      this.sql,
      this.config.namespace,
      exec,
      expectedState,
      expectedNodeIndex
    );
  }

  async wakeWaiting(exec: Execution, expectedNodeIndex: number): Promise<boolean> {
    await this.ensureReady();
    return await wakeWaitingPostgresExecution(
      this.sql,
      this.config.namespace,
      exec,
      expectedNodeIndex
    );
  }

  async recordSignal(
    id: string,
    event: string,
    payload: unknown,
    shouldResume?: (workflowName: string, currentNodeIndex: number) => boolean
  ): Promise<SignalOutcome> {
    await this.ensureReady();
    return await this.signals.record(id, event, payload, shouldResume);
  }

  async restoreSignalWait(id: string, event: string, nodeIndex: number): Promise<boolean> {
    await this.ensureReady();
    return await this.signals.restoreWaiting(id, event, nodeIndex);
  }

  async parkForSignal(id: string, event: string, options?: StoreParkOptions): Promise<ParkOutcome> {
    await this.ensureReady();
    return await this.signals.park(id, event, options);
  }

  async expireWait(
    failed: Execution,
    event: string,
    nodeIndex: number,
    options?: StoreExpireWaitOptions
  ): Promise<WaitExpiryOutcome> {
    await this.ensureReady();
    return await this.signals.expireWait(failed, event, nodeIndex, options);
  }

  async list(
    workflowName?: string,
    state?: ExecutionState,
    options: ExecutionListOptions = {}
  ): Promise<Execution[]> {
    await this.ensureReady();
    return await listPostgresExecutions(
      this.sql,
      this.config.namespace,
      workflowName,
      state,
      options
    );
  }

  async listActive(workflowName: string): Promise<Execution[]> {
    await this.ensureReady();
    return await listActivePostgresExecutions(this.sql, this.config.namespace, workflowName);
  }

  async listRecoverable(opts?: { includeOwnedWaits?: boolean }): Promise<Execution[]> {
    await this.ensureReady();
    return await listRecoverablePostgresExecutions(
      this.sql,
      this.config.namespace,
      (id) => this.get(id),
      opts
    );
  }

  async cleanup(maxAgeMs: number, states: string[] = ['completed', 'failed']): Promise<number> {
    await this.ensureReady();
    return await cleanupPostgresExecutions(this.sql, this.config.namespace, maxAgeMs, states);
  }

  async archive(maxAgeMs: number, states: string[] = ['completed', 'failed']): Promise<number> {
    await this.ensureReady();
    return await archivePostgresExecutions(this.sql, this.config.namespace, maxAgeMs, states);
  }

  async getArchivedCount(): Promise<number> {
    await this.ensureReady();
    return await archivedPostgresExecutionCount(this.sql, this.config.namespace);
  }

  async acquireNodeClaim(executionId: string, nodeIndex: number): Promise<NodeClaimOutcome> {
    await this.ensureReady();
    return await this.leases.acquireNodeClaim(executionId, nodeIndex);
  }

  async acquireCompensationClaim(executionId: string): Promise<StoreCompensationClaim> {
    await this.ensureReady();
    return await this.leases.acquireCompensationClaim(executionId);
  }

  async claimExpiredWaits(
    workflowNames: readonly string[],
    recheckDelayMs: number,
    limit: number
  ): Promise<ExpiredWaitCandidate[]> {
    await this.ensureReady();
    return await this.signals.claimExpiredWaits(workflowNames, recheckDelayMs, limit);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.leases.stopAll();
    await this.sql.close({ timeout: 5 });
  }
}
