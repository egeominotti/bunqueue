/**
 * PostgresWorkflowStore — native Bun.SQL persistence and multi-pod coordination
 * for `bunqueue/workflow` executions.
 */

import { SQL } from 'bun';
import { workflowPgNow } from './postgresClock';
import {
  resolveWorkflowPostgresOptions,
  runWorkflowPgFailoverRetry,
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
  cancelPostgresExecution,
  getPostgresWorkflowStats,
  pingPostgresWorkflowStore,
  saveIdempotentPostgresExecution,
  savePostgresExecution,
  updatePostgresExecution,
} from './postgresMutations';
import {
  claimExpiredPostgresWaits,
  claimOrphanedRunningPostgresExecutions,
  listOrphanedCompensationPostgresExecutions,
} from './postgresOrphanQueries';
import {
  findPostgresChildExecution,
  getPostgresExecution,
  listActivePostgresExecutions,
  listPostgresExecutions,
  listRecoverablePostgresExecutions,
  removePostgresExecution,
  updateUnleasedPostgresExecution,
  wakeWaitingPostgresExecution,
} from './postgresQueries';
import { ensureWorkflowPostgresSchema } from './postgresSchema';
import { PostgresSignalCoordinator } from './postgresSignals';
import type {
  ExpiredWaitCandidate,
  NodeClaimOutcome,
  StoreCancelOutcome,
  StoreCompensationClaim,
  StoreExpireWaitOptions,
  StoreParkOptions,
  StoreSleepParkOptions,
  WorkflowStoreBackend,
} from './storeBackend';
import type { WaitExpiryOutcome } from './storeWaitExpiry';
import type {
  Execution,
  ExecutionListOptions,
  ExecutionState,
  ParkOutcome,
  SignalOutcome,
  WorkflowEngineStats,
} from './types';

const DEFAULT_RETENTION_STATES = ['completed', 'failed', 'cancelled'];

export class PostgresWorkflowStore implements WorkflowStoreBackend {
  readonly isAsync = true;
  readonly config: ResolvedWorkflowPostgresOptions;

  private readonly sql: SQL;
  private readonly signals: PostgresSignalCoordinator;
  private readonly leases: PostgresLeaseCoordinator;
  private ready = false;
  private initPromise: Promise<void> | null = null;
  private closed = false;

  constructor(options: string | WorkflowPostgresOptions) {
    this.config = resolveWorkflowPostgresOptions(options);
    this.sql = new SQL(this.config.url, {
      max: this.config.poolSize,
      connectionTimeout: 5,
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

  async ensureReady(retryFailover = true): Promise<void> {
    if (this.closed) throw new Error('PostgresWorkflowStore is closed');
    if (this.ready) return;
    if (!retryFailover) {
      await ensureWorkflowPostgresSchema(this.sql);
      this.ready = true;
      return;
    }
    if (!this.initPromise) {
      this.initPromise = runWorkflowPgFailoverRetry(
        () => ensureWorkflowPostgresSchema(this.sql),
        () => this.closed
      )
        .then(() => {
          this.ready = true;
        })
        .catch((error) => {
          this.initPromise = null;
          throw error;
        });
    }
    await this.initPromise;
  }

  private async run<T>(fn: (sql: SQL, ns: string) => Promise<T>): Promise<T> {
    await this.ensureReady(true);
    return await runWorkflowPgFailoverRetry(
      () => fn(this.sql, this.config.namespace),
      () => this.closed
    );
  }

  now(): Promise<number> {
    return this.run((sql) => workflowPgNow(sql));
  }
  save(exec: Execution): Promise<void> {
    return this.run((sql, ns) => savePostgresExecution(sql, ns, exec));
  }
  saveIdempotent(exec: Execution): Promise<{ id: string; deduplicated: boolean }> {
    return this.run((sql, ns) => saveIdempotentPostgresExecution(sql, ns, exec));
  }
  get(id: string): Promise<Execution | null> {
    return this.run((sql, ns) => getPostgresExecution(sql, ns, id));
  }
  findChild(parentExecutionId: string, workflowName: string): Promise<Execution | null> {
    return this.run((sql, ns) =>
      findPostgresChildExecution(sql, ns, parentExecutionId, workflowName)
    );
  }
  remove(id: string): Promise<boolean> {
    return this.run((sql, ns) => removePostgresExecution(sql, ns, id));
  }
  update(exec: Execution): Promise<void> {
    return this.run((sql, ns) => updatePostgresExecution(sql, ns, exec));
  }

  updateIfUnleased(
    exec: Execution,
    expectedState: ExecutionState,
    expectedNodeIndex: number
  ): Promise<boolean> {
    return this.run((sql, ns) =>
      updateUnleasedPostgresExecution(sql, ns, exec, expectedState, expectedNodeIndex)
    );
  }

  wakeWaiting(exec: Execution, expectedNodeIndex: number): Promise<boolean> {
    return this.run((sql, ns) => wakeWaitingPostgresExecution(sql, ns, exec, expectedNodeIndex));
  }
  recordSignal(
    id: string,
    event: string,
    payload: unknown,
    shouldResume?: (
      workflowName: string,
      currentNodeIndex: number,
      definitionHash?: string
    ) => boolean
  ): Promise<SignalOutcome> {
    return this.run(() => this.signals.record(id, event, payload, shouldResume));
  }
  restoreSignalWait(id: string, event: string, nodeIndex: number): Promise<boolean> {
    return this.run(() => this.signals.restoreWaiting(id, event, nodeIndex));
  }
  parkForSignal(id: string, event: string, options?: StoreParkOptions): Promise<ParkOutcome> {
    return this.run(() => this.signals.park(id, event, options));
  }
  parkForSleep(id: string, options: StoreSleepParkOptions): Promise<boolean> {
    return this.run(() => this.signals.parkSleep(id, options));
  }
  cancelExecution(
    id: string,
    reason: string,
    willCompensate: (exec: Execution) => boolean
  ): Promise<StoreCancelOutcome> {
    return this.run((sql, ns) => cancelPostgresExecution(sql, ns, id, reason, willCompensate));
  }
  getStats(workflowName?: string): Promise<WorkflowEngineStats> {
    return this.run((sql, ns) => getPostgresWorkflowStats(sql, ns, workflowName));
  }
  async ping(): Promise<void> {
    await this.ensureReady(false);
    await pingPostgresWorkflowStore(this.sql);
  }
  expireWait(
    failed: Execution,
    event: string,
    nodeIndex: number,
    options?: StoreExpireWaitOptions
  ): Promise<WaitExpiryOutcome> {
    return this.run(() => this.signals.expireWait(failed, event, nodeIndex, options));
  }
  list(
    workflowName?: string,
    state?: ExecutionState,
    options: ExecutionListOptions = {}
  ): Promise<Execution[]> {
    return this.run((sql, ns) => listPostgresExecutions(sql, ns, workflowName, state, options));
  }
  listActive(workflowName: string): Promise<Execution[]> {
    return this.run((sql, ns) => listActivePostgresExecutions(sql, ns, workflowName));
  }
  listRecoverable(opts?: { includeOwnedWaits?: boolean }): Promise<Execution[]> {
    return this.run((sql, ns) =>
      listRecoverablePostgresExecutions(sql, ns, (id) => getPostgresExecution(sql, ns, id), opts)
    );
  }
  async cleanup(maxAgeMs: number, states: string[] = DEFAULT_RETENTION_STATES): Promise<number> {
    await this.ensureReady(true);
    return await cleanupPostgresExecutions(
      this.sql,
      this.config.namespace,
      maxAgeMs,
      states,
      () => this.closed
    );
  }
  async archive(maxAgeMs: number, states: string[] = DEFAULT_RETENTION_STATES): Promise<number> {
    await this.ensureReady(true);
    return await archivePostgresExecutions(
      this.sql,
      this.config.namespace,
      maxAgeMs,
      states,
      () => this.closed
    );
  }
  getArchivedCount(): Promise<number> {
    return this.run((sql, ns) => archivedPostgresExecutionCount(sql, ns));
  }
  acquireNodeClaim(executionId: string, nodeIndex: number): Promise<NodeClaimOutcome> {
    return this.run(() => this.leases.acquireNodeClaim(executionId, nodeIndex));
  }
  acquireCompensationClaim(executionId: string): Promise<StoreCompensationClaim> {
    return this.run(() => this.leases.acquireCompensationClaim(executionId));
  }

  claimExpiredWaits(
    workflowNames: readonly string[],
    recheckDelayMs: number,
    limit: number
  ): Promise<ExpiredWaitCandidate[]> {
    return this.run((sql, ns) =>
      claimExpiredPostgresWaits(sql, ns, workflowNames, recheckDelayMs, limit)
    );
  }

  claimOrphanedRunning(
    workflowNames: readonly string[],
    orphanGraceMs: number,
    limit: number
  ): Promise<ExpiredWaitCandidate[]> {
    return this.run((sql, ns) =>
      claimOrphanedRunningPostgresExecutions(sql, ns, workflowNames, orphanGraceMs, limit)
    );
  }

  listOrphanedCompensations(
    workflowNames: readonly string[],
    orphanGraceMs: number,
    limit: number
  ): Promise<Execution[]> {
    return this.run((sql, ns) =>
      listOrphanedCompensationPostgresExecutions(
        sql,
        ns,
        workflowNames,
        orphanGraceMs,
        limit,
        (id) => getPostgresExecution(sql, ns, id)
      )
    );
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.leases.stopAll();
    await this.sql.close({ timeout: 5 });
  }
}
