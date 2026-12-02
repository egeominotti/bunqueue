/**
 * Read/signal access to a PostgreSQL-backed workflow Engine execution store from MCP.
 *
 * Mirrors `WorkflowDb` (SQLite): never creates tables or runs DDL migrations, reuses
 * the Engine's own transactional `PostgresSignalCoordinator` and `listPostgresExecutions`,
 * and opens/closes a bounded connection per call so HTTP per-session MCP servers never
 * leak database pools.
 */

import { SQL } from 'bun';
import {
  decodePostgresExecution,
  type PostgresExecutionRow,
} from '../../client/workflow/postgresCodec';
import {
  resolveWorkflowPostgresOptions,
  type ResolvedWorkflowPostgresOptions,
} from '../../client/workflow/postgresConfig';
import { listPostgresExecutions } from '../../client/workflow/postgresQueries';
import { PostgresSignalCoordinator } from '../../client/workflow/postgresSignals';
import type {
  Execution,
  ExecutionListOptions,
  ExecutionState,
  SignalOutcome,
} from '../../client/workflow/types';
import type { WorkflowInspectionStore } from './workflowDb';

export class PostgresWorkflowDb implements WorkflowInspectionStore {
  readonly config: ResolvedWorkflowPostgresOptions;

  constructor(url: string, namespace?: string) {
    this.config = resolveWorkflowPostgresOptions({ url, ...(namespace ? { namespace } : {}) });
  }

  async get(id: string): Promise<Execution | null> {
    return await this.use(async (sql) => {
      await this.assertTableExists(sql);
      const [row] = await sql<PostgresExecutionRow[]>`
        SELECT *
        FROM bunqueue_workflow_executions
        WHERE namespace = ${this.config.namespace} AND id = ${id}
      `;
      return row ? decodePostgresExecution(row) : null;
    });
  }

  async list(
    workflowName?: string,
    state?: ExecutionState,
    options?: ExecutionListOptions
  ): Promise<Execution[]> {
    return await this.use(async (sql) => {
      await this.assertTableExists(sql);
      return await listPostgresExecutions(sql, this.config.namespace, workflowName, state, options);
    });
  }

  async recordSignal(
    id: string,
    event: string,
    payload: unknown,
    shouldResume?: (
      workflowName: string,
      currentNodeIndex: number,
      definitionHash?: string
    ) => boolean
  ): Promise<SignalOutcome> {
    return await this.use(async (sql) => {
      await this.assertTableExists(sql);
      return await new PostgresSignalCoordinator(sql, this.config.namespace).record(
        id,
        event,
        payload,
        shouldResume
      );
    });
  }

  async restoreSignalWait(id: string, event: string, nodeIndex: number): Promise<boolean> {
    return await this.use(async (sql) => {
      await this.assertTableExists(sql);
      return await new PostgresSignalCoordinator(sql, this.config.namespace).restoreWaiting(
        id,
        event,
        nodeIndex
      );
    });
  }

  private async assertTableExists(sql: SQL): Promise<void> {
    const [row] = await sql<Array<{ exists: boolean }>>`
      SELECT to_regclass('bunqueue_workflow_executions') IS NOT NULL AS exists
    `;
    if (!row?.exists) {
      throw new Error(
        'BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL does not contain a bunqueue workflow schema (missing bunqueue_workflow_executions table); initialize it with the application workflow Engine first'
      );
    }
  }

  private async use<T>(fn: (sql: SQL) => Promise<T>): Promise<T> {
    const sql = new SQL(this.config.url, {
      max: 1,
      connectionTimeout: 10,
      idleTimeout: 10,
      connection: {
        application_name: 'bunqueue:mcp-workflow',
        statement_timeout: this.config.statementTimeoutMs,
        lock_timeout: this.config.lockTimeoutMs,
        idle_in_transaction_session_timeout: this.config.idleTransactionTimeoutMs,
      },
    });
    try {
      return await fn(sql);
    } finally {
      await sql.close({ timeout: 5 });
    }
  }
}
