/** Workflow event and engine configuration types. */

import type { ConnectionOptions } from '../types';
import type { ExecutionState } from './executionTypes';

/** All workflow event types */
export type WorkflowEventType =
  | 'step:started'
  | 'step:completed'
  | 'step:failed'
  | 'step:retry'
  | 'workflow:started'
  | 'workflow:completed'
  | 'workflow:failed'
  | 'workflow:compensating'
  | 'workflow:waiting'
  | 'signal:received'
  | 'signal:timeout'
  | 'compensation:started'
  | 'compensation:completed'
  | 'compensation:failed'
  | 'compensation:skipped';

/** Base event payload */
export interface WorkflowEvent {
  type: WorkflowEventType;
  executionId: string;
  workflowName: string;
  timestamp: number;
}

/** Step-level event payload */
export interface StepEvent extends WorkflowEvent {
  stepName: string;
  result?: unknown;
  error?: string;
  attempt?: number;
  maxAttempts?: number;
}

/** Workflow lifecycle event payload */
export interface WorkflowLifecycleEvent extends WorkflowEvent {
  state: ExecutionState;
  input?: unknown;
}

/** Signal event payload */
export interface SignalEvent extends WorkflowEvent {
  event: string;
  payload?: unknown;
}

/** Event listener function */
export type WorkflowEventListener = (
  event: WorkflowEvent | StepEvent | WorkflowLifecycleEvent | SignalEvent
) => void;

/** PostgreSQL backend options for Workflow Engine persistence and multi-pod coordination. */
export interface WorkflowPostgresOptions {
  /** PostgreSQL connection URL (postgres:// or postgresql://). */
  url: string;
  /** Logical namespace isolating workflow executions in a shared database (default: 'default'). */
  namespace?: string;
  /** Maximum PostgreSQL pool connections (default: 10). */
  poolSize?: number;
  /** Per-statement timeout in milliseconds (default: 30_000). */
  statementTimeoutMs?: number;
  /** Lock wait timeout in milliseconds (default: 10_000). */
  lockTimeoutMs?: number;
  /** Idle-in-transaction timeout in milliseconds (default: 30_000). */
  idleTransactionTimeoutMs?: number;
  /**
   * Cross-pod lease duration in milliseconds for active node execution and
   * compensation claims (default: 30_000). Automatically renewed while active.
   */
  leaseDurationMs?: number;
  /**
   * Background interval in milliseconds for sweeping expired `waitFor` gates
   * across pods (default: 1_000). Set to `0` to disable background sweeps.
   */
  waitSweepIntervalMs?: number;
}

/** Engine configuration */
export interface EngineOptions {
  embedded?: boolean;
  dataPath?: string;
  /**
   * Use PostgreSQL for workflow execution persistence and multi-pod coordination
   * instead of local SQLite. Accepts a connection URL string or options object.
   * Mutually exclusive with `dataPath`.
   */
  postgres?: string | WorkflowPostgresOptions;
  connection?: ConnectionOptions;
  /** Internal queue name (default: __wf:steps) */
  queueName?: string;
  /** Worker concurrency (default: 5) */
  concurrency?: number;
  /** Global event listener for observability */
  onEvent?: WorkflowEventListener;
}
