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
  | 'workflow:cancelled'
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
   * Background interval in milliseconds for sweeping expired `waitFor` / `sleep` gates
   * across pods (default: 1_000). Set to `0` to disable background wait sweeps.
   */
  waitSweepIntervalMs?: number;
  /**
   * Background interval in milliseconds for automatically recovering orphaned executions
   * with expired leases or interrupted compensations across pods (default: 5_000).
   * Set to `0` to disable automatic orphan recovery sweeps.
   */
  recoverySweepIntervalMs?: number;
  /**
   * Minimum age in milliseconds before an unleased `running` execution is considered
   * orphaned by the background recovery sweeper (default: min(leaseDurationMs, 5_000)).
   */
  orphanGraceMs?: number;
}

/** Optional periodic cleanup/archival schedule for terminal executions. */
export interface WorkflowRetentionOptions {
  /** Maintenance interval in milliseconds (minimum 50). */
  intervalMs: number;
  /** Minimum age in milliseconds before a terminal execution is removed or archived. */
  maxAgeMs: number;
  /** Permanently delete ('cleanup', default) or move to archive table ('archive'). */
  mode?: 'cleanup' | 'archive';
  /** Terminal states eligible for retention (default: ['completed', 'failed', 'cancelled']). */
  states?: ExecutionState[];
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
  /**
   * Start consuming step jobs and running background sweepers immediately in the
   * constructor (default: true). Set to `false` in production/Kubernetes so the
   * worker and sweepers start only when `await engine.ready()` is called after all
   * `engine.register()` calls complete.
   */
  autoStart?: boolean;
  /** Optional periodic background retention (cleanup or archive) of old terminal runs. */
  retention?: WorkflowRetentionOptions;
  /** Global event listener for observability */
  onEvent?: WorkflowEventListener;
}
