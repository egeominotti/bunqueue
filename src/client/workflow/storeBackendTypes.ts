/**
 * Shared backend types, lease contracts, and control-flow interruption errors
 * for the Workflow Engine storage abstraction.
 */

import { isWorkflowExecutionClosed } from './executionFence';
import { isTransientWorkflowPgError } from './postgresConfig';
import type { WorkflowStore } from './store';
import type { StoreCancelOutcome } from './storeControls';
import type { ParkOptions } from './storeSignals';
import type { WaitExpiryOutcome } from './storeWaitExpiry';
import type {
  Execution,
  ExecutionListOptions,
  ExecutionState,
  ParkOutcome,
  SignalOutcome,
  WorkflowEngineStats,
} from './types';

export type { StoreCancelOutcome } from './storeControls';

export type StoreResult<T> = T | Promise<T>;

/** Execution persistence callback accepted by sync/async runners and existing test stubs. */
export type ExecutionUpdateFn = (exec: Execution) => unknown;

/** Internal control-flow signal raised when another pod legitimately took over a lease. */
export class WorkflowLeaseLostError extends Error {
  constructor(executionId: string) {
    super(`Workflow execution lease lost for "${executionId}"`);
    this.name = 'WorkflowLeaseLostError';
  }
}

/** Internal control-flow signal raised when a local execution is cancelled mid-step. */
export class WorkflowExecutionCancelledError extends Error {
  constructor(executionId: string, reason?: string) {
    super(reason ?? `Workflow execution "${executionId}" cancelled`);
    this.name = 'WorkflowExecutionCancelledError';
  }
}

/** Internal control-flow signal raised when an internal store/lease call hits a transient PG failure. */
export class WorkflowStoreTransientError extends Error {
  readonly operation: string;
  override readonly cause: unknown;

  constructor(operation: string, cause: unknown) {
    const detail = cause instanceof Error ? cause.message : String(cause);
    super(`Transient workflow store error during "${operation}": ${detail}`, { cause });
    this.name = 'WorkflowStoreTransientError';
    this.operation = operation;
    this.cause = cause;
  }
}

export function isWorkflowLeaseLost(error: unknown): boolean {
  return (
    error instanceof WorkflowLeaseLostError ||
    (error instanceof AggregateError && error.errors.some(isWorkflowLeaseLost))
  );
}

export function isWorkflowExecutionCancelled(error: unknown): boolean {
  return (
    error instanceof WorkflowExecutionCancelledError ||
    (error instanceof AggregateError && error.errors.some(isWorkflowExecutionCancelled))
  );
}

/** True when a local force-close, cancel, or remote lease takeover requires standing down. */
export function isWorkflowExecutionInterrupted(error: unknown): boolean {
  return (
    isWorkflowExecutionClosed(error) ||
    isWorkflowLeaseLost(error) ||
    isWorkflowExecutionCancelled(error)
  );
}

export function isWorkflowStoreTransientError(error: unknown): boolean {
  return (
    error instanceof WorkflowStoreTransientError ||
    (error instanceof AggregateError && error.errors.some(isWorkflowStoreTransientError))
  );
}

const TRANSIENT_ENQUEUE_ERROR_RE =
  /^(Internal server error|Storage unavailable|Connection closed|Connection lost|Connection timeout|Connection error:|Failed to connect|Not connected|Command timeout|Request timeout|Socket closed)/i;

/** True when a workflow step enqueue failure is a transient broker/network outage rather than a permanent error. */
export function isTransientWorkflowEnqueueError(error: unknown): boolean {
  if (isTransientWorkflowPgError(error)) return true;
  if (!(error instanceof Error)) return false;
  return TRANSIENT_ENQUEUE_ERROR_RE.test(error.message);
}

/** Execute a workflow step enqueue, classifying recognized transient broker/network failures. */
export async function runWorkflowEnqueueOp<T>(operation: string, fn: () => Promise<T>): Promise<T> {
  try {
    return await fn();
  } catch (error) {
    if (
      !isWorkflowExecutionInterrupted(error) &&
      !isWorkflowStoreTransientError(error) &&
      isTransientWorkflowEnqueueError(error)
    ) {
      throw new WorkflowStoreTransientError(operation, error);
    }
    throw error;
  }
}

function rethrowTransientStoreError(operation: string, error: unknown): never {
  if (
    !isWorkflowExecutionInterrupted(error) &&
    !isWorkflowStoreTransientError(error) &&
    isTransientWorkflowPgError(error)
  ) {
    throw new WorkflowStoreTransientError(operation, error);
  }
  throw error;
}

/** Execute one internal store/lease operation, classifying transient PostgreSQL failures. */
export function runWorkflowStoreOp<T>(operation: string, fn: () => StoreResult<T>): StoreResult<T> {
  try {
    const result = fn();
    if (result instanceof Promise) {
      return result.catch((error) => rethrowTransientStoreError(operation, error));
    }
    return result;
  } catch (error) {
    rethrowTransientStoreError(operation, error);
  }
}

export interface StoreParkOptions extends ParkOptions {
  /** Absolute epoch ms deadline when the waitFor gate expires (PostgreSQL sweeper index). */
  waitDeadlineAt?: number | null;
  /** Active node lease token owned by the caller (PostgreSQL fencing). */
  leaseToken?: string;
}

export interface StoreSleepParkOptions {
  nodeIndex: number;
  steps: Execution['steps'];
  waitDeadlineAt?: number | null;
  leaseToken?: string;
}

export interface StoreExpireWaitOptions {
  /** Active node lease token owned by the caller (PostgreSQL fencing). */
  leaseToken?: string;
}

export interface NodeExecutionLease {
  readonly token?: string;
  /** Aborted immediately if this pod loses lease ownership (e.g. renewal failure or remote cancel). */
  readonly signal?: AbortSignal;
  update(exec: Execution): StoreResult<void>;
  advanceAndRelease(exec: Execution): StoreResult<void>;
  failAndRelease(exec: Execution): StoreResult<void>;
  markReleased?(): void;
  release(): StoreResult<void>;
}

export type NodeClaimOutcome =
  | { readonly kind: 'acquired'; readonly exec: Execution; readonly lease: NodeExecutionLease }
  | {
      readonly kind: 'reject';
      readonly reason: 'missing' | 'not-live' | 'stale-cursor' | 'already-in-flight';
    };

export interface AcquiredStoreCompensationClaim {
  readonly kind: 'acquired';
  /** Aborted immediately if this pod loses its compensation lease (takeover or network blackhole). */
  readonly signal?: AbortSignal;
  update(exec: Execution, releaseLease?: boolean): StoreResult<void>;
  release(): StoreResult<void>;
}

export interface LostStoreCompensationClaim {
  readonly kind: 'claim-lost';
  readonly sameOwner: boolean;
  /** True when another live remote pod currently holds an active compensation lease. */
  readonly remoteActive?: boolean;
  readonly settled: Promise<void>;
}

export interface NotCompensatableClaim {
  readonly kind: 'not-compensatable';
  readonly state: ExecutionState;
}

export type StoreCompensationClaim =
  AcquiredStoreCompensationClaim | LostStoreCompensationClaim | NotCompensatableClaim;

export interface ExpiredWaitCandidate {
  readonly executionId: string;
  readonly workflowName: string;
  readonly nodeIndex: number;
}

export interface WorkflowStoreBackend {
  readonly isAsync: boolean;
  /** Optional authoritative store clock in epoch ms (PostgreSQL `clock_timestamp()`). */
  now?(): StoreResult<number>;
  ensureReady(): StoreResult<void>;
  save(exec: Execution): StoreResult<void>;
  saveIdempotent(exec: Execution): StoreResult<{ id: string; deduplicated: boolean }>;
  get(id: string): StoreResult<Execution | null>;
  findChild(parentExecutionId: string, workflowName: string): StoreResult<Execution | null>;
  remove(id: string): StoreResult<boolean>;
  update(exec: Execution): StoreResult<void>;
  updateIfUnleased(
    exec: Execution,
    expectedState: ExecutionState,
    expectedNodeIndex: number
  ): StoreResult<boolean>;
  wakeWaiting(exec: Execution, expectedNodeIndex: number): StoreResult<boolean>;
  recordSignal(
    id: string,
    event: string,
    payload: unknown,
    shouldResume?: (
      workflowName: string,
      currentNodeIndex: number,
      definitionHash?: string
    ) => boolean
  ): StoreResult<SignalOutcome>;
  restoreSignalWait(id: string, event: string, nodeIndex: number): StoreResult<boolean>;
  parkForSignal(id: string, event: string, options?: StoreParkOptions): StoreResult<ParkOutcome>;
  parkForSleep(id: string, options: StoreSleepParkOptions): StoreResult<boolean>;
  cancelExecution(
    id: string,
    reason: string,
    willCompensate: (exec: Execution) => boolean
  ): StoreResult<StoreCancelOutcome>;
  getStats(workflowName?: string): StoreResult<WorkflowEngineStats>;
  ping(): StoreResult<void>;
  expireWait(
    failed: Execution,
    event: string,
    nodeIndex: number,
    options?: StoreExpireWaitOptions
  ): StoreResult<WaitExpiryOutcome>;
  list(
    workflowName?: string,
    state?: ExecutionState,
    options?: ExecutionListOptions
  ): StoreResult<Execution[]>;
  listActive(workflowName: string): StoreResult<Execution[]>;
  listRecoverable(opts?: { includeOwnedWaits?: boolean }): StoreResult<Execution[]>;
  cleanup(maxAgeMs: number, states?: string[]): StoreResult<number>;
  archive(maxAgeMs: number, states?: string[]): StoreResult<number>;
  getArchivedCount(): StoreResult<number>;
  acquireNodeClaim(executionId: string, nodeIndex: number): StoreResult<NodeClaimOutcome>;
  acquireCompensationClaim(executionId: string): StoreResult<StoreCompensationClaim>;
  claimExpiredWaits?(
    workflowNames: readonly string[],
    recheckDelayMs: number,
    limit: number
  ): Promise<ExpiredWaitCandidate[]>;
  close(): StoreResult<void>;
}

export type WorkflowStoreLike = WorkflowStore | WorkflowStoreBackend;
