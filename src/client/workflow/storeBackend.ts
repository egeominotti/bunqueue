/**
 * Storage backend abstraction for the Workflow Engine.
 *
 * Keeps SQLite (`WorkflowStore`) synchronous for existing callers and tests while
 * enabling asynchronous PostgreSQL persistence and cross-pod lease coordination.
 */

import { decideAdmission } from './admission';
import { acquireCompensationClaim as acquireLocalCompensationClaim } from './compensationClaim';
import { isWorkflowExecutionClosed } from './executionFence';
import type { WorkflowStore } from './store';
import type { ParkOptions } from './storeSignals';
import type { WaitExpiryOutcome } from './storeWaitExpiry';
import type {
  Execution,
  ExecutionListOptions,
  ExecutionState,
  ParkOutcome,
  SignalOutcome,
} from './types';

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

export function isWorkflowLeaseLost(error: unknown): boolean {
  return (
    error instanceof WorkflowLeaseLostError ||
    (error instanceof AggregateError && error.errors.some(isWorkflowLeaseLost))
  );
}

/** True when a local force-close or a remote lease takeover requires this driver to stand down. */
export function isWorkflowExecutionInterrupted(error: unknown): boolean {
  return isWorkflowExecutionClosed(error) || isWorkflowLeaseLost(error);
}

export interface StoreParkOptions extends ParkOptions {
  /** Absolute epoch ms deadline when the waitFor gate expires (PostgreSQL sweeper index). */
  waitDeadlineAt?: number | null;
  /** Active node lease token owned by the caller (PostgreSQL fencing). */
  leaseToken?: string;
}

export interface StoreExpireWaitOptions {
  /** Active node lease token owned by the caller (PostgreSQL fencing). */
  leaseToken?: string;
}

export interface NodeExecutionLease {
  readonly token?: string;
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
  update(exec: Execution): StoreResult<void>;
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
  ensureReady(): StoreResult<void>;
  save(exec: Execution): StoreResult<void>;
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
    shouldResume?: (workflowName: string, currentNodeIndex: number) => boolean
  ): StoreResult<SignalOutcome>;
  restoreSignalWait(id: string, event: string, nodeIndex: number): StoreResult<boolean>;
  parkForSignal(id: string, event: string, options?: StoreParkOptions): StoreResult<ParkOutcome>;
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

const EMPTY_IN_FLIGHT: ReadonlySet<string> = new Set();

function isWorkflowStoreBackend(store: WorkflowStoreLike): store is WorkflowStoreBackend {
  return 'isAsync' in store && typeof store.acquireNodeClaim === 'function';
}

/** Wrap a synchronous SQLite `WorkflowStore` without bypassing its prototype methods. */
export class SqliteWorkflowStoreAdapter implements WorkflowStoreBackend {
  readonly isAsync = false;

  constructor(private readonly store: WorkflowStore) {}

  ensureReady(): void {}

  save(exec: Execution): void {
    this.store.save(exec);
  }

  get(id: string): Execution | null {
    return this.store.get(id);
  }

  findChild(parentExecutionId: string, workflowName: string): Execution | null {
    return this.store.findChild(parentExecutionId, workflowName);
  }

  remove(id: string): boolean {
    return this.store.remove(id);
  }

  update(exec: Execution): void {
    this.store.update(exec);
  }

  updateIfUnleased(exec: Execution): boolean {
    this.update(exec);
    return true;
  }

  wakeWaiting(exec: Execution): boolean {
    exec.state = 'running';
    this.update(exec);
    return true;
  }

  recordSignal(
    id: string,
    event: string,
    payload: unknown,
    shouldResume?: (workflowName: string, currentNodeIndex: number) => boolean
  ): SignalOutcome {
    return this.store.recordSignal(id, event, payload, shouldResume);
  }

  restoreSignalWait(id: string, event: string, nodeIndex: number): boolean {
    return this.store.restoreSignalWait(id, event, nodeIndex);
  }

  parkForSignal(id: string, event: string, options?: StoreParkOptions): ParkOutcome {
    return this.store.parkForSignal(id, event, options);
  }

  expireWait(failed: Execution, event: string, nodeIndex: number): WaitExpiryOutcome {
    return this.store.expireWait(failed, event, nodeIndex);
  }

  list(workflowName?: string, state?: ExecutionState, options?: ExecutionListOptions): Execution[] {
    return this.store.list(workflowName, state, options);
  }

  listActive(workflowName: string): Execution[] {
    return this.store.listActive(workflowName);
  }

  listRecoverable(opts?: { includeOwnedWaits?: boolean }): Execution[] {
    return this.store.listRecoverable(opts);
  }

  cleanup(maxAgeMs: number, states?: string[]): number {
    return this.store.cleanup(maxAgeMs, states);
  }

  archive(maxAgeMs: number, states?: string[]): number {
    return this.store.archive(maxAgeMs, states);
  }

  getArchivedCount(): number {
    return this.store.getArchivedCount();
  }

  acquireNodeClaim(executionId: string, nodeIndex: number): NodeClaimOutcome {
    const exec = this.get(executionId);
    const admission = decideAdmission(exec, nodeIndex, EMPTY_IN_FLIGHT);
    if (admission.kind === 'reject' || !exec) {
      return { kind: 'reject', reason: admission.kind === 'reject' ? admission.reason : 'missing' };
    }
    return {
      kind: 'acquired',
      exec,
      lease: {
        update: (value) => this.update(value),
        advanceAndRelease: (value) => this.update(value),
        failAndRelease: (value) => this.update(value),
        release: () => undefined,
      },
    };
  }

  acquireCompensationClaim(executionId: string): StoreCompensationClaim {
    const claim = acquireLocalCompensationClaim(executionId, this.store);
    if (claim.kind === 'claim-lost') return claim;
    return {
      kind: 'acquired',
      update: (value) => this.update(value),
      release: () => claim.release(),
    };
  }

  close(): void {
    this.store.close();
  }
}

export function toWorkflowStoreBackend(store: WorkflowStoreLike): WorkflowStoreBackend {
  return isWorkflowStoreBackend(store) ? store : new SqliteWorkflowStoreAdapter(store);
}
