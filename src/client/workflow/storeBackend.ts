/**
 * Storage backend abstraction for the Workflow Engine.
 *
 * Keeps SQLite (`WorkflowStore`) synchronous for existing callers and tests while
 * enabling asynchronous PostgreSQL persistence and cross-pod lease coordination.
 */

import { decideAdmission } from './admission';
import { acquireCompensationClaim as acquireLocalCompensationClaim } from './compensationClaim';
import type { WorkflowStore } from './store';
import {
  cancelSqliteExecution,
  getSqliteWorkflowStats,
  probeSqliteStore,
  type StoreCancelOutcome,
} from './storeControls';
import type { WaitExpiryOutcome } from './storeWaitExpiry';
import type {
  Execution,
  ExecutionListOptions,
  ExecutionState,
  ParkOutcome,
  SignalOutcome,
  WorkflowEngineStats,
} from './types';
import type {
  NodeClaimOutcome,
  StoreCompensationClaim,
  StoreParkOptions,
  StoreSleepParkOptions,
  WorkflowStoreBackend,
  WorkflowStoreLike,
} from './storeBackendTypes';

export * from './storeBackendTypes';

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

  saveIdempotent(exec: Execution): { id: string; deduplicated: boolean } {
    return this.store.saveIdempotent(exec);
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
    shouldResume?: (
      workflowName: string,
      currentNodeIndex: number,
      definitionHash?: string
    ) => boolean
  ): SignalOutcome {
    return this.store.recordSignal(id, event, payload, shouldResume);
  }

  restoreSignalWait(id: string, event: string, nodeIndex: number): boolean {
    return this.store.restoreSignalWait(id, event, nodeIndex);
  }

  parkForSignal(id: string, event: string, options?: StoreParkOptions): ParkOutcome {
    return this.store.parkForSignal(id, event, options);
  }

  parkForSleep(id: string, options: StoreSleepParkOptions): boolean {
    return this.store.parkForSleep(id, options);
  }

  cancelExecution(
    id: string,
    reason: string,
    willCompensate: (exec: Execution) => boolean
  ): StoreCancelOutcome {
    return cancelSqliteExecution(this.store.getDatabase(), id, reason, willCompensate);
  }

  getStats(workflowName?: string): WorkflowEngineStats {
    return getSqliteWorkflowStats(this.store.getDatabase(), workflowName);
  }

  ping(): void {
    probeSqliteStore(this.store.getDatabase());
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
