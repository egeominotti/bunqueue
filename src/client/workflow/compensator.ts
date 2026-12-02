/**
 * Public saga-compensation entry points.
 *
 * A pass is checkpointed per step, halts on an uncertain reversal, and is protected
 * from overlapping drivers (process-local on SQLite, renewed DB lease on PostgreSQL).
 * The execution mechanics live in compensationPass.ts; record selection lives in
 * compensationSupport.ts.
 */

import { isLive } from './admission';
import { unwind } from './compensationPass';
import { AbandonedCompensationError, type WorkflowResolver } from './compensationChild';
import { settle, unwindSet } from './compensationSupport';
import { bindExecutionDefinition } from './definitionGuard';
import type { WorkflowEmitter } from './emitter';
import { assertWorkflowActive } from './executionFence';
import {
  toWorkflowStoreBackend,
  type LostStoreCompensationClaim,
  type StoreResult,
  type WorkflowStoreLike,
} from './storeBackend';
import type { Execution } from './types';
import { owesOutcome } from './unwindPlan';
import type { Workflow } from './workflow';

export { AbandonedCompensationError, CommittedChildError } from './compensationChild';

/** Sentinel thrown when an execution deliberately parks for a signal. */
export class WaitForSignalError extends Error {
  constructor(readonly event: string) {
    super(`Waiting for signal: ${event}`);
  }
}

/**
 * Sentinel wrapping a non-interrupted error thrown during compensation AFTER
 * `expireWait` already durably persisted `failed` and cleared the node lease,
 * so the executor rethrows it without trying to overwrite the already-failed row.
 */
export class WaitExpiryCompensationError extends Error {
  constructor(readonly cause: unknown) {
    super(cause instanceof Error ? cause.message : String(cause));
    this.name = 'WaitExpiryCompensationError';
  }
}

/**
 * Ownership result for a saga compensation pass. On SQLite the claim is process-local;
 * on PostgreSQL it is backed by a renewed database lease across pods.
 */
export type UnwindOutcome = 'ran' | 'already-settled' | LostStoreCompensationClaim;

export interface RunCompensationOptions {
  retryFailed?: boolean;
  /** Require the authoritative row to still be parked (`compensation-stuck`) once claimed. */
  requireParked?: boolean;
  /** Throw if the authoritative row is still executing forward (`running`/`waiting`). */
  rejectLive?: boolean;
  /** Bind missing legacy `definitionHash` under the acquired compensation lease. */
  bindDefinition?: boolean;
  resolveWorkflow?: WorkflowResolver;
  assertActive?: () => void;
}

/** Run compensation handlers in reverse start order for every eligible step. */
export async function runCompensation(
  exec: Execution,
  wf: Workflow,
  store: WorkflowStoreLike,
  emitter: WorkflowEmitter | null,
  workflows?: Map<string, Workflow>,
  opts: RunCompensationOptions = {}
): Promise<UnwindOutcome> {
  const assertActive = opts.assertActive ?? assertWorkflowActive;
  const backend = toWorkflowStoreBackend(store);
  assertActive();
  if (backend.isAsync) {
    await backend.ensureReady();
    assertActive();
  }

  const claimOrPromise = backend.acquireCompensationClaim(exec.id);
  const claim = claimOrPromise instanceof Promise ? await claimOrPromise : claimOrPromise;
  if (claim.kind === 'claim-lost') return claim;
  if (claim.kind === 'not-compensatable') {
    if (opts.requireParked) {
      throw new Error(
        `Execution "${exec.id}" is "${claim.state}", not a parked unwind ("compensation-stuck")`
      );
    }
    if (opts.rejectLive) {
      throw new Error(
        `child "${exec.workflowName}" (${exec.id}) is still ${claim.state}; ` +
          'it cannot be rolled back until it stops'
      );
    }
    return 'already-settled';
  }

  try {
    assertActive();
    // On PostgreSQL, always reload the authoritative row AFTER acquiring the lease
    // so a stale pre-claim snapshot can never re-run settled handlers or reopen an
    // explicitly abandoned rollback.
    const target = backend.isAsync ? await backend.get(exec.id) : exec;
    assertActive();
    if (!target) return 'already-settled';

    // `failed`/`cancelled` + `stuck` is the durable terminal form written by an explicit
    // abandon. No caller, including an ancestor retry, may reopen that decision.
    if (
      (target.state === 'failed' || target.state === 'cancelled') &&
      target.rollbackStatus === 'stuck'
    ) {
      if (opts.requireParked) {
        throw new Error(
          `Execution "${target.id}" is "${target.state}", not a parked unwind ("compensation-stuck")`
        );
      }
      throw new AbandonedCompensationError(target.workflowName, target.id);
    }

    if (
      (target.state === 'failed' || target.state === 'cancelled') &&
      (target.rollbackStatus === 'completed' || target.rollbackStatus === 'not-applicable')
    ) {
      if (target !== exec) Object.assign(exec, target);
      return 'already-settled';
    }

    if (opts.requireParked && target.state !== 'compensation-stuck') {
      throw new Error(
        `Execution "${target.id}" is "${target.state}", not a parked unwind ("compensation-stuck")`
      );
    }

    if (isLive(target.state)) {
      if (opts.rejectLive) {
        throw new Error(
          `child "${target.workflowName}" (${target.id}) is still ${target.state}; ` +
            'it cannot be rolled back until it stops'
        );
      }
      return 'already-settled';
    }

    if (opts.bindDefinition) {
      await bindExecutionDefinition(target, wf, (value) => claim.update(value));
      assertActive();
    }

    const eligible = unwindSet(target, wf);
    if (eligible.length === 0) {
      assertActive();
      target.rollbackStatus = 'not-applicable';
      if (
        target.state !== 'failed' &&
        target.state !== 'cancelled' &&
        target.state !== 'completed'
      ) {
        target.state = target.cancelled ? 'cancelled' : 'failed';
      }
      const writeRes = claim.update(target, true);
      if (writeRes instanceof Promise) await writeRes;
      if (target !== exec) Object.assign(exec, target);
      return 'ran';
    }

    await unwind(
      {
        exec: target,
        wf,
        store: backend,
        updateFn: (value, releaseLease) => claim.update(value, releaseLease),
        leaseSignal: claim.signal,
        emitter,
        eligible,
        workflows,
        ...opts,
        assertActive,
      },
      ({
        exec: childExec,
        workflow,
        store: childStore,
        emitter: childEmitter,
        workflows: wfs,
        resolveWorkflow: childResolve,
        retryFailed,
        assertActive: childAssert,
      }) =>
        runCompensation(childExec, workflow, childStore, childEmitter, wfs, {
          retryFailed,
          rejectLive: true,
          resolveWorkflow: childResolve,
          assertActive: childAssert,
        })
    );
    if (target !== exec) Object.assign(exec, target);
    return 'ran';
  } finally {
    await claim.release();
  }
}

/**
 * Give up on a parked unwind and record an explicit skipped outcome for every
 * remaining eligible step.
 */
export function abandonCompensation(
  exec: Execution,
  wf: Workflow,
  store: WorkflowStoreLike,
  emitter: WorkflowEmitter | null,
  assertActive: () => void = assertWorkflowActive,
  updateFn?: (exec: Execution) => StoreResult<void>
): StoreResult<void> {
  const backend = toWorkflowStoreBackend(store);
  for (const [name, record] of unwindSet(exec, wf)) {
    assertActive();
    if (record.compensation) continue;
    if (!owesOutcome(wf, name, record)) continue;
    const reason = 'unwind abandoned by operator';
    settle(record, 'compensation-skipped', reason);
    emitter?.emitStep('compensation:skipped', exec.id, exec.workflowName, name, { error: reason });
    assertActive();
  }
  assertActive();
  exec.state = exec.cancelled ? 'cancelled' : 'failed';
  exec.rollbackStatus = 'stuck';
  return updateFn ? updateFn(exec) : backend.update(exec);
}
