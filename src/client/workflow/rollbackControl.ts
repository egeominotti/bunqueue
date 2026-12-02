/**
 * Operator actions on a parked unwind.
 *
 * A `compensation-stuck` run is waiting for a human decision, which is why the state
 * is not terminal: the engine has done everything it safely can, and the remaining
 * choice, was the reversal fixed or do we accept a partial rollback, is not one it can
 * make. Both exits are explicit, and both leave the execution record saying exactly
 * what happened.
 */

import type { Execution } from './types';
import type { Workflow } from './workflow';
import type { StoreResult, WorkflowStoreBackend } from './storeBackend';
import type { WorkflowEmitter } from './emitter';
import type { WorkflowResolver } from './compensationChild';
import { abandonCompensation, runCompensation, type UnwindOutcome } from './compensator';

export interface RollbackDeps {
  store: WorkflowStoreBackend;
  emitter: WorkflowEmitter | null;
  workflows: Map<string, Workflow>;
  resolveWorkflow?: WorkflowResolver;
  assertActive: () => void;
}

/**
 * Retry the compensation that parked the run, then carry on with the rest.
 *
 * The retry is asked for with a FLAG rather than by clearing the failed outcome first.
 * Clearing worked, and it cost more than it bought: it wiped the operator's
 * `compensation-failed` record in memory and persisted that wipe BEFORE running
 * anything, so a resume that then met a failing store left a run whose durable row had
 * lost the very diagnostic the operator was acting on, sitting in `compensating` and
 * therefore handed back by `listRecoverable()` at every subsequent startup. Guarding
 * that needed a deep snapshot, a restore path, and a second write which could itself
 * throw and mask the original error.
 *
 * None of that machinery is needed if nothing is destroyed in the first place. The
 * record stays until a real outcome replaces it, and a store that fails simply leaves
 * the parked run exactly as the operator found it.
 */
export async function resumeCompensation(deps: RollbackDeps, executionId: string): Promise<void> {
  await deps.store.ensureReady();
  while (true) {
    deps.assertActive();
    const { exec, wf } = await parked(deps, executionId);

    const outcome: UnwindOutcome = await runCompensation(
      exec,
      wf,
      deps.store,
      deps.emitter,
      deps.workflows,
      {
        retryFailed: true,
        requireParked: true,
        resolveWorkflow: deps.resolveWorkflow,
        assertActive: deps.assertActive,
      }
    );

    if (outcome === 'ran' || outcome === 'already-settled') return;
    if (outcome.sameOwner || outcome.remoteActive) {
      // Nothing was mutated: `runCompensation` returns this before the unwind begins.
      throw new Error(`execution "${executionId}" is already being rolled back by another driver`);
    }

    await outcome.settled;
    deps.assertActive();
    const settled = await deps.store.get(executionId);
    if (
      (settled?.state === 'failed' || settled?.state === 'cancelled') &&
      (settled.rollbackStatus === 'completed' || settled.rollbackStatus === 'not-applicable')
    ) {
      return;
    }
  }
}

/** Accept a partial rollback: the outstanding steps are recorded as skipped. */
export function abandonParkedCompensation(
  deps: RollbackDeps,
  executionId: string
): StoreResult<void> {
  deps.assertActive();
  if (!deps.store.isAsync) {
    const { exec, wf } = validateParked(
      deps,
      executionId,
      deps.store.get(executionId) as Execution | null
    );
    abandonCompensation(exec, wf, deps.store, deps.emitter, deps.assertActive);
    return;
  }
  return abandonParkedCompensationAsync(deps, executionId);
}

async function abandonParkedCompensationAsync(
  deps: RollbackDeps,
  executionId: string
): Promise<void> {
  deps.assertActive();
  await deps.store.ensureReady();
  await parked(deps, executionId);

  const claim = await deps.store.acquireCompensationClaim(executionId);
  if (claim.kind === 'claim-lost') {
    throw new Error(`execution "${executionId}" is already being rolled back by another driver`);
  }
  if (claim.kind === 'not-compensatable') {
    throw new Error(
      `Execution "${executionId}" is "${claim.state}", not a parked unwind ("compensation-stuck")`
    );
  }
  try {
    const { exec, wf } = await parked(deps, executionId);
    await abandonCompensation(exec, wf, deps.store, deps.emitter, deps.assertActive, (value) =>
      claim.update(value, true)
    );
  } finally {
    await claim.release();
  }
}

async function parked(
  deps: RollbackDeps,
  executionId: string
): Promise<{ exec: Execution; wf: Workflow }> {
  deps.assertActive();
  const exec = await deps.store.get(executionId);
  deps.assertActive();
  return validateParked(deps, executionId, exec);
}

function validateParked(
  deps: RollbackDeps,
  executionId: string,
  exec: Execution | null
): { exec: Execution; wf: Workflow } {
  if (!exec) throw new Error(`Execution "${executionId}" not found`);
  if (exec.state !== 'compensation-stuck') {
    throw new Error(
      `Execution "${executionId}" is "${exec.state}", not a parked unwind ("compensation-stuck")`
    );
  }
  const wf = deps.resolveWorkflow?.(exec) ?? deps.workflows.get(exec.workflowName);
  if (!wf) throw new Error(`Workflow "${exec.workflowName}" not registered`);
  return { exec, wf };
}
