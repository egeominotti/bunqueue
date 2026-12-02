/** Nested-saga compensation. */

import { isLive } from './admission';
import { assertExecutionDefinition } from './definitionGuard';
import type { WorkflowEmitter } from './emitter';
import {
  isWorkflowLeaseLost,
  type LostStoreCompensationClaim,
  type WorkflowStoreBackend,
} from './storeBackend';
import type { Execution, StepRecord } from './types';
import type { Workflow } from './workflow';

export type WorkflowResolver = (
  exec: Pick<Execution, 'workflowName' | 'definitionHash'>
) => Workflow | undefined;

export interface ChildUnwindRequest {
  exec: Execution;
  workflow: Workflow;
  store: WorkflowStoreBackend;
  emitter: WorkflowEmitter | null;
  workflows?: Map<string, Workflow>;
  resolveWorkflow?: WorkflowResolver;
  retryFailed?: boolean;
  assertActive: () => void;
}

export type ChildUnwind = (
  request: ChildUnwindRequest
) => Promise<'ran' | 'already-settled' | LostStoreCompensationClaim>;

export interface UnwindChildRequest {
  parentId?: string;
  record: StepRecord;
  store: WorkflowStoreBackend;
  emitter: WorkflowEmitter | null;
  workflows?: Map<string, Workflow>;
  resolveWorkflow?: WorkflowResolver;
  runChild: ChildUnwind;
  retryFailed?: boolean;
  assertActive: () => void;
}

/** Run the child workflow's own unwind and propagate every uncertain outcome. */
export async function unwindChild(request: UnwindChildRequest): Promise<void> {
  const {
    parentId,
    record,
    store,
    emitter,
    workflows,
    resolveWorkflow,
    runChild,
    retryFailed,
    assertActive,
  } = request;
  assertActive();
  const childId = record.childExecutionId;
  if (!childId) throw new Error('sub-workflow record carries no child execution id');
  if (parentId && childId === parentId) {
    throw new Error(`sub-workflow record references its own execution "${childId}"`);
  }
  if (!workflows && !resolveWorkflow) {
    throw new Error('workflow registry unavailable to unwind a sub-workflow');
  }

  while (true) {
    assertActive();
    const child = await store.get(childId);
    assertActive();
    if (!child) throw new Error(`child execution "${childId}" not found`);
    const childWf = resolveWorkflow?.(child) ?? workflows?.get(child.workflowName);
    if (!childWf) throw new Error(`child workflow "${child.workflowName}" is not registered`);

    if (
      (child.state === 'failed' || child.state === 'cancelled') &&
      child.rollbackStatus === 'stuck'
    ) {
      throw new AbandonedCompensationError(child.workflowName, childId);
    }

    // Forward progress and rollback must never write the same child concurrently.
    if (isLive(child.state)) {
      throw new Error(
        `child "${child.workflowName}" (${childId}) is still ${child.state}; ` +
          'it cannot be rolled back until it stops'
      );
    }

    // A completed child can outlive the deployment that ran it. Only its own
    // definition can dispatch those reversals. Hashless rows use the step journal.
    assertExecutionDefinition(child, childWf);

    if (child.committedAt !== undefined) {
      throw new CommittedChildError(child.workflowName, childId);
    }
    if (
      (child.state === 'failed' || child.state === 'cancelled') &&
      (child.rollbackStatus === 'completed' || child.rollbackStatus === 'not-applicable')
    ) {
      return;
    }

    let outcome: Awaited<ReturnType<ChildUnwind>>;
    try {
      outcome = await runChild({
        exec: child,
        workflow: childWf,
        store,
        emitter,
        workflows,
        resolveWorkflow,
        retryFailed,
        assertActive,
      });
    } catch (err) {
      if (isWorkflowLeaseLost(err)) {
        assertActive();
        continue;
      }
      throw err;
    }
    if (outcome !== 'ran' && outcome !== 'already-settled') {
      await outcome.settled;
      assertActive();
      continue;
    }

    const settledChild = await store.get(childId);
    assertActive();
    if (!settledChild) throw new Error(`child execution "${childId}" disappeared during rollback`);
    if (
      (settledChild.state === 'failed' || settledChild.state === 'cancelled') &&
      settledChild.rollbackStatus === 'stuck'
    ) {
      throw new AbandonedCompensationError(settledChild.workflowName, childId);
    }
    if (settledChild.rollbackStatus === 'stuck') {
      throw new Error(`child "${settledChild.workflowName}" (${childId}) parked mid-rollback`);
    }
    if (
      settledChild.rollbackStatus === 'not-applicable' &&
      settledChild.committedAt !== undefined
    ) {
      throw new CommittedChildError(settledChild.workflowName, childId);
    }
    return;
  }
}

export class AbandonedCompensationError extends Error {
  constructor(workflowName: string, executionId: string) {
    super(
      `child "${workflowName}" (${executionId}) has an explicitly abandoned rollback; ` +
        'it is terminal and cannot be resumed through an ancestor'
    );
    this.name = 'AbandonedCompensationError';
  }
}

export class CommittedChildError extends Error {
  constructor(workflowName: string, executionId: string) {
    super(
      `child "${workflowName}" (${executionId}) is committed past its pivot; ` +
        'nothing was rolled back'
    );
    this.name = 'CommittedChildError';
  }
}
