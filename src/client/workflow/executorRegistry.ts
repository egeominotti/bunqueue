/** Workflow registration validation and active-definition conflict verification. */

import { WorkflowDefinitionMismatchError } from './definitionGuard';
import type { WorkflowStoreBackend } from './storeBackend';
import type { Execution } from './types';
import { assertNoDuplicateWaitFor, assertNoIndexCollision, type Workflow } from './workflow';

function assertNoActiveConflict(
  workflowName: string,
  definitionHash: string,
  active: Execution[]
): void {
  const conflict = active.find(
    (exec) =>
      exec.state !== 'compensation-stuck' &&
      exec.definitionHash !== undefined &&
      exec.definitionHash !== definitionHash
  );
  if (conflict) throw new WorkflowDefinitionMismatchError(conflict.id, workflowName);
}

/** Validate and register a workflow definition; sync stores verify conflicts immediately. */
export function registerWorkflowDefinition(
  workflow: Workflow,
  workflows: Map<string, Workflow>,
  verifiedWorkflows: Set<string>,
  store: WorkflowStoreBackend
): void {
  if (workflows.has(workflow.name)) {
    throw new Error(`Workflow "${workflow.name}" is already registered`);
  }
  if (workflow.nodes.length === 0) {
    throw new Error(`Workflow "${workflow.name}" has no steps`);
  }
  const names = workflow.getStepNames();
  const dupes = names.filter((n, i) => names.indexOf(n) !== i);
  if (dupes.length > 0) {
    throw new Error(`Duplicate step names in "${workflow.name}": ${dupes.join(', ')}`);
  }
  assertNoIndexCollision(workflow);
  assertNoDuplicateWaitFor(workflow);
  const definitionHash = workflow.seal();
  if (!store.isAsync) {
    assertNoActiveConflict(
      workflow.name,
      definitionHash,
      store.listActive(workflow.name) as Execution[]
    );
    verifiedWorkflows.add(workflow.name);
  }
  workflows.set(workflow.name, workflow);
}

/** Verify an async store has no live executions bound to a different workflow definition. */
export async function verifyWorkflowDefinition(
  workflowName: string,
  workflows: ReadonlyMap<string, Workflow>,
  verifiedWorkflows: Set<string>,
  store: WorkflowStoreBackend
): Promise<void> {
  if (verifiedWorkflows.has(workflowName)) return;
  const wf = workflows.get(workflowName);
  if (!wf) return;
  const active = await store.listActive(workflowName);
  assertNoActiveConflict(workflowName, wf.seal(), active);
  verifiedWorkflows.add(workflowName);
}
