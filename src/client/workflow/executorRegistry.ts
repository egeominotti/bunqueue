/**
 * Workflow registration, multi-version rolling-deploy routing, and active-definition
 * conflict verification.
 */

import { WorkflowDefinitionMismatchError } from './definitionGuard';
import type { WorkflowStoreBackend } from './storeBackend';
import type { Execution, RegisterOptions } from './types';
import { assertNoDuplicateWaitFor, assertNoIndexCollision, type Workflow } from './workflow';

function validateWorkflowStructure(workflow: Workflow): string {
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
  return workflow.seal();
}

function assertNoActiveConflict(
  workflowName: string,
  allowedHashes: ReadonlySet<string>,
  active: Execution[]
): void {
  const conflict = active.find(
    (exec) =>
      exec.state !== 'compensation-stuck' &&
      exec.definitionHash !== undefined &&
      !allowedHashes.has(exec.definitionHash)
  );
  if (conflict) throw new WorkflowDefinitionMismatchError(conflict.id, workflowName);
}

/**
 * Multi-version workflow registry:
 * - One primary definition per workflow name handles new `engine.start()` calls;
 * - Optional `{ legacy: true }` definitions are keyed by `definitionHash` so in-flight
 *   executions from previous revisions finish and compensate cleanly during rolling deploys.
 */
export class WorkflowRegistry {
  readonly primary = new Map<string, Workflow>();
  private readonly versions = new Map<string, Map<string, Workflow>>();
  private readonly verified = new Set<string>();

  register(workflow: Workflow, store: WorkflowStoreBackend, options: RegisterOptions = {}): void {
    const hash = validateWorkflowStructure(workflow);
    const isLegacy = options.legacy === true;

    let byHash = this.versions.get(workflow.name);
    if (!isLegacy && this.primary.has(workflow.name)) {
      throw new Error(`Workflow "${workflow.name}" is already registered`);
    }
    if (isLegacy && byHash?.has(hash)) {
      throw new Error(
        `Workflow "${workflow.name}" revision "${workflow.revision}" is already registered`
      );
    }

    const candidateHashes = new Set<string>(byHash?.keys() ?? []);
    candidateHashes.add(hash);

    if (!store.isAsync && !isLegacy) {
      assertNoActiveConflict(
        workflow.name,
        candidateHashes,
        store.listActive(workflow.name) as Execution[]
      );
      this.verified.add(workflow.name);
    } else if (store.isAsync) {
      this.verified.delete(workflow.name);
    }

    if (!byHash) {
      byHash = new Map();
      this.versions.set(workflow.name, byHash);
    }
    byHash.set(hash, workflow);
    if (!isLegacy) {
      this.primary.set(workflow.name, workflow);
    }
  }

  async verify(workflowName: string, store: WorkflowStoreBackend): Promise<void> {
    if (this.verified.has(workflowName)) return;
    const byHash = this.versions.get(workflowName);
    if (!byHash || byHash.size === 0) return;
    const active = await store.listActive(workflowName);
    assertNoActiveConflict(workflowName, new Set(byHash.keys()), active);
    this.verified.add(workflowName);
  }

  async verifyAll(store: WorkflowStoreBackend, assertActive: () => void): Promise<void> {
    for (const name of this.versions.keys()) {
      await this.verify(name, store);
      assertActive();
    }
  }

  getPrimary(workflowName: string): Workflow | undefined {
    return this.primary.get(workflowName);
  }

  /**
   * Resolve the exact workflow definition for an existing execution: matches its persisted
   * `definitionHash` across all registered primary + legacy versions, falling back to
   * the primary definition for hashless legacy rows (or to trigger a mismatch guard).
   */
  resolveForExecution(
    exec: Pick<Execution, 'workflowName' | 'definitionHash'>
  ): Workflow | undefined {
    if (exec.definitionHash !== undefined) {
      const exact = this.versions.get(exec.workflowName)?.get(exec.definitionHash);
      if (exact) return exact;
    }
    return this.primary.get(exec.workflowName);
  }

  getWorkflowNames(): string[] {
    return [...this.versions.keys()];
  }
}

/** Backwards-compatible wrapper for internal callers. */
export function registerWorkflowDefinition(
  workflow: Workflow,
  workflows: Map<string, Workflow>,
  verifiedWorkflows: Set<string>,
  store: WorkflowStoreBackend
): void {
  if (workflows.has(workflow.name)) {
    throw new Error(`Workflow "${workflow.name}" is already registered`);
  }
  const definitionHash = validateWorkflowStructure(workflow);
  if (!store.isAsync) {
    assertNoActiveConflict(
      workflow.name,
      new Set([definitionHash]),
      store.listActive(workflow.name) as Execution[]
    );
    verifiedWorkflows.add(workflow.name);
  }
  workflows.set(workflow.name, workflow);
}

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
  assertNoActiveConflict(workflowName, new Set([wf.seal()]), active);
  verifiedWorkflows.add(workflowName);
}
