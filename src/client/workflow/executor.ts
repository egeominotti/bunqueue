/** WorkflowExecutor - Core execution logic */
import type { Queue } from '../queue/queue';
import type { Workflow } from './workflow';
import type { WorkflowEmitter } from './emitter';
import type {
  Execution,
  ExecutionListOptions,
  StepJobData,
  RunHandle,
  RecoverResult,
  WorkflowNode,
} from './types';
import { WaitExpiryCompensationError, WaitForSignalError, runCompensation } from './compensator';
import { unwindSet } from './compensationSupport';
import {
  abandonParkedCompensation,
  resumeCompensation,
  type RollbackDeps,
} from './rollbackControl';
import { recoverExecutionCompensation, recoverExecutions } from './recovery';
import type { TimerHandle } from './clock';
import { describeError } from './identity';
import { claimKey } from './admission';
import { signalExecution, startExecution } from './executorLifecycle';
import { executeWorkflowNode } from './executorNodes';
import { bindExecutionDefinition } from './definitionGuard';
import { WorkflowExecutionFence } from './executionFence';
import {
  buildExecutorNodeDeps,
  clearTimers,
  enqueueWorkflowStep,
  scheduleTimeoutCheck,
} from './executorQueue';
import { registerWorkflowDefinition, verifyWorkflowDefinition } from './executorRegistry';
import {
  isWorkflowExecutionInterrupted,
  toWorkflowStoreBackend,
  type NodeExecutionLease,
  type StoreResult,
  type WorkflowStoreBackend,
  type WorkflowStoreLike,
} from './storeBackend';

export class WorkflowExecutor {
  private readonly store: WorkflowStoreBackend;
  private readonly workflows = new Map<string, Workflow>();
  private readonly verifiedWorkflows = new Set<string>();
  private readonly timeoutTimers = new Map<string, TimerHandle>();
  private readonly fence = new WorkflowExecutionFence();
  private readonly nodesInFlight = new Set<string>();

  constructor(
    store: WorkflowStoreLike,
    private readonly queue: Queue,
    private readonly emitter: WorkflowEmitter | null = null
  ) {
    this.store = toWorkflowStoreBackend(store);
  }

  /** Release every armed waitFor timer when the engine closes. */
  close(force = false): void {
    this.fence.close(force);
    clearTimers(this.timeoutTimers);
  }

  isActive(): boolean {
    return this.fence.isActive();
  }

  getWorkflowNames(): string[] {
    return [...this.workflows.keys()];
  }

  register(workflow: Workflow): void {
    this.fence.assertActive();
    registerWorkflowDefinition(workflow, this.workflows, this.verifiedWorkflows, this.store);
  }

  /** Initialize storage and validate all registered definitions against active runs. */
  async ready(): Promise<void> {
    this.fence.assertActive();
    await this.store.ensureReady();
    this.fence.assertActive();
    for (const name of this.workflows.keys()) {
      await verifyWorkflowDefinition(name, this.workflows, this.verifiedWorkflows, this.store);
      this.fence.assertActive();
    }
  }

  async start(
    workflowName: string,
    input: unknown,
    parentExecutionId?: string
  ): Promise<RunHandle> {
    this.fence.assertActive();
    return await startExecution(this.lifecycleDeps, workflowName, input, parentExecutionId);
  }

  async processStep(data: StepJobData): Promise<unknown> {
    if (!this.fence.isActive()) return null;
    const claim = claimKey(data.executionId, data.nodeIndex);
    if (this.nodesInFlight.has(claim)) return null;
    this.nodesInFlight.add(claim);
    try {
      try {
        await this.store.ensureReady();
        if (!this.fence.isActive()) return null;
        const claimed = await this.store.acquireNodeClaim(data.executionId, data.nodeIndex);
        if (claimed.kind === 'reject') return null;
        try {
          if (!this.fence.isActive()) return null;
          return await this.runNode(data, claimed.exec, claimed.lease);
        } finally {
          await claimed.lease.release();
        }
      } catch (err) {
        if (!this.fence.isActive() || isWorkflowExecutionInterrupted(err)) return null;
        throw err;
      }
    } finally {
      this.nodesInFlight.delete(claim);
    }
  }

  private async runNode(
    data: StepJobData,
    exec: Execution,
    lease: NodeExecutionLease
  ): Promise<unknown> {
    const wf = this.workflows.get(exec.workflowName);
    if (!wf) throw new Error(`Workflow "${exec.workflowName}" not registered`);
    const updateFn = (e: Execution): StoreResult<void> => {
      this.fence.assertActive();
      return lease.update(e);
    };
    await bindExecutionDefinition(exec, wf, updateFn);
    this.fence.assertActive();
    if (exec.state === 'waiting') exec.state = 'running';

    const node = wf.nodes[data.nodeIndex] as WorkflowNode | undefined;
    if (!node) {
      this.fence.assertActive();
      exec.state = 'completed';
      await lease.advanceAndRelease(exec);
      this.emitter?.emitWorkflow('workflow:completed', exec.id, exec.workflowName, 'completed');
      return null;
    }

    try {
      await executeWorkflowNode(
        this.createNodeDeps(lease, updateFn),
        exec,
        node,
        data.nodeIndex,
        wf
      );
    } catch (err) {
      if (!this.fence.isActive() || isWorkflowExecutionInterrupted(err)) return null;
      if (err instanceof WaitForSignalError) return null;
      if (err instanceof WaitExpiryCompensationError) throw err.cause;
      this.fence.assertActive();
      exec.state = 'failed';
      exec.failureReason = describeError(err);
      if (unwindSet(exec, wf).length === 0) exec.rollbackStatus = 'not-applicable';
      try {
        const writeRes = lease.failAndRelease(exec);
        if (writeRes instanceof Promise) await writeRes;
      } catch (writeErr) {
        if (!this.fence.isActive() || isWorkflowExecutionInterrupted(writeErr)) return null;
        throw writeErr;
      }
      this.emitter?.emitWorkflow('workflow:failed', exec.id, exec.workflowName, 'failed');
      if (!this.fence.isActive()) return null;
      if (exec.rollbackStatus === undefined) await this.compensate(exec, wf);
      throw err;
    }
    return null;
  }

  async signal(executionId: string, event: string, payload: unknown): Promise<void> {
    this.fence.assertActive();
    await signalExecution(this.lifecycleDeps, executionId, event, payload);
  }

  /** Retry the compensation that parked the run, then finish the unwind. */
  async resumeCompensation(executionId: string): Promise<void> {
    this.fence.assertActive();
    await resumeCompensation(this.rollbackDeps, executionId);
  }

  /** Give up on a parked unwind, recording the outstanding steps as skipped. */
  abandonCompensation(executionId: string): StoreResult<void> {
    this.fence.assertActive();
    return abandonParkedCompensation(this.rollbackDeps, executionId);
  }

  getExecution(id: string): Execution | null {
    this.requireSync('getExecution', 'getExecutionAsync');
    return this.store.get(id) as Execution | null;
  }
  getExecutionAsync(id: string): Promise<Execution | null> {
    return Promise.resolve(this.store.get(id));
  }
  listExecutions(wfName?: string, state?: Execution['state'], options?: ExecutionListOptions) {
    this.requireSync('listExecutions', 'listExecutionsAsync');
    return this.store.list(wfName, state, options) as Execution[];
  }
  listExecutionsAsync(wfName?: string, state?: Execution['state'], options?: ExecutionListOptions) {
    return Promise.resolve(this.store.list(wfName, state, options));
  }

  /** Recover orphaned executions after a crash/restart */
  async recover(): Promise<RecoverResult> {
    this.fence.assertActive();
    return await recoverExecutions({
      store: this.store,
      queue: this.queue,
      workflows: this.workflows,
      emitter: this.emitter,
      timeoutTimers: this.timeoutTimers,
      nodesInFlight: this.nodesInFlight,
      assertActive: this.fence.assertActive,
      scheduleTimeoutCheck: (id, name, idx, ms) => this.scheduleTimeoutCheck(id, name, idx, ms),
    });
  }

  private get lifecycleDeps() {
    return {
      store: this.store,
      queue: this.queue,
      workflows: this.workflows,
      emitter: this.emitter,
      timers: this.timeoutTimers,
      enqueue: (exec: Execution) => enqueueWorkflowStep(this.queue, exec, this.fence.assertActive),
      verifyWorkflow: (name: string) =>
        verifyWorkflowDefinition(name, this.workflows, this.verifiedWorkflows, this.store),
      assertActive: this.fence.assertActive,
    };
  }

  private get rollbackDeps(): RollbackDeps {
    return {
      store: this.store,
      emitter: this.emitter,
      workflows: this.workflows,
      assertActive: this.fence.assertActive,
    };
  }

  private createNodeDeps(
    lease: NodeExecutionLease,
    updateFn: (exec: Execution) => StoreResult<void>
  ) {
    return buildExecutorNodeDeps({
      store: this.store,
      queue: this.queue,
      emitter: this.emitter,
      lease,
      updateFn,
      assertActive: this.fence.assertActive,
      start: (name, input, parentId) => this.start(name, input, parentId),
      compensate: (e, w) => this.compensate(e, w),
      recoverChildCompensation: (child) => this.recoverChildCompensation(child),
      scheduleTimeoutCheck: (id, name, i, ms) => this.scheduleTimeoutCheck(id, name, i, ms),
    });
  }

  private requireSync(method: string, asyncReplacement: string): void {
    if (this.store.isAsync) {
      throw new Error(`WorkflowExecutor.${method}() is synchronous; use ${asyncReplacement}()`);
    }
  }

  private scheduleTimeoutCheck(execId: string, wfName: string, nodeIdx: number, ms: number) {
    const deps = {
      queue: this.queue,
      timers: this.timeoutTimers,
      assertActive: this.fence.assertActive,
      isActive: () => this.fence.isActive(),
    };
    scheduleTimeoutCheck(deps, execId, wfName, nodeIdx, ms);
  }

  private async recoverChildCompensation(child: Execution): Promise<void> {
    this.fence.assertActive();
    const childWf = this.workflows.get(child.workflowName);
    if (!childWf) throw new Error(`Workflow "${child.workflowName}" not registered`);
    await recoverExecutionCompensation(child.id, childWf, this.rollbackDeps);
  }

  private async compensate(exec: Execution, wf: Workflow): Promise<void> {
    this.fence.assertActive();
    await runCompensation(exec, wf, this.store, this.emitter, this.workflows, {
      assertActive: this.fence.assertActive,
    });
  }
}
