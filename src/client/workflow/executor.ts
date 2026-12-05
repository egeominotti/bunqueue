/** WorkflowExecutor - Core execution lifecycle coordinator */
import type { Queue } from '../queue/queue';
import type { Workflow } from './workflow';
import type { WorkflowEmitter } from './emitter';
import type {
  CancelOptions,
  CancelResult,
  Execution,
  ExecutionListOptions,
  RecoverResult,
  RegisterOptions,
  RunHandle,
  StartOptions,
  StepJobData,
  WaitForCompletionOptions,
  WorkflowEngineStats,
} from './types';
import { runCompensation, type UnwindOutcome } from './compensator';
import {
  abandonParkedCompensation,
  resumeCompensation,
  type RollbackDeps,
} from './rollbackControl';
import { recoverExecutionCompensation, recoverExecutions } from './recovery';
import type { TimerHandle } from './clock';
import { signalExecution, startExecution, startSubWorkflowExecution } from './executorLifecycle';
import { WorkflowExecutionFence } from './executionFence';
import { ExecutionAbortRegistry, executeWorkflowStepJob } from './executorNodeRunner';
import {
  buildExecutorNodeDeps,
  clearTimers,
  enqueueWorkflowStep,
  scheduleTimeoutCheck,
} from './executorQueue';
import { WorkflowRegistry } from './executorRegistry';
import {
  toWorkflowStoreBackend,
  type NodeExecutionLease,
  type StoreResult,
  type WorkflowStoreBackend,
  type WorkflowStoreLike,
} from './storeBackend';
import { cancelWorkflowExecution } from './cancelExecution';
import { waitForWorkflowCompletion } from './waitCompletion';

export class WorkflowExecutor {
  private readonly store: WorkflowStoreBackend;
  private readonly registry = new WorkflowRegistry();
  private readonly timeoutTimers = new Map<string, TimerHandle>();
  private readonly fence = new WorkflowExecutionFence();
  private readonly nodesInFlight = new Set<string>();
  private readonly aborts = new ExecutionAbortRegistry();

  constructor(
    store: WorkflowStoreLike,
    private readonly queue: Queue,
    private readonly emitter: WorkflowEmitter | null = null
  ) {
    this.store = toWorkflowStoreBackend(store);
  }

  close(force = false): void {
    this.fence.close(force);
    clearTimers(this.timeoutTimers);
    if (force) this.aborts.abortAll();
  }

  isActive(): boolean {
    return this.fence.isActive();
  }
  getWorkflowNames(): string[] {
    return this.registry.getWorkflowNames();
  }
  getInFlightCount(): number {
    return this.nodesInFlight.size;
  }
  getActiveTimerCount(): number {
    return this.timeoutTimers.size;
  }

  register(workflow: Workflow, options?: RegisterOptions): void {
    this.fence.assertActive();
    this.registry.register(workflow, this.store, options);
  }

  async ready(): Promise<void> {
    this.fence.assertActive();
    await this.store.ensureReady();
    this.fence.assertActive();
    await this.registry.verifyAll(this.store, this.fence.assertActive);
  }

  async start(
    workflowName: string,
    input: unknown,
    parentExecutionId?: string,
    options?: StartOptions
  ): Promise<RunHandle> {
    this.fence.assertActive();
    return await startExecution(
      this.lifecycleDeps,
      workflowName,
      input,
      parentExecutionId,
      options
    );
  }

  async cancel(executionId: string, options?: CancelOptions): Promise<CancelResult> {
    return await cancelWorkflowExecution(
      {
        store: this.store,
        emitter: this.emitter,
        timers: this.timeoutTimers,
        resolveWorkflow: (exec) => this.registry.resolveForExecution(exec),
        abortLocalExecution: (id, reason) => this.aborts.abortExecution(id, reason),
        compensate: (e, w) => this.compensate(e, w),
        assertActive: this.fence.assertActive,
      },
      executionId,
      options
    );
  }

  async waitForCompletion(
    executionId: string,
    options?: WaitForCompletionOptions
  ): Promise<Execution> {
    return await waitForWorkflowCompletion(
      {
        store: this.store,
        emitter: this.emitter,
        assertActive: this.fence.assertActive,
        isActive: () => this.fence.isActive(),
      },
      executionId,
      options
    );
  }

  async processStep(data: StepJobData): Promise<unknown> {
    return await executeWorkflowStepJob(
      {
        store: this.store,
        emitter: this.emitter,
        nodesInFlight: this.nodesInFlight,
        aborts: this.aborts,
        resolveWorkflow: (exec) => this.registry.resolveForExecution(exec),
        isActive: () => this.fence.isActive(),
        assertActive: this.fence.assertActive,
        createNodeDeps: (lease, updateFn, signal) => this.createNodeDeps(lease, updateFn, signal),
        compensate: async (e, w) => {
          await this.compensate(e, w);
        },
        scheduleTimeoutCheck: (id, name, i, ms) => this.scheduleTimeoutCheck(id, name, i, ms),
      },
      data
    );
  }

  async signal(executionId: string, event: string, payload: unknown): Promise<void> {
    this.fence.assertActive();
    await signalExecution(this.lifecycleDeps, executionId, event, payload);
  }
  async resumeCompensation(executionId: string): Promise<void> {
    this.fence.assertActive();
    await resumeCompensation(this.rollbackDeps, executionId);
  }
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
  getStats(wfName?: string): WorkflowEngineStats {
    this.requireSync('getStats', 'getStatsAsync');
    return this.store.getStats(wfName) as WorkflowEngineStats;
  }
  getStatsAsync(wfName?: string): Promise<WorkflowEngineStats> {
    return Promise.resolve(this.store.getStats(wfName));
  }

  async recover(): Promise<RecoverResult> {
    this.fence.assertActive();
    return await recoverExecutions({
      store: this.store,
      queue: this.queue,
      workflows: this.registry.primary,
      resolveWorkflow: (exec) => this.registry.resolveForExecution(exec),
      emitter: this.emitter,
      timeoutTimers: this.timeoutTimers,
      nodesInFlight: this.nodesInFlight,
      assertActive: this.fence.assertActive,
      scheduleTimeoutCheck: (id, name, idx, ms) => this.scheduleTimeoutCheck(id, name, idx, ms),
    });
  }

  async recoverOrphanedCompensation(exec: Execution): Promise<boolean> {
    if (!this.fence.isActive()) return false;
    const wf = this.registry.resolveForExecution(exec);
    if (!wf) return false;
    return await recoverExecutionCompensation(exec.id, wf, this.rollbackDeps);
  }

  private get lifecycleDeps() {
    return {
      store: this.store,
      queue: this.queue,
      workflows: this.registry.primary,
      resolveWorkflow: (exec: Pick<Execution, 'workflowName' | 'definitionHash'>) =>
        this.registry.resolveForExecution(exec),
      emitter: this.emitter,
      timers: this.timeoutTimers,
      enqueue: (exec: Execution) => enqueueWorkflowStep(this.queue, exec, this.fence.assertActive),
      verifyWorkflow: (name: string) => this.registry.verify(name, this.store),
      assertActive: this.fence.assertActive,
    };
  }
  private get rollbackDeps(): RollbackDeps {
    return {
      store: this.store,
      emitter: this.emitter,
      workflows: this.registry.primary,
      resolveWorkflow: (exec) => this.registry.resolveForExecution(exec),
      assertActive: this.fence.assertActive,
    };
  }
  private createNodeDeps(
    lease: NodeExecutionLease,
    updateFn: (exec: Execution) => StoreResult<void>,
    abortSignal: AbortSignal
  ) {
    return buildExecutorNodeDeps({
      store: this.store,
      queue: this.queue,
      emitter: this.emitter,
      lease,
      updateFn,
      abortSignal,
      assertActive: this.fence.assertActive,
      start: (name, input, parentId) =>
        startSubWorkflowExecution(this.lifecycleDeps, name, input, parentId),
      compensate: async (e, w) => {
        await this.compensate(e, w);
      },
      recoverChildCompensation: async (child) => {
        this.fence.assertActive();
        const childWf = this.registry.resolveForExecution(child);
        if (!childWf) throw new Error(`Workflow "${child.workflowName}" not registered`);
        await recoverExecutionCompensation(child.id, childWf, this.rollbackDeps);
      },
      scheduleTimeoutCheck: (id, name, i, ms) => this.scheduleTimeoutCheck(id, name, i, ms),
    });
  }
  private requireSync(method: string, asyncReplacement: string): void {
    if (this.store.isAsync) {
      throw new Error(`WorkflowExecutor.${method}() is synchronous; use ${asyncReplacement}()`);
    }
  }
  private scheduleTimeoutCheck(execId: string, wfName: string, nodeIdx: number, ms: number) {
    scheduleTimeoutCheck(
      {
        queue: this.queue,
        timers: this.timeoutTimers,
        assertActive: this.fence.assertActive,
        isActive: () => this.fence.isActive(),
      },
      execId,
      wfName,
      nodeIdx,
      ms
    );
  }
  private async compensate(exec: Execution, wf: Workflow): Promise<UnwindOutcome> {
    this.fence.assertActive();
    return await runCompensation(exec, wf, this.store, this.emitter, this.registry.primary, {
      resolveWorkflow: (target) => this.registry.resolveForExecution(target),
      assertActive: this.fence.assertActive,
    });
  }
}
