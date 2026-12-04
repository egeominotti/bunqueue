/**
 * Engine - Public facade for the workflow engine.
 * Manages lifecycle of internal Queue, Worker, Store (SQLite or PostgreSQL),
 * distributed sweepers, retention scheduler, and health probes.
 */

import type { Queue } from '../queue/queue';
import type { Worker } from '../worker/worker';
import type { WorkflowEmitter } from './emitter';
import { createEngineComponents } from './engineBootstrap';
import {
  buildEngineHealth,
  DISABLED_SWEEPER_HEALTH,
  type WorkflowRetentionScheduler,
} from './engineRuntime';
import type { WorkflowExecutor } from './executor';
import type { PostgresRecoverySweeper } from './postgresRecoverySweeper';
import type { PostgresWorkflowStore } from './postgresStore';
import type { PostgresWaitSweeper } from './postgresWaitSweeper';
import type { WorkflowStore } from './store';
import type { WorkflowStoreBackend } from './storeBackend';
import type { Workflow } from './workflow';
import type {
  CancelOptions,
  CancelResult,
  EngineOptions,
  Execution,
  ExecutionListOptions,
  ExecutionState,
  RecoverResult,
  RegisterOptions,
  RunHandle,
  StartOptions,
  WaitForCompletionOptions,
  WorkflowEngineHealth,
  WorkflowEngineStats,
  WorkflowEventListener,
  WorkflowEventType,
} from './types';

export class Engine {
  private readonly queue: Queue;
  private readonly worker: Worker;
  private readonly store: WorkflowStoreBackend;
  private readonly sqliteStore: WorkflowStore | null;
  private readonly pgStore: PostgresWorkflowStore | null;
  private readonly waitSweeper: PostgresWaitSweeper | null;
  private readonly recoverySweeper: PostgresRecoverySweeper | null;
  private readonly retentionScheduler: WorkflowRetentionScheduler | null;
  private readonly executor: WorkflowExecutor;
  private readonly emitter: WorkflowEmitter;
  private workerRunning: boolean;
  private isReady: boolean;
  private closed = false;

  constructor(opts: EngineOptions = {}) {
    const components = createEngineComponents(opts);
    this.queue = components.queue;
    this.worker = components.worker;
    this.store = components.store;
    this.sqliteStore = components.sqliteStore;
    this.pgStore = components.pgStore;
    this.waitSweeper = components.waitSweeper;
    this.recoverySweeper = components.recoverySweeper;
    this.retentionScheduler = components.retentionScheduler;
    this.executor = components.executor;
    this.emitter = components.emitter;
    this.workerRunning = components.autoStart;
    this.isReady = components.autoStart && components.pgStore === null;

    if (components.autoStart) {
      this.waitSweeper?.start();
      this.recoverySweeper?.start();
      this.retentionScheduler?.start();
      if (components.pgStore) {
        void components.pgStore
          .ensureReady()
          .then(() => {
            if (!this.closed) this.isReady = true;
          })
          .catch(() => undefined);
      }
    }
  }

  /** Register a workflow definition (pass `{ legacy: true }` for previous revisions during rolling deploys). */
  register(workflow: Workflow, options?: RegisterOptions): this {
    this.executor.register(workflow, options);
    return this;
  }

  /**
   * Initialize storage, verify registered workflow definitions against active executions,
   * and start the Worker + background sweepers/retention when `autoStart: false` was set.
   */
  async ready(): Promise<void> {
    await this.executor.ready();
    if (!this.closed) {
      if (!this.workerRunning) {
        this.worker.run();
        this.workerRunning = true;
      }
      this.waitSweeper?.start();
      this.recoverySweeper?.start();
      this.retentionScheduler?.start();
      this.isReady = true;
    }
  }

  async start(workflowName: string, input?: unknown, options?: StartOptions): Promise<RunHandle> {
    return await this.executor.start(workflowName, input, undefined, options);
  }

  async waitForCompletion(
    executionId: string,
    options?: WaitForCompletionOptions
  ): Promise<Execution> {
    return await this.executor.waitForCompletion(executionId, options);
  }

  async cancel(executionId: string, options?: CancelOptions): Promise<CancelResult> {
    return await this.executor.cancel(executionId, options);
  }

  getExecution(id: string): Execution | null {
    return this.requireSyncStore('getExecution', 'getExecutionAsync').get(id);
  }

  async getExecutionAsync(id: string): Promise<Execution | null> {
    return await this.executor.getExecutionAsync(id);
  }

  listExecutions(
    workflowName?: string,
    state?: ExecutionState,
    options?: ExecutionListOptions
  ): Execution[] {
    return this.requireSyncStore('listExecutions', 'listExecutionsAsync').list(
      workflowName,
      state,
      options
    );
  }

  async listExecutionsAsync(
    workflowName?: string,
    state?: ExecutionState,
    options?: ExecutionListOptions
  ): Promise<Execution[]> {
    return await this.executor.listExecutionsAsync(workflowName, state, options);
  }

  getStats(workflowName?: string): WorkflowEngineStats {
    this.requireSyncStore('getStats', 'getStatsAsync');
    return this.executor.getStats(workflowName);
  }

  async getStatsAsync(workflowName?: string): Promise<WorkflowEngineStats> {
    return await this.executor.getStatsAsync(workflowName);
  }

  async getHealth(): Promise<WorkflowEngineHealth> {
    const health = await buildEngineHealth({
      backend: this.sqliteStore ? 'sqlite' : 'postgres',
      store: this.store,
      ready: this.isReady,
      closed: this.closed,
      workerRunning: this.workerRunning,
      registeredWorkflows: this.executor.getWorkflowNames(),
      inFlightNodes: this.executor.getInFlightCount(),
      activeTimers: this.executor.getActiveTimerCount(),
      waitSweeper: this.waitSweeper?.getHealth() ?? DISABLED_SWEEPER_HEALTH,
      recoverySweeper: this.recoverySweeper?.getHealth() ?? DISABLED_SWEEPER_HEALTH,
    });
    if (this.pgStore && this.workerRunning && !this.closed && health.storageOk && !health.ready) {
      this.isReady = true;
      return { ...health, ready: true, healthy: true };
    }
    return health;
  }

  async resumeCompensation(executionId: string): Promise<void> {
    return await this.executor.resumeCompensation(executionId);
  }

  async abandonCompensation(executionId: string): Promise<void> {
    await Promise.resolve(this.executor.abandonCompensation(executionId));
  }

  async signal(executionId: string, event: string, payload?: unknown): Promise<void> {
    return await this.executor.signal(executionId, event, payload);
  }

  async recover(): Promise<RecoverResult> {
    return await this.executor.recover();
  }

  on(type: WorkflowEventType, listener: WorkflowEventListener): this {
    this.emitter.on(type, listener);
    return this;
  }
  onAny(listener: WorkflowEventListener): this {
    this.emitter.onAny(listener);
    return this;
  }
  off(type: WorkflowEventType, listener: WorkflowEventListener): this {
    this.emitter.off(type, listener);
    return this;
  }
  offAny(listener: WorkflowEventListener): this {
    this.emitter.offAny(listener);
    return this;
  }
  subscribe(executionId: string, callback: WorkflowEventListener): () => void {
    const filter: WorkflowEventListener = (event) => {
      if (event.executionId === executionId) callback(event);
    };
    this.emitter.onAny(filter);
    return () => this.emitter.offAny(filter);
  }

  cleanup(maxAgeMs: number, states?: ExecutionState[]): number {
    return this.requireSyncStore('cleanup', 'cleanupAsync').cleanup(maxAgeMs, states);
  }
  async cleanupAsync(maxAgeMs: number, states?: ExecutionState[]): Promise<number> {
    return await this.store.cleanup(maxAgeMs, states);
  }
  archive(maxAgeMs: number, states?: ExecutionState[]): number {
    return this.requireSyncStore('archive', 'archiveAsync').archive(maxAgeMs, states);
  }
  async archiveAsync(maxAgeMs: number, states?: ExecutionState[]): Promise<number> {
    return await this.store.archive(maxAgeMs, states);
  }
  getArchivedCount(): number {
    return this.requireSyncStore('getArchivedCount', 'getArchivedCountAsync').getArchivedCount();
  }
  async getArchivedCountAsync(): Promise<number> {
    return await this.store.getArchivedCount();
  }

  async close(force = false): Promise<void> {
    this.closed = true;
    this.workerRunning = false;
    this.retentionScheduler?.stop();
    this.recoverySweeper?.stop();
    this.waitSweeper?.stop();
    this.executor.close(force);
    await this.worker.close(force);
    if (!force) {
      await Promise.allSettled([
        this.retentionScheduler?.drain(),
        this.recoverySweeper?.drain(),
        this.waitSweeper?.drain(),
      ]);
    }
    this.queue.close();
    await this.store.close();
    this.emitter.removeAllListeners();
  }

  private requireSyncStore(method: string, asyncReplacement: string): WorkflowStore {
    if (!this.sqliteStore) {
      throw new Error(
        `Engine.${method}() is synchronous and only supported with SQLite storage; use await engine.${asyncReplacement}() with PostgreSQL storage`
      );
    }
    return this.sqliteStore;
  }
}
