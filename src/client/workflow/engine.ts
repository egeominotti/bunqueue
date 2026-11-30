/**
 * Engine - Public facade for the workflow engine
 * Manages lifecycle of internal Queue, Worker, and Store (SQLite or PostgreSQL).
 */

import { rejectLegacyConnectionOptions } from '../legacyConnectionOptions';
import { FORCE_EMBEDDED } from '../queue/helpers';
import { Queue } from '../queue/queue';
import { Worker } from '../worker/worker';
import { WorkflowStore } from './store';
import { resolveWorkflowPostgresOptions } from './postgresConfig';
import { PostgresWorkflowStore } from './postgresStore';
import { PostgresWaitSweeper } from './postgresWaitSweeper';
import { toWorkflowStoreBackend, type WorkflowStoreBackend } from './storeBackend';
import { WorkflowExecutor } from './executor';
import { WorkflowEmitter } from './emitter';
import type { Workflow } from './workflow';
import type {
  EngineOptions,
  RunHandle,
  Execution,
  ExecutionState,
  ExecutionListOptions,
  RecoverResult,
  StepJobData,
  WorkflowEventType,
  WorkflowEventListener,
} from './types';

const DEFAULT_QUEUE_NAME = '__wf:steps';

export class Engine {
  private readonly queue: Queue;
  private readonly worker: Worker;
  private readonly store: WorkflowStoreBackend;
  private readonly sqliteStore: WorkflowStore | null;
  private readonly waitSweeper: PostgresWaitSweeper | null;
  private readonly executor: WorkflowExecutor;
  private readonly emitter: WorkflowEmitter;

  constructor(opts: EngineOptions = {}) {
    if (opts.postgres !== undefined && opts.dataPath !== undefined) {
      throw new Error('Cannot configure both "postgres" and "dataPath" on Engine');
    }
    rejectLegacyConnectionOptions('Engine', opts, opts.embedded ?? FORCE_EMBEDDED);
    if (opts.postgres !== undefined) resolveWorkflowPostgresOptions(opts.postgres);
    const queueName = opts.queueName ?? DEFAULT_QUEUE_NAME;
    const queueDataPath = opts.postgres !== undefined ? undefined : opts.dataPath;

    const queue = new Queue(queueName, {
      connection: opts.connection,
      embedded: opts.embedded,
      dataPath: queueDataPath,
      defaultJobOptions: { removeOnComplete: true },
    });

    let pgStore: PostgresWorkflowStore | null = null;
    let sqliteStore: WorkflowStore | null = null;
    let store: WorkflowStoreBackend | null = null;
    let waitSweeper: PostgresWaitSweeper | null = null;

    try {
      if (opts.postgres !== undefined) {
        pgStore = new PostgresWorkflowStore(opts.postgres);
        store = pgStore;
      } else {
        sqliteStore = new WorkflowStore(opts.dataPath);
        store = toWorkflowStoreBackend(sqliteStore);
      }

      const emitter = new WorkflowEmitter();
      if (opts.onEvent) {
        emitter.onAny(opts.onEvent);
      }

      const executor = new WorkflowExecutor(store, queue, emitter);

      if (pgStore) {
        waitSweeper = new PostgresWaitSweeper({
          store: pgStore,
          queue,
          workflowNames: () => executor.getWorkflowNames(),
          isActive: () => executor.isActive(),
          intervalMs: pgStore.config.waitSweepIntervalMs,
        });
      }

      const worker = new Worker(
        queueName,
        async (job) => {
          const data = job.data as unknown as StepJobData;
          return await executor.processStep(data);
        },
        {
          connection: opts.connection,
          embedded: opts.embedded,
          dataPath: queueDataPath,
          concurrency: opts.concurrency ?? 5,
        }
      );

      this.queue = queue;
      this.store = store;
      this.sqliteStore = sqliteStore;
      this.emitter = emitter;
      this.executor = executor;
      this.waitSweeper = waitSweeper;
      this.worker = worker;

      if (pgStore && waitSweeper) {
        waitSweeper.start();
        // Begin schema initialization eagerly; failures surface on ready() or first operation.
        void pgStore.ensureReady().catch(() => undefined);
      }
    } catch (error) {
      waitSweeper?.stop();
      queue.close();
      if (store) void Promise.resolve(store.close()).catch(() => undefined);
      throw error;
    }
  }

  /** Register a workflow definition */
  register(workflow: Workflow): this {
    this.executor.register(workflow);
    return this;
  }

  /**
   * Ensure storage is initialized and verify registered workflow definitions against
   * any active persisted executions. No-op for SQLite; recommended at startup for PostgreSQL.
   */
  async ready(): Promise<void> {
    await this.executor.ready();
  }

  /** Start a new workflow execution */
  async start(workflowName: string, input?: unknown): Promise<RunHandle> {
    return await this.executor.start(workflowName, input);
  }

  /** Get execution state by ID (synchronous, SQLite only; use `getExecutionAsync` on PostgreSQL) */
  getExecution(id: string): Execution | null {
    return this.requireSyncStore('getExecution', 'getExecutionAsync').get(id);
  }

  /** Get execution state by ID (works on both SQLite and PostgreSQL) */
  async getExecutionAsync(id: string): Promise<Execution | null> {
    return await this.executor.getExecutionAsync(id);
  }

  /** List executions with optional filters (synchronous, SQLite only; use `listExecutionsAsync` on PostgreSQL) */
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

  /** List executions with optional filters (works on both SQLite and PostgreSQL) */
  async listExecutionsAsync(
    workflowName?: string,
    state?: ExecutionState,
    options?: ExecutionListOptions
  ): Promise<Execution[]> {
    return await this.executor.listExecutionsAsync(workflowName, state, options);
  }

  /**
   * Retry the compensation that parked a `compensation-stuck` run and continue the
   * unwind. Use once the cause of the failed reversal has been fixed.
   */
  async resumeCompensation(executionId: string): Promise<void> {
    return await this.executor.resumeCompensation(executionId);
  }

  /**
   * Abandon a parked unwind: the steps still un-compensated are recorded as skipped
   * and the run becomes terminal. Partial, but explicitly so.
   */
  async abandonCompensation(executionId: string): Promise<void> {
    await Promise.resolve(this.executor.abandonCompensation(executionId));
  }

  /** Send a signal to a waiting execution */
  async signal(executionId: string, event: string, payload?: unknown): Promise<void> {
    return await this.executor.signal(executionId, event, payload);
  }

  /**
   * Recover orphaned executions after a crash/restart.
   * - 'running' executions: re-enqueued at their current step
   * - 'waiting' executions: timeout timers re-armed (or resumed if signal arrived)
   * - 'compensating' executions: compensation re-run (handlers must be idempotent)
   */
  async recover(): Promise<RecoverResult> {
    return await this.executor.recover();
  }

  // ============ Observability ============

  /** Subscribe to a specific workflow event type */
  on(type: WorkflowEventType, listener: WorkflowEventListener): this {
    this.emitter.on(type, listener);
    return this;
  }

  /** Subscribe to all workflow events */
  onAny(listener: WorkflowEventListener): this {
    this.emitter.onAny(listener);
    return this;
  }

  /** Unsubscribe from a specific event type */
  off(type: WorkflowEventType, listener: WorkflowEventListener): this {
    this.emitter.off(type, listener);
    return this;
  }

  /** Unsubscribe a catch-all listener */
  offAny(listener: WorkflowEventListener): this {
    this.emitter.offAny(listener);
    return this;
  }

  /** Subscribe to all events for a specific execution */
  subscribe(executionId: string, callback: WorkflowEventListener): () => void {
    const filter: WorkflowEventListener = (event) => {
      if (event.executionId === executionId) callback(event);
    };
    this.emitter.onAny(filter);
    return () => this.emitter.offAny(filter);
  }

  // ============ Cleanup ============

  /** Remove old completed/failed executions (synchronous, SQLite only; use `cleanupAsync` on PostgreSQL) */
  cleanup(maxAgeMs: number, states?: ExecutionState[]): number {
    return this.requireSyncStore('cleanup', 'cleanupAsync').cleanup(maxAgeMs, states);
  }

  /** Remove old completed/failed executions (works on both SQLite and PostgreSQL) */
  async cleanupAsync(maxAgeMs: number, states?: ExecutionState[]): Promise<number> {
    return await this.store.cleanup(maxAgeMs, states);
  }

  /** Archive old executions to a separate table (synchronous, SQLite only; use `archiveAsync` on PostgreSQL) */
  archive(maxAgeMs: number, states?: ExecutionState[]): number {
    return this.requireSyncStore('archive', 'archiveAsync').archive(maxAgeMs, states);
  }

  /** Archive old executions to a separate table (works on both SQLite and PostgreSQL) */
  async archiveAsync(maxAgeMs: number, states?: ExecutionState[]): Promise<number> {
    return await this.store.archive(maxAgeMs, states);
  }

  /** Get archived execution count (synchronous, SQLite only; use `getArchivedCountAsync` on PostgreSQL) */
  getArchivedCount(): number {
    return this.requireSyncStore('getArchivedCount', 'getArchivedCountAsync').getArchivedCount();
  }

  /** Get archived execution count (works on both SQLite and PostgreSQL) */
  async getArchivedCountAsync(): Promise<number> {
    return await this.store.getArchivedCount();
  }

  /** Shut down the engine */
  async close(force = false): Promise<void> {
    // Release wait sweeper and local timers before closing worker/queue so no late
    // enqueue hits a closing queue.
    this.waitSweeper?.stop();
    this.executor.close(force);
    await this.worker.close(force);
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
