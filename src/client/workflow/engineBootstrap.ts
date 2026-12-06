/**
 * Engine construction wiring: queue, worker, store (SQLite/PostgreSQL),
 * distributed sweepers, and periodic retention scheduler.
 */

import { rejectLegacyConnectionOptions } from '../legacyConnectionOptions';
import { FORCE_EMBEDDED } from '../queue/helpers';
import { Queue } from '../queue/queue';
import { Worker } from '../worker/worker';
import { WorkflowEmitter } from './emitter';
import { resolveRetentionOptions, WorkflowRetentionScheduler } from './engineRuntime';
import { WorkflowExecutor } from './executor';
import { resolveWorkflowPostgresOptions } from './postgresConfig';
import { PostgresRecoverySweeper } from './postgresRecoverySweeper';
import { PostgresWorkflowStore } from './postgresStore';
import { PostgresWaitSweeper } from './postgresWaitSweeper';
import { WorkflowStore } from './store';
import { toWorkflowStoreBackend, type WorkflowStoreBackend } from './storeBackend';
import type { EngineOptions, StepJobData } from './types';

const DEFAULT_QUEUE_NAME = '__wf:steps';

export interface EngineComponents {
  queue: Queue;
  worker: Worker;
  store: WorkflowStoreBackend;
  sqliteStore: WorkflowStore | null;
  pgStore: PostgresWorkflowStore | null;
  waitSweeper: PostgresWaitSweeper | null;
  recoverySweeper: PostgresRecoverySweeper | null;
  retentionScheduler: WorkflowRetentionScheduler | null;
  executor: WorkflowExecutor;
  emitter: WorkflowEmitter;
  autoStart: boolean;
}

export function createEngineComponents(opts: EngineOptions): EngineComponents {
  if (opts.postgres !== undefined && opts.dataPath !== undefined) {
    throw new Error('Cannot configure both "postgres" and "dataPath" on Engine');
  }
  rejectLegacyConnectionOptions('Engine', opts, opts.embedded ?? FORCE_EMBEDDED);
  if (opts.postgres !== undefined) resolveWorkflowPostgresOptions(opts.postgres);
  const retentionCfg =
    opts.retention !== undefined ? resolveRetentionOptions(opts.retention) : null;
  const autoStart = opts.autoStart ?? true;
  const queueName = opts.queueName ?? DEFAULT_QUEUE_NAME;
  const queueDataPath = opts.postgres !== undefined ? undefined : opts.dataPath;

  const queue = new Queue(queueName, {
    connection: opts.connection,
    embedded: opts.embedded,
    dataPath: queueDataPath,
    defaultJobOptions: { removeOnComplete: true, durable: true },
  });

  let pgStore: PostgresWorkflowStore | null = null;
  let sqliteStore: WorkflowStore | null = null;
  let store: WorkflowStoreBackend | null = null;
  let waitSweeper: PostgresWaitSweeper | null = null;
  let recoverySweeper: PostgresRecoverySweeper | null = null;
  let retentionScheduler: WorkflowRetentionScheduler | null = null;

  try {
    if (opts.postgres !== undefined) {
      pgStore = new PostgresWorkflowStore(opts.postgres);
      store = pgStore;
    } else {
      sqliteStore = new WorkflowStore(opts.dataPath);
      store = toWorkflowStoreBackend(sqliteStore);
    }

    const emitter = new WorkflowEmitter();
    if (opts.onEvent) emitter.onAny(opts.onEvent);
    const executor = new WorkflowExecutor(store, queue, emitter);

    if (pgStore) {
      waitSweeper = new PostgresWaitSweeper({
        store: pgStore,
        queue,
        workflowNames: () => executor.getWorkflowNames(),
        isActive: () => executor.isActive(),
        intervalMs: pgStore.config.waitSweepIntervalMs,
      });
      recoverySweeper = new PostgresRecoverySweeper({
        store: pgStore,
        queue,
        workflowNames: () => executor.getWorkflowNames(),
        isActive: () => executor.isActive(),
        recoverCompensation: (exec) => executor.recoverOrphanedCompensation(exec),
        intervalMs: pgStore.config.recoverySweepIntervalMs,
        orphanGraceMs: pgStore.config.orphanGraceMs,
      });
    }
    if (retentionCfg) {
      retentionScheduler = new WorkflowRetentionScheduler(store, retentionCfg, () =>
        executor.isActive()
      );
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
        autorun: autoStart,
      }
    );

    return {
      queue,
      worker,
      store,
      sqliteStore,
      pgStore,
      waitSweeper,
      recoverySweeper,
      retentionScheduler,
      executor,
      emitter,
      autoStart,
    };
  } catch (error) {
    retentionScheduler?.stop();
    recoverySweeper?.stop();
    waitSweeper?.stop();
    queue.close();
    if (store) void Promise.resolve(store.close()).catch(() => undefined);
    throw error;
  }
}
