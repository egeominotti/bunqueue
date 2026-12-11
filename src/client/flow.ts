/**
 * FlowProducer - Job chaining and pipelines
 * BullMQ v5 compatible
 */

import { EventEmitter } from 'node:events';
import { rejectLegacyConnectionOptions } from './legacyConnectionOptions';
import { getSharedManager } from './manager';
import { resolveToken } from './resolveToken';
import { TcpConnectionPool, getSharedPool, releaseSharedPool, type PoolHealth } from './tcpPool';
import { jobId } from '../domain/types/job';
import type { Job as DomainJob } from '../domain/types/job';
import type {
  FlowProducerOptions,
  FlowStep,
  FlowResult,
  FlowJob,
  JobNode,
  GetFlowOpts,
  FlowOpts,
} from './flowTypes';
import type { FlowJobCallbacks } from './flowJobFactory';
import { buildPlannedFlowNode } from './flowNodeBuilder';
import type { PushContext } from './flowPush';
import * as managementOps from './queue/operations/management';
import { commitFlow } from './flowAtomic';
import { assertFlowTcpOk } from './flowJobTypes';
import { planFlows, type PlannedFlowNode } from './flowPlan';
import { planBulkThen, planChain, planTree } from './flowLegacyPlan';
import { readFlow } from './flowReader';
import {
  getParentResult as readParentResult,
  getParentResults as readParentResults,
  type RuntimeResult,
} from './flowResults';

// Re-export types for backwards compatibility
export type {
  FlowProducerOptions,
  FlowStep,
  FlowResult,
  FlowJob,
  JobNode,
  GetFlowOpts,
  FlowOpts,
} from './flowTypes';

const FORCE_EMBEDDED = Bun.env.BUNQUEUE_EMBEDDED === '1';

/**
 * FlowProducer creates job flows with automatic dependencies.
 *
 * @example
 * ```typescript
 * const flow = new FlowProducer();
 *
 * // Simple chain: A → B → C
 * const { jobIds } = await flow.addChain([
 *   { name: 'fetch', queueName: 'pipeline', data: { url: '...' } },
 *   { name: 'process', queueName: 'pipeline', data: {} },
 *   { name: 'store', queueName: 'pipeline', data: {} },
 * ]);
 *
 * // Parallel then merge
 * const result = await flow.addBulkThen(
 *   [
 *     { name: 'task1', queueName: 'parallel', data: { id: 1 } },
 *     { name: 'task2', queueName: 'parallel', data: { id: 2 } },
 *   ],
 *   { name: 'merge', queueName: 'final', data: {} }
 * );
 * ```
 */
export class FlowProducer extends EventEmitter {
  closing: Promise<void> | null = null;
  private readonly embedded: boolean;
  private readonly tcp: TcpConnectionPool | null;
  private readonly useSharedPool: boolean;
  private readonly dataPath?: string;
  private readonly prefixKey: string;
  private readonly defaultJobOptions?: FlowProducerOptions['defaultJobOptions'];

  constructor(opts: FlowProducerOptions = {}) {
    super();
    this.embedded = opts.embedded ?? FORCE_EMBEDDED;
    this.dataPath = opts.dataPath;
    this.prefixKey = opts.prefixKey ?? opts.prefix ?? '';
    this.defaultJobOptions = opts.defaultJobOptions;
    rejectLegacyConnectionOptions('FlowProducer', opts, this.embedded);

    if (this.embedded) {
      if (this.dataPath !== undefined) getSharedManager(this.dataPath);
      this.tcp = null;
      this.useSharedPool = false;
    } else {
      const connOpts = opts.connection ?? {};
      const poolSize = connOpts.poolSize ?? 4;
      const token = resolveToken(connOpts.token);

      if (poolSize === 4 && !token) {
        this.tcp = getSharedPool({
          host: connOpts.host,
          port: connOpts.port,
          socketPath: connOpts.socketPath,
          poolSize,
          connectTimeout: connOpts.connectTimeout,
          autoReconnect: connOpts.autoReconnect,
          maxReconnectAttempts: connOpts.maxReconnectAttempts,
          reconnectDelay: connOpts.reconnectDelay,
          maxReconnectDelay: connOpts.maxReconnectDelay,
          pingInterval: connOpts.pingInterval,
          maxPingFailures: connOpts.maxPingFailures,
          commandTimeout: connOpts.commandTimeout,
          maxCommandTimeouts: connOpts.maxCommandTimeouts,
          tls: connOpts.tls,
          pipelining: connOpts.pipelining,
          maxInFlight: connOpts.maxInFlight,
        });
        this.useSharedPool = true;
      } else {
        this.tcp = new TcpConnectionPool({
          host: connOpts.host ?? 'localhost',
          port: connOpts.port ?? 6789,
          socketPath: connOpts.socketPath,
          token,
          poolSize,
          connectTimeout: connOpts.connectTimeout,
          autoReconnect: connOpts.autoReconnect,
          maxReconnectAttempts: connOpts.maxReconnectAttempts,
          reconnectDelay: connOpts.reconnectDelay,
          maxReconnectDelay: connOpts.maxReconnectDelay,
          pingInterval: connOpts.pingInterval,
          maxPingFailures: connOpts.maxPingFailures,
          commandTimeout: connOpts.commandTimeout,
          maxCommandTimeouts: connOpts.maxCommandTimeouts,
          tls: connOpts.tls,
          pipelining: connOpts.pipelining,
          maxInFlight: connOpts.maxInFlight,
        });
        this.useSharedPool = false;
      }
    }
  }

  private get pushCtx(): PushContext & { dataPath?: string } {
    return { embedded: this.embedded, tcp: this.tcp, dataPath: this.dataPath };
  }

  private get planDefaults() {
    return { prefixKey: this.prefixKey, defaultJobOptions: this.defaultJobOptions };
  }

  /** Close the connection pool (only if using dedicated pool) */
  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.closing = Promise.resolve().then(() => {
      if (this.tcp && !this.useSharedPool) this.tcp.close();
      else if (this.tcp) releaseSharedPool(this.tcp);
    });
    return this.closing;
  }
  disconnect(): Promise<void> {
    return this.close();
  }
  async waitUntilReady(): Promise<void> {
    if (this.embedded) return;
    if (this.tcp) assertFlowTcpOk(await this.tcp.send({ cmd: 'Ping' }), 'Ping');
  }
  getHealth(): PoolHealth | null {
    return this.tcp ? this.tcp.getHealth() : null;
  }
  /** Add a flow (BullMQ v5 compatible). Children are processed BEFORE their parent. */
  async add<T = unknown, R = unknown, N extends string = string>(
    flow: FlowJob<T, N>,
    opts?: FlowOpts
  ): Promise<JobNode<T, R, N>> {
    const plan = planFlows([flow], opts, this.planDefaults);
    const snapshots = await commitFlow(this.pushCtx, plan.batch);
    return this.buildPlannedNode<T, R, N>(plan.roots[0], this.indexSnapshots(snapshots), snapshots);
  }
  async addBulk<T = unknown, R = unknown, N extends string = string>(
    flows: FlowJob<T, N>[]
  ): Promise<JobNode<T, R, N>[]> {
    const plan = planFlows(flows, undefined, this.planDefaults);
    const snapshots = await commitFlow(this.pushCtx, plan.batch);
    const snapshotsById = this.indexSnapshots(snapshots);
    return plan.roots.map((root) => this.buildPlannedNode<T, R, N>(root, snapshotsById, snapshots));
  }
  async getFlow<T = unknown, R = unknown, N extends string = string>(
    opts: GetFlowOpts
  ): Promise<JobNode<T, R, N> | null> {
    return readFlow<T>(
      {
        embedded: this.embedded,
        tcp: this.tcp,
        dataPath: this.dataPath,
        prefixKey: this.prefixKey,
        buildCallbacks: (q) => this.buildCallbacks(q),
      },
      opts
    ) as Promise<JobNode<T, R, N> | null>;
  }

  // ============================================================================
  // Legacy bunqueue API Methods
  // ============================================================================

  /** Add a chain of jobs. Jobs execute sequentially: step[0] → step[1] → ... */
  async addChain<T = unknown>(steps: FlowStep<T>[]): Promise<FlowResult> {
    if (steps.length === 0) return { jobIds: [] };
    const plan = planChain(steps);
    await commitFlow(this.pushCtx, plan.batch);
    return { jobIds: plan.ids.map(String) };
  }

  /** Add parallel jobs that converge to a final job. */
  async addBulkThen<T = unknown>(
    parallel: FlowStep<T>[],
    final: FlowStep<T>
  ): Promise<{ parallelIds: string[]; finalId: string }> {
    const plan = planBulkThen(parallel, final);
    await commitFlow(this.pushCtx, plan.batch);
    return {
      parallelIds: plan.parallelIds.map(String),
      finalId: String(plan.finalId),
    };
  }

  /** Add a tree of jobs where children depend on parent. */
  async addTree<T = unknown>(root: FlowStep<T>): Promise<FlowResult> {
    const plan = planTree(root);
    await commitFlow(this.pushCtx, plan.batch);
    return { jobIds: plan.ids.map(String) };
  }

  /** Get the result of a completed parent job in embedded or TCP mode. */
  getParentResult<R = unknown>(parentId: string): RuntimeResult<R | undefined> {
    return readParentResult<R>({ embedded: this.embedded, tcp: this.tcp }, parentId);
  }

  /** Get results from multiple parent jobs in input order in either runtime. */
  getParentResults<R = unknown>(parentIds: string[]): RuntimeResult<Map<string, R>> {
    return readParentResults<R>({ embedded: this.embedded, tcp: this.tcp }, parentIds);
  }

  // ============================================================================
  // Private Methods
  // ============================================================================

  /** Build callbacks that wire flow job methods to actual management operations */
  private buildCallbacks(queueName: string): FlowJobCallbacks {
    const ctx = { name: queueName, embedded: this.embedded, tcp: this.tcp };
    if (!this.embedded) {
      return {
        embedded: false,
        tcp: this.tcp,
        getState: (id) => {
          if (!this.tcp) return Promise.resolve('unknown');
          return this.tcp.send({ cmd: 'GetState', id }).then((response) => {
            if (response.ok !== true) {
              throw new Error(
                typeof response.error === 'string' ? response.error : 'GetState failed'
              );
            }
            return typeof response.state === 'string' ? response.state : 'unknown';
          });
        },
      };
    }
    return {
      embedded: true,
      updateData: (id, data) => managementOps.updateJobData(ctx, id, data),
      updateProgress: (id, progress) => managementOps.updateJobProgress(ctx, id, progress),
      log: (id, msg) => managementOps.addJobLog(ctx, id, msg).then(() => undefined),
      promote: (id) => managementOps.promoteJob(ctx, id),
      remove: (id) => managementOps.removeAsync(ctx, id),
      changePriority: (id, opts) => managementOps.changeJobPriority(ctx, id, opts),
      changeDelay: (id, d) => managementOps.changeJobDelay(ctx, id, d),
      clearLogs: (id, keepLogs) => managementOps.clearJobLogs(ctx, id, keepLogs),
      retry: (id) => managementOps.retryJob(ctx, id),
      getState: (id) => getSharedManager().getJobState(jobId(id)),
    };
  }

  private buildPlannedNode<T, R = unknown, N extends string = string>(
    node: PlannedFlowNode<T>,
    snapshots: ReadonlyMap<string, DomainJob>,
    allSnapshots: readonly DomainJob[]
  ): JobNode<T, R, N> {
    return buildPlannedFlowNode<T, R, N>(node, snapshots, allSnapshots, (q) =>
      this.buildCallbacks(q)
    );
  }

  private indexSnapshots(snapshots: DomainJob[]): Map<string, DomainJob> {
    return new Map(snapshots.map((snapshot) => [String(snapshot.id), snapshot]));
  }
}
