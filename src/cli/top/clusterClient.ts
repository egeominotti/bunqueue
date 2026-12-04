/** Multi-node concurrent TCP+TLS+Auth cluster client implementing TopDataSource. */

import type { ClientTlsOptions } from '../../client/tcp/types';
import { BrokerCommandError, TopTcpClient } from './client';
import { mergeClusterSnapshots, type NodePollOutcome } from './clusterMerge';
import { runParallelClusterOp } from './clusterMetrics';
import type { TopNodeEndpoint } from './clusterTypes';
import type {
  DlqTriageSummary,
  JobInspectData,
  QueueInspectData,
  TopDataSource,
  TopSnapshot,
  TopWorkflowBackend,
} from './types';

export interface TopClusterClientOptions {
  readonly endpoints: readonly TopNodeEndpoint[];
  readonly token?: string;
  readonly tls?: boolean | ClientTlsOptions;
  readonly connectTimeoutMs?: number;
  readonly commandTimeoutMs?: number;
}

interface ManagedNode {
  readonly endpoint: TopNodeEndpoint;
  readonly client: TopTcpClient;
  online: boolean;
  brokerId: string | null;
  queues: Set<string>;
  webhooks: Set<string>;
  crons: Set<string>;
}

function errMsg(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

function sumCounts(values: readonly number[]): number {
  return values.reduce((acc, v) => acc + v, 0);
}

/** Persistent multi-node TCP client polling N bunqueue brokers in parallel with failover. */
export class TopClusterClient implements TopDataSource {
  private readonly nodes: readonly ManagedNode[];
  private focusedNodeId: string | null = null;
  private sharedState = false;

  fetchWorkflows?: TopWorkflowBackend['fetchWorkflows'];
  fetchWorkflowDetail?: TopWorkflowBackend['fetchWorkflowDetail'];
  signalWorkflow?: TopWorkflowBackend['signalWorkflow'];

  constructor(options: TopClusterClientOptions) {
    if (options.endpoints.length === 0) {
      throw new Error('TopClusterClient requires at least one node endpoint');
    }
    this.nodes = options.endpoints.map((endpoint) => ({
      endpoint,
      client: new TopTcpClient({
        host: endpoint.host,
        port: endpoint.port,
        token: options.token,
        tls: options.tls,
        connectTimeoutMs: options.connectTimeoutMs,
        commandTimeoutMs: options.commandTimeoutMs,
      }),
      online: true,
      brokerId: null,
      queues: new Set<string>(),
      webhooks: new Set<string>(),
      crons: new Set<string>(),
    }));
  }

  /** Attach a CLI-only zero-DDL workflow backend to this cluster client. */
  setWorkflowBackend(backend: TopWorkflowBackend): void {
    this.fetchWorkflows = (limit) => backend.fetchWorkflows(limit);
    this.fetchWorkflowDetail = (id) => backend.fetchWorkflowDetail(id);
    this.signalWorkflow = (id, event, payload) => backend.signalWorkflow(id, event, payload);
  }

  setFocusedNode(nodeId: string | null): void {
    if (nodeId === null) {
      this.focusedNodeId = null;
      return;
    }
    const match = this.nodes.find(
      (n) => n.endpoint.id === nodeId || n.endpoint.label === nodeId || n.brokerId === nodeId
    );
    if (!match) {
      throw new Error(`Unknown direct node "${nodeId}"`);
    }
    this.focusedNodeId = match.endpoint.id;
  }

  getFocusedNode(): string | null {
    return this.focusedNodeId;
  }

  close(): void {
    for (const node of this.nodes) node.client.close();
  }

  async fetchSnapshot(): Promise<TopSnapshot> {
    const outcomes: NodePollOutcome[] = await Promise.all(
      this.nodes.map(async (node): Promise<NodePollOutcome> => {
        const started = performance.now();
        try {
          const snapshot = await node.client.fetchSnapshot();
          const rttMs = Math.max(0, Math.round(performance.now() - started));
          node.online = true;
          node.brokerId = snapshot.cluster?.nodes.find((r) => r.isSelf)?.brokerId ?? null;
          node.queues = new Set(snapshot.queues.map((q) => q.name));
          node.webhooks = new Set(snapshot.webhooks.map((w) => w.id));
          node.crons = new Set(snapshot.crons.map((c) => c.name));
          return { endpoint: node.endpoint, ok: true, snapshot, rttMs };
        } catch (err) {
          node.online = false;
          return {
            endpoint: node.endpoint,
            ok: false,
            error: errMsg(err),
            brokerId: node.brokerId,
          };
        }
      })
    );

    const merged = mergeClusterSnapshots(outcomes, this.focusedNodeId);
    this.sharedState = merged.cluster?.sharedState ?? false;
    return merged;
  }

  private candidates(hint?: {
    queue?: string;
    webhookId?: string;
    cronName?: string;
  }): readonly ManagedNode[] {
    if (this.focusedNodeId) {
      const target = this.nodes.find((n) => n.endpoint.id === this.focusedNodeId);
      if (target) return [target];
    }
    const online = this.nodes.filter((n) => n.online);
    const pool = online.length > 0 ? online : this.nodes;
    if (hint?.webhookId) {
      const owners = pool.filter((n) => n.webhooks.has(hint.webhookId!));
      if (owners.length > 0) return owners;
    }
    if (!this.sharedState && hint?.cronName) {
      const owners = pool.filter((n) => n.crons.has(hint.cronName!));
      if (owners.length > 0) return owners;
    }
    if (!this.sharedState && hint?.queue) {
      const owners = pool.filter((n) => n.queues.has(hint.queue!));
      if (owners.length > 0) return owners;
    }
    return pool;
  }

  private async runWithFailover<T>(
    fn: (client: TopTcpClient) => Promise<T>,
    hint?: { queue?: string; webhookId?: string; cronName?: string; retryNotFound?: boolean }
  ): Promise<T> {
    const list = this.candidates(hint);
    let lastErr: unknown;
    for (const node of list) {
      try {
        const result = await fn(node.client);
        node.online = true;
        return result;
      } catch (err) {
        if (err instanceof BrokerCommandError) {
          const isNotFound =
            hint?.retryNotFound &&
            !this.sharedState &&
            !this.focusedNodeId &&
            /not found/i.test(err.message);
          if (!isNotFound) throw err;
          lastErr = err;
          continue;
        }
        node.online = false;
        lastErr = err;
        if (this.focusedNodeId) throw err;
      }
    }
    throw lastErr instanceof Error ? lastErr : new Error('No reachable cluster nodes');
  }

  private runParallelNodes<T>(
    targets: readonly ManagedNode[],
    label: string,
    fn: (client: TopTcpClient) => Promise<T>
  ): Promise<T[]> {
    return runParallelClusterOp(targets, label, async (node) => {
      try {
        const val = await fn(node.client);
        node.online = true;
        return val;
      } catch (err) {
        if (!(err instanceof BrokerCommandError)) node.online = false;
        throw err;
      }
    });
  }

  private async fanOutQueue<T>(
    queue: string,
    fn: (client: TopTcpClient) => Promise<T>,
    combine?: (values: readonly T[]) => T
  ): Promise<T> {
    if (this.sharedState || this.focusedNodeId) return this.runWithFailover(fn, { queue });
    const owners = this.candidates({ queue });
    if (owners.length <= 1) return this.runWithFailover(fn, { queue });
    const vals = await this.runParallelNodes(owners, `Queue "${queue}"`, fn);
    return combine ? combine(vals) : (undefined as T);
  }

  fetchQueueDetail(queue: string): Promise<QueueInspectData> {
    return this.runWithFailover((c) => c.fetchQueueDetail(queue), { queue });
  }
  fetchJobDetail(jobId: string): Promise<JobInspectData> {
    return this.runWithFailover((c) => c.fetchJobDetail(jobId), { retryNotFound: true });
  }
  fetchDlqTriage(queue: string, limit: number): Promise<DlqTriageSummary> {
    return this.runWithFailover((c) => c.fetchDlqTriage(queue, limit), { queue });
  }
  togglePause(queue: string, pause: boolean): Promise<void> {
    return this.fanOutQueue(queue, (c) => c.togglePause(queue, pause));
  }
  setRateLimit(queue: string, limit: number | null): Promise<void> {
    return this.fanOutQueue(queue, (c) => c.setRateLimit(queue, limit));
  }
  setConcurrency(queue: string, limit: number | null): Promise<void> {
    return this.fanOutQueue(queue, (c) => c.setConcurrency(queue, limit));
  }
  pushJob(queue: string, data: unknown): Promise<string> {
    return this.runWithFailover((c) => c.pushJob(queue, data), { queue });
  }
  pushWorkflowStep(queue: string, name: string, data: Record<string, unknown>): Promise<string> {
    return this.runWithFailover((c) => c.pushWorkflowStep(queue, name, data), { queue });
  }
  drainQueue(queue: string): Promise<number> {
    return this.fanOutQueue(queue, (c) => c.drainQueue(queue), sumCounts);
  }
  cancelJob(jobId: string): Promise<void> {
    return this.runWithFailover((c) => c.cancelJob(jobId), { retryNotFound: true });
  }
  promoteJob(jobId: string): Promise<void> {
    return this.runWithFailover((c) => c.promoteJob(jobId), { retryNotFound: true });
  }
  discardJob(jobId: string): Promise<void> {
    return this.runWithFailover((c) => c.discardJob(jobId), { retryNotFound: true });
  }
  retryDlqJob(queue: string, jobId: string): Promise<number> {
    return this.runWithFailover((c) => c.retryDlqJob(queue, jobId), { queue });
  }
  retryDlqAll(queue: string): Promise<number> {
    return this.fanOutQueue(queue, (c) => c.retryDlqAll(queue), sumCounts);
  }
  purgeDlq(queue: string): Promise<number> {
    return this.fanOutQueue(queue, (c) => c.purgeDlq(queue), sumCounts);
  }
  toggleWebhook(id: string, enabled: boolean): Promise<void> {
    return this.runWithFailover((c) => c.toggleWebhook(id, enabled), { webhookId: id });
  }
  removeWebhook(id: string): Promise<void> {
    return this.runWithFailover((c) => c.removeWebhook(id), { webhookId: id });
  }
  deleteCron(name: string): Promise<void> {
    return this.runWithFailover((c) => c.deleteCron(name), { cronName: name });
  }

  async compactMemory(): Promise<void> {
    if (this.focusedNodeId) {
      await this.runWithFailover((c) => c.compactMemory());
      return;
    }
    const online = this.nodes.filter((n) => n.online);
    const seen = new Set<string>();
    const targets = (online.length > 0 ? online : this.nodes).filter((n) => {
      if (!this.sharedState || !n.brokerId) return true;
      if (seen.has(n.brokerId)) return false;
      seen.add(n.brokerId);
      return true;
    });
    await this.runParallelNodes(targets, 'CompactMemory', (c) => c.compactMemory());
  }
}
