/** TCP RPC transport for BullMQ v6 native Relay (shared RPC pool + dedicated TcpRelayStream). */

import type {
  RelayCounts,
  RelayHeartbeatResult,
  RelayInboxEntry,
  RelayNodeConnection,
  RelayNodeInfo,
  RelayNodeState,
  RelayPatternState,
  RelayPublishOptions,
  RelayPublishResult,
  RelayRetainedMessage,
  RelayRetainedState,
  RelaySubscriptionFilter,
  RelaySubscriptionState,
} from '../../domain/types/relay';
import { getSharedTcpClient, releaseSharedTcpClient, type TcpClient } from '../tcp';
import type { ConnectionOptions } from '../types';
import { reconstructRelayError, TcpRelayStream, toTcpClientOpts } from './tcpStream';
import type { RelayStreamCallbacks, RelayTransport } from './transport';

export class TcpRelayTransport implements RelayTransport {
  private rpcClient: TcpClient | null;
  private readonly stream: TcpRelayStream;
  private closed = false;

  constructor(connection?: ConnectionOptions) {
    const tcpOpts = toTcpClientOpts(connection);
    this.rpcClient = getSharedTcpClient(tcpOpts);
    this.stream = new TcpRelayStream(tcpOpts);
  }

  private async rpc<T>(command: Record<string, unknown>, fallbackError: string): Promise<T> {
    if (this.closed || !this.rpcClient) throw new Error('Relay is closed');
    const reply = await this.rpcClient.send(command);
    if (reply.ok !== true) throw reconstructRelayError(reply, fallbackError);
    return reply.data as T;
  }

  registerNode(
    namespace: string,
    nodeId: string,
    info: RelayNodeInfo,
    leaseDurationMs: number,
    inboxMaxLength: number
  ): Promise<RelayNodeState> {
    return this.rpc(
      { cmd: 'RelayRegisterNode', namespace, nodeId, info, leaseDurationMs, inboxMaxLength },
      'RelayRegisterNode failed'
    );
  }

  heartbeatNode(
    namespace: string,
    nodeId: string,
    leaseDurationMs: number
  ): Promise<RelayHeartbeatResult> {
    return this.rpc(
      { cmd: 'RelayHeartbeat', namespace, nodeId, leaseDurationMs },
      'RelayHeartbeat failed'
    );
  }

  async unregisterNode(namespace: string, nodeId: string): Promise<boolean> {
    const res = await this.rpc<{ removed: boolean }>(
      { cmd: 'RelayUnregisterNode', namespace, nodeId },
      'RelayUnregisterNode failed'
    );
    return Boolean(res?.removed);
  }

  async sweepExpiredNodes(namespace: string): Promise<string[]> {
    const res = await this.rpc<{ swept: string[] }>(
      { cmd: 'RelaySweepNodes', namespace },
      'RelaySweepNodes failed'
    );
    return Array.isArray(res?.swept) ? res.swept : [];
  }

  async addSubscription(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern: string
  ): Promise<RelayRetainedMessage | null> {
    const res = await this.rpc<{ retained: RelayRetainedMessage | null }>(
      { cmd: 'RelayAddSubscription', namespace, nodeId, endpointId, pattern },
      'RelayAddSubscription failed'
    );
    return res?.retained ?? null;
  }

  async removeSubscription(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern?: string
  ): Promise<number> {
    const res = await this.rpc<{ removed: number }>(
      {
        cmd: 'RelayRemoveSubscription',
        namespace,
        nodeId,
        endpointId,
        ...(pattern !== undefined && { pattern }),
      },
      'RelayRemoveSubscription failed'
    );
    return typeof res?.removed === 'number' ? res.removed : 0;
  }

  publish(
    namespace: string,
    topic: string,
    data: string,
    opts: RelayPublishOptions
  ): Promise<RelayPublishResult> {
    return this.rpc(
      {
        cmd: 'RelayPublish',
        namespace,
        topic,
        data,
        retainMs: opts.retainMs,
        maxSize: opts.maxSize,
      },
      'RelayPublish failed'
    );
  }

  async readInbox(
    namespace: string,
    nodeId: string,
    afterSeq = 0,
    limit?: number
  ): Promise<RelayInboxEntry[]> {
    const res = await this.rpc<{ entries: RelayInboxEntry[] }>(
      {
        cmd: 'RelayReadInbox',
        namespace,
        nodeId,
        afterSeq,
        ...(limit !== undefined && { limit }),
      },
      'RelayReadInbox failed'
    );
    return Array.isArray(res?.entries) ? res.entries : [];
  }

  async ackInbox(namespace: string, nodeId: string, upToSeq: number): Promise<number> {
    const res = await this.rpc<{ acked: number }>(
      { cmd: 'RelayAck', namespace, nodeId, upToSeq },
      'RelayAck failed'
    );
    return typeof res?.acked === 'number' ? res.acked : 0;
  }

  async deleteRetained(namespace: string, topic: string): Promise<boolean> {
    const res = await this.rpc<{ deleted: boolean }>(
      { cmd: 'RelayDeleteRetained', namespace, topic },
      'RelayDeleteRetained failed'
    );
    return Boolean(res?.deleted);
  }

  getCounts(namespace: string): Promise<RelayCounts> {
    return this.rpc({ cmd: 'RelayGetCounts', namespace }, 'RelayGetCounts failed');
  }

  async getNodes(namespace: string, start = 0, end = -1): Promise<RelayNodeState[]> {
    const res = await this.rpc<{ nodes: RelayNodeState[] }>(
      { cmd: 'RelayGetNodes', namespace, start, end },
      'RelayGetNodes failed'
    );
    return Array.isArray(res?.nodes) ? res.nodes : [];
  }

  async getSubscriptions(
    namespace: string,
    filter?: RelaySubscriptionFilter,
    start = 0,
    end = -1
  ): Promise<RelaySubscriptionState[]> {
    const res = await this.rpc<{ subscriptions: RelaySubscriptionState[] }>(
      { cmd: 'RelayGetSubscriptions', namespace, ...(filter && { filter }), start, end },
      'RelayGetSubscriptions failed'
    );
    return Array.isArray(res?.subscriptions) ? res.subscriptions : [];
  }

  async getPatterns(namespace: string, start = 0, end = -1): Promise<RelayPatternState[]> {
    const res = await this.rpc<{ patterns: RelayPatternState[] }>(
      { cmd: 'RelayGetPatterns', namespace, start, end },
      'RelayGetPatterns failed'
    );
    return Array.isArray(res?.patterns) ? res.patterns : [];
  }

  async getRetained(namespace: string, start = 0, end = -1): Promise<RelayRetainedState[]> {
    const res = await this.rpc<{ retained: RelayRetainedState[] }>(
      { cmd: 'RelayGetRetained', namespace, start, end },
      'RelayGetRetained failed'
    );
    return Array.isArray(res?.retained) ? res.retained : [];
  }

  async getNodeConnections(namespace: string, nodeId: string): Promise<RelayNodeConnection[]> {
    const res = await this.rpc<{ connections: RelayNodeConnection[] }>(
      { cmd: 'RelayGetNodeConnections', namespace, nodeId },
      'RelayGetNodeConnections failed'
    );
    return Array.isArray(res?.connections) ? res.connections : [];
  }

  async getNamespaces(): Promise<string[]> {
    const res = await this.rpc<{ namespaces: string[] }>(
      { cmd: 'RelayGetNamespaces' },
      'RelayGetNamespaces failed'
    );
    return Array.isArray(res?.namespaces) ? res.namespaces : [];
  }

  startStream(
    namespace: string,
    nodeId: string,
    afterSeq: number,
    lagThreshold: number,
    callbacks: RelayStreamCallbacks
  ): Promise<void> {
    if (this.closed) return Promise.reject(new Error('Relay is closed'));
    return this.stream.start(namespace, nodeId, afterSeq, lagThreshold, callbacks);
  }

  stopStream(): Promise<void> {
    return this.stream.stop();
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.stream.close();
    const rpc = this.rpcClient;
    this.rpcClient = null;
    if (rpc) releaseSharedTcpClient(rpc);
  }
}
