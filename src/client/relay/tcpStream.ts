/** Dedicated TCP live inbox stream and wire RelayError reconstruction. */

import type { EventEmitter } from 'node:events';
import {
  RelayError,
  RelayErrorCode,
  type RelayLagInfo,
  type RelayLocalMessageEvent,
} from '../../domain/types/relay';
import { resolveToken } from '../resolveToken';
import { TcpClient, type ConnectionOptions as TcpConnOpts } from '../tcp';
import type { ConnectionOptions } from '../types';
import type { RelayStreamCallbacks } from './transport';

export function toTcpClientOpts(connection?: ConnectionOptions): Partial<TcpConnOpts> {
  const conn = connection ?? {};
  return {
    host: conn.host ?? 'localhost',
    port: conn.port ?? 6789,
    socketPath: conn.socketPath,
    token: resolveToken(conn.token) ?? '',
    tls: conn.tls ?? false,
    connectTimeout: conn.connectTimeout,
    autoReconnect: conn.autoReconnect,
    maxReconnectAttempts: conn.maxReconnectAttempts,
    reconnectDelay: conn.reconnectDelay,
    maxReconnectDelay: conn.maxReconnectDelay,
    pingInterval: conn.pingInterval ?? 30_000,
    maxPingFailures: conn.maxPingFailures,
    commandTimeout: conn.commandTimeout ?? 30_000,
    maxCommandTimeouts: conn.maxCommandTimeouts ?? 3,
    pipelining: conn.pipelining ?? true,
    maxInFlight: conn.maxInFlight ?? 100,
  };
}

export function reconstructRelayError(reply: Record<string, unknown>, fallback: string): Error {
  const message =
    typeof reply.error === 'string' && reply.error.length > 0 ? reply.error : fallback;
  const code = reply.relayErrorCode;
  if (typeof code === 'number' && Number.isSafeInteger(code) && code <= -1 && code >= -6) {
    const marker = `(${code}): `;
    const idx = message.indexOf(marker);
    const detail = idx >= 0 ? message.slice(idx + marker.length) : message;
    return new RelayError(code as RelayErrorCode, detail);
  }
  return new Error(message);
}

export class TcpRelayStream {
  private client: TcpClient | null = null;
  private generation = 0;
  private lastDeliveredSeq = 0;
  private closed = false;

  constructor(private readonly tcpOpts: Partial<TcpConnOpts>) {}

  async start(
    namespace: string,
    nodeId: string,
    afterSeq: number,
    lagThreshold: number,
    callbacks: RelayStreamCallbacks
  ): Promise<void> {
    if (this.closed) return;
    const startGen = ++this.generation;
    await this.stopInternal();
    if (this.closed || startGen !== this.generation) return;
    const gen = startGen;
    this.lastDeliveredSeq = Math.max(0, Math.floor(afterSeq));

    const client = new TcpClient(this.tcpOpts);
    this.client = client;

    const emitter = client as EventEmitter;
    client.on('error', (err: Error) => {
      if (gen === this.generation) callbacks.onError(err);
    });
    emitter.on('relayMessage', (frame: RelayLocalMessageEvent) => {
      if (gen !== this.generation || frame.namespace !== namespace || frame.nodeId !== nodeId) {
        return;
      }
      if (frame.seq > this.lastDeliveredSeq) this.lastDeliveredSeq = frame.seq;
      callbacks.onMessage(frame);
    });
    emitter.on(
      'relayLag',
      (frame: RelayLagInfo & { readonly namespace: string; readonly nodeId: string }) => {
        if (gen !== this.generation || frame.namespace !== namespace || frame.nodeId !== nodeId) {
          return;
        }
        callbacks.onLag({
          backlog: frame.backlog,
          dropped: frame.dropped,
          threshold: frame.threshold,
        });
      }
    );

    const subscribe = async (): Promise<void> => {
      if (gen !== this.generation) return;
      if (!client.isConnected()) await client.connect();
      if (gen !== this.generation) return;
      const reply = await client.send({
        cmd: 'RelaySubscribe',
        namespace,
        nodeId,
        afterSeq: this.lastDeliveredSeq,
        lagThreshold,
      });
      if (reply.ok !== true) throw reconstructRelayError(reply, 'RelaySubscribe failed');
    };

    let subscribedOnce = false;
    client.on('connected', () => {
      if (!subscribedOnce || gen !== this.generation) return;
      void subscribe().catch((err: unknown) => {
        if (gen !== this.generation) return;
        if (err instanceof RelayError && err.code === RelayErrorCode.NodeNotRegistered) {
          callbacks.onNodeNotRegistered();
          return;
        }
        callbacks.onError(err instanceof Error ? err : new Error(String(err)));
      });
    });

    try {
      await subscribe();
      if (this.closed || gen !== this.generation) {
        client.close();
        return;
      }
      subscribedOnce = true;
    } catch (err) {
      if (gen === this.generation) await this.stop();
      else client.close();
      throw err;
    }
  }

  stop(): Promise<void> {
    this.generation++;
    return this.stopInternal();
  }

  close(): Promise<void> {
    this.closed = true;
    this.generation++;
    return this.stopInternal();
  }

  private async stopInternal(): Promise<void> {
    const client = this.client;
    this.client = null;
    if (!client) return;
    if (client.isConnected()) {
      await client.send({ cmd: 'RelayUnsubscribe' }).catch(() => undefined);
    }
    client.close();
  }
}
