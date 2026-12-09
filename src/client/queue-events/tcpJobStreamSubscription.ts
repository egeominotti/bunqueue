/** Dedicated TCP subscription async iterable for Queue.streamJob(). */

import {
  normalizeAfterSeq,
  type JobStreamEvent,
  type StreamJobOptions,
} from '../../domain/types/jobStream';
import type { ConnectionOptions } from '../types';
import { resolveToken } from '../resolveToken';
import { TcpClient } from '../tcpClient';

export async function* streamJobOverTcp(
  connection: ConnectionOptions | undefined,
  jobId: string,
  opts?: StreamJobOptions
): AsyncGenerator<JobStreamEvent, void, void> {
  const afterSeq = normalizeAfterSeq(opts?.afterSeq);
  const signal = opts?.signal;
  if (signal?.aborted) return;

  const conn = connection ?? {};
  const client = new TcpClient({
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
  });

  const buffer: JobStreamEvent[] = [];
  let finished = false;
  let failure: Error | null = null;
  let notify: (() => void) | null = null;
  let lastSeenSeq = afterSeq;
  let subscribed = false;
  let doneReceived = false;

  const wake = () => {
    const fn = notify;
    notify = null;
    fn?.();
  };

  const pushEvent = (event: JobStreamEvent) => {
    if (finished) return;
    if (event.type === 'chunk') {
      if (event.seq <= lastSeenSeq) return;
      lastSeenSeq = event.seq;
      buffer.push(event);
      wake();
      return;
    }
    doneReceived = true;
    finished = true;
    buffer.push(event);
    wake();
  };

  const fail = (err: Error) => {
    if (finished) return;
    finished = true;
    failure = err;
    wake();
  };

  const onAbort = () => {
    finished = true;
    wake();
    client.close();
  };
  signal?.addEventListener('abort', onAbort, { once: true });

  client.on('error', (err) => {
    if (conn.autoReconnect === false) {
      fail(err instanceof Error ? err : new Error(String(err)));
    }
  });
  client.on('disconnected', () => {
    if (!finished && !signal?.aborted && conn.autoReconnect === false) {
      fail(new Error('Job stream connection closed'));
    }
  });
  client.on('jobStreamChunk', (frame) => {
    if (frame.jobId !== jobId) return;
    pushEvent({ type: 'chunk', ...frame.chunk });
  });
  client.on('jobStreamEnd', (frame) => {
    if (frame.jobId !== jobId) return;
    pushEvent(frame);
  });
  client.on('maxReconnectAttemptsReached', () => {
    fail(new Error('Job stream connection lost (max reconnect attempts reached)'));
  });

  const subscribe = async () => {
    if (finished || signal?.aborted) return;
    if (!client.isConnected()) await client.connect();
    if (finished || signal?.aborted) return;
    const reply = await client.send({
      cmd: 'SubscribeJobStream',
      id: jobId,
      afterSeq: lastSeenSeq,
    });
    if (reply.ok !== true) {
      throw new Error(
        typeof reply.error === 'string' ? reply.error : 'Job stream subscription failed'
      );
    }
    subscribed = true;
  };

  client.on('connected', () => {
    if (!finished && !signal?.aborted && subscribed) {
      void subscribe().catch((err: unknown) => {
        fail(err instanceof Error ? err : new Error(String(err)));
      });
    }
  });

  try {
    try {
      await subscribe();
    } catch (err) {
      if (signal?.aborted) return;
      throw err;
    }
    while (true) {
      if (buffer.length > 0) {
        const next = buffer.shift()!;
        yield next;
        if (next.type === 'done') return;
        continue;
      }
      if (failure) throw failure;
      if (finished || signal?.aborted) return;
      await new Promise<void>((resolve) => {
        notify = resolve;
      });
    }
  } finally {
    signal?.removeEventListener('abort', onAbort);
    if (subscribed && !doneReceived && client.isConnected()) {
      void client.send({ cmd: 'UnsubscribeJobStream', id: jobId }).catch(() => undefined);
    }
    client.close();
  }
}
