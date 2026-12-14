/**
 * Wave 4 pure stability regressions — TCP client transport/commands, AckBatcher and BatchAccumulator.
 * Covers W4-01, W4-02, W4-03, W4-05, W4-09.
 */

import { describe, test, expect, afterEach } from 'bun:test';
import type { TCPSocketListener } from 'bun';
import { QueueManager } from '../src/application/queueManager';
import { Queue, shutdownManager } from '../src/client';
import { TcpClient } from '../src/client/tcp/client';
import { createConnection } from '../src/client/tcp/connection';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { BatchAccumulator } from '../src/client/bunqueue/batch';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import type { Job } from '../src/client/types';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

function raceTimeout<T>(promise: Promise<T>, ms: number): Promise<T | 'TIMEOUT'> {
  return Promise.race([promise, Bun.sleep(ms).then(() => 'TIMEOUT' as const)]);
}

describe('Wave 4 Stability: TCP client, AckBatcher and BatchAccumulator', () => {
  const rawListeners: Array<TCPSocketListener<unknown>> = [];
  const proxies: RealTcpFaultProxy[] = [];
  const servers: TcpServer[] = [];
  const managers: QueueManager[] = [];
  const clients: Array<{ close(): void }> = [];

  afterEach(() => {
    while (clients.length > 0) clients.pop()?.close();
    while (proxies.length > 0) proxies.pop()?.stop();
    while (rawListeners.length > 0) rawListeners.pop()?.stop(true);
    while (servers.length > 0) servers.pop()?.stop();
    while (managers.length > 0) managers.pop()?.shutdown();
    shutdownManager();
  });

  function startRealBroker(authTokens?: string[]): { qm: QueueManager; server: TcpServer } {
    const qm = new QueueManager();
    const server = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      ...(authTokens ? { authTokens } : {}),
    });
    managers.push(qm);
    servers.push(server);
    return { qm, server };
  }

  test('W4-01: concurrent TcpClient.connect() waiters reject when the active connect or auth attempt fails', async () => {
    const { server } = startRealBroker(['correct-secret']);

    const client = new TcpClient({
      host: '127.0.0.1',
      port: server.server.port,
      token: 'wrong-secret',
      autoReconnect: false,
      connectTimeout: 2000,
      commandTimeout: 2000,
    });
    clients.push(client);

    const first = client.connect().then(
      () => 'CONNECTED',
      (err: Error) => `ERR:${err.message}`
    );
    const second = client.connect().then(
      () => 'CONNECTED',
      (err: Error) => `ERR:${err.message}`
    );

    const results = await raceTimeout(Promise.all([first, second]), 1000);
    expect(results).not.toBe('TIMEOUT');
    expect(results).toEqual(['ERR:Authentication failed', 'ERR:Authentication failed']);
    expect(client.listenerCount('connected')).toBe(0);
    expect(client.listenerCount('error')).toBe(0);
  });

  test('W4-02: TcpClient isolates encode/write throws in processQueue and sendDirect without stalling queued commands', async () => {
    const { server } = startRealBroker();

    const client = new TcpClient({
      host: '127.0.0.1',
      port: server.server.port,
      autoReconnect: false,
      commandTimeout: 1000,
    });
    clients.push(client);
    await client.connect();

    const poisonPayload: Record<string, unknown> = {};
    Object.defineProperty(poisonPayload, 'boom', {
      enumerable: true,
      get() {
        throw new Error('encode-boom');
      },
    });

    // Queue a poison command followed immediately by a healthy command before flushing.
    const internal = client as unknown as {
      connected: boolean;
      connecting: boolean;
      processQueue: () => void;
      sendDirect: (cmd: Record<string, unknown>) => Promise<Record<string, unknown>>;
    };
    internal.connected = false;
    internal.connecting = true;
    const poisonPromise = client.send({ cmd: 'PUSH', queue: 'q', data: poisonPayload });
    const healthyPromise = client.send({ cmd: 'Ping' });
    internal.connecting = false;
    internal.connected = true;

    expect(() => internal.processQueue()).not.toThrow();

    await expect(poisonPromise).rejects.toThrow('encode-boom');
    const healthyRes = await raceTimeout(healthyPromise, 1000);
    expect(healthyRes).not.toBe('TIMEOUT');
    expect((healthyRes as Record<string, unknown>).ok).toBe(true);
    expect(client.getInFlightCount()).toBe(0);

    // Fast-path send() must also isolate an encode throw without leaking inFlight.
    await expect(client.send({ cmd: 'PUSH', queue: 'q', data: poisonPayload })).rejects.toThrow(
      'encode-boom'
    );
    expect(client.getInFlightCount()).toBe(0);

    // sendDirect must reject its returned promise rather than throwing synchronously with leaked inFlight.
    const directPromise = internal.sendDirect({ cmd: 'Auth', data: poisonPayload });
    await expect(directPromise).rejects.toThrow('encode-boom');
    expect(client.getInFlightCount()).toBe(0);

    // Abrupt peer termination via RealTcpFaultProxy must reject the in-flight command,
    // leave zero leaked inFlight entries, and allow subsequent commands to succeed after reconnect.
    let pingCount = 0;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => (cmd === 'Ping' && ++pingCount === 1 ? 'drop' : 'forward'),
    });
    proxies.push(proxy);
    const dropClient = new TcpClient({
      host: '127.0.0.1',
      port: proxy.port,
      autoReconnect: true,
      reconnectDelay: 20,
      pingInterval: 0,
      commandTimeout: 1000,
    });
    dropClient.on('error', () => {});
    clients.push(dropClient);
    await dropClient.connect();

    await expect(dropClient.send({ cmd: 'Ping' })).rejects.toThrow(/Connection (lost|closed)/i);
    expect(dropClient.getInFlightCount()).toBe(0);

    const recovered = await raceTimeout(dropClient.send({ cmd: 'Ping' }), 2000);
    expect(recovered).not.toBe('TIMEOUT');
    expect((recovered as Record<string, unknown>).ok).toBe(true);
    expect(dropClient.getInFlightCount()).toBe(0);
  });

  test('W4-03: client createConnection terminates the desynced socket on FrameSizeError', async () => {
    const oversizedHeader = Buffer.alloc(12);
    oversizedHeader.writeUInt32BE(100_000_000, 0);

    // Category C wire-fault listener: emits an oversized 100 MB frame header on open.
    const server = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open(socket) {
          socket.write(oversizedHeader);
        },
        data() {
          // No-op.
        },
      },
    });
    rawListeners.push(server);

    const errors: Error[] = [];
    let resolveClose!: () => void;
    const closed = new Promise<string>((resolve) => {
      resolveClose = () => resolve('CLOSED');
    });

    const conn = await createConnection({ host: '127.0.0.1', port: server.port }, 2000, {
      onData: () => {},
      onClose: () => resolveClose(),
      onError: (err) => errors.push(err),
    });

    try {
      const outcome = await raceTimeout(closed, 1000);
      expect(errors.length).toBeGreaterThanOrEqual(1);
      expect(errors[0].message).toContain('Frame too large');
      expect(outcome).toBe('CLOSED');
    } finally {
      conn.cleanup();
      conn.socket.end();
    }
  });

  test('W4-05: AckBatcher.queue() after stop() rejects immediately without arming ackTimer or queueing items', async () => {
    const { server } = startRealBroker();
    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: server.server.port,
      poolSize: 1,
      pingInterval: 0,
    });
    clients.push(pool);

    const batcher = new AckBatcher({
      batchSize: 100,
      interval: 60_000,
      embedded: false,
      maxRetries: 0,
    });
    batcher.setTcp(pool);
    batcher.stop();

    let queuedCallbackFired = false;
    const result = await raceTimeout(
      batcher
        .queue('post-stop-job', 'ok', undefined, false, () => {
          queuedCallbackFired = true;
        })
        .then(
          () => 'RESOLVED',
          (err: Error) => `ERR:${err.message}`
        ),
      300
    );

    expect(result).toBe('ERR:AckBatcher stopped');
    expect(queuedCallbackFired).toBe(false);
    expect(batcher.hasPending()).toBe(false);
    expect((batcher as unknown as { ackTimer: unknown }).ackTimer).toBeNull();
  });

  test('W4-09: BatchAccumulator.flush() rejects all entries on sync throw and handles non-array results without hanging', async () => {
    const queue = new Queue<{ tag: string }>('w4-batch-acc', { embedded: true });
    clients.push(queue);
    const makeRealJob = (tag: string): Promise<Job<{ tag: string }>> => queue.add('j', { tag });

    const [b1, b2, n1Job, n2Job, g1Job, g2Job] = await Promise.all([
      makeRealJob('b1'),
      makeRealJob('b2'),
      makeRealJob('n1'),
      makeRealJob('n2'),
      makeRealJob('g1'),
      makeRealJob('g2'),
    ]);

    const syncThrowAcc = new BatchAccumulator<{ tag: string }, string>({
      size: 2,
      timeout: 500,
      processor: (() => {
        throw new Error('sync-batch-boom');
      }) as unknown as (jobs: Job<{ tag: string }>[]) => Promise<string[]>,
    });
    const syncRun = syncThrowAcc.buildProcessor();
    const p1 = Promise.resolve(syncRun(b1, { signal: new AbortController().signal })).then(
      () => 'OK',
      (e: Error) => `ERR:${e.message}`
    );
    const p2 = Promise.resolve()
      .then(() => syncRun(b2, { signal: new AbortController().signal }))
      .then(
        () => 'OK',
        (e: Error) => `ERR:${e.message}`
      );
    const syncOutcomes = await raceTimeout(Promise.all([p1, p2]), 500);
    expect(syncOutcomes).toEqual(['ERR:sync-batch-boom', 'ERR:sync-batch-boom']);

    const nonArrayAcc = new BatchAccumulator<{ tag: string }, unknown>({
      size: 2,
      timeout: 500,
      processor: (async () => undefined) as unknown as (
        jobs: Job<{ tag: string }>[]
      ) => Promise<unknown[]>,
    });
    const nonArrayRun = nonArrayAcc.buildProcessor();
    const n1 = nonArrayRun(n1Job, { signal: new AbortController().signal });
    const n2 = nonArrayRun(n2Job, { signal: new AbortController().signal });
    const nonArrayOutcomes = await raceTimeout(Promise.all([n1, n2]), 500);
    expect(nonArrayOutcomes).toEqual([undefined, undefined]);

    // A throwing element getter inside results must reject all batch entries cleanly.
    const getterAcc = new BatchAccumulator<{ tag: string }, unknown>({
      size: 2,
      timeout: 500,
      processor: async () => {
        const arr = ['ok'] as unknown[];
        Object.defineProperty(arr, 1, {
          enumerable: true,
          get() {
            throw new Error('getter-boom');
          },
        });
        return arr;
      },
    });
    const getterRun = getterAcc.buildProcessor();
    const g1 = Promise.resolve(getterRun(g1Job, { signal: new AbortController().signal })).then(
      () => 'OK',
      (e: Error) => `ERR:${e.message}`
    );
    const g2 = Promise.resolve(getterRun(g2Job, { signal: new AbortController().signal })).then(
      () => 'OK',
      (e: Error) => `ERR:${e.message}`
    );
    expect(await raceTimeout(Promise.all([g1, g2]), 500)).toEqual([
      'ERR:getter-boom',
      'ERR:getter-boom',
    ]);
  });
});
