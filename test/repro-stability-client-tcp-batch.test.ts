/**
 * Wave 4 pure stability regressions — TCP client transport/commands, AckBatcher and BatchAccumulator.
 * Covers W4-01, W4-02, W4-03, W4-05, W4-09.
 */

import { describe, test, expect, afterEach } from 'bun:test';
import type { TCPSocketListener } from 'bun';
import { TcpClient } from '../src/client/tcp/client';
import { createConnection } from '../src/client/tcp/connection';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { BatchAccumulator } from '../src/client/bunqueue/batch';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
import type { FlowJobData, Job } from '../src/client/types';

function raceTimeout<T>(promise: Promise<T>, ms: number): Promise<T | 'TIMEOUT'> {
  return Promise.race([promise, Bun.sleep(ms).then(() => 'TIMEOUT' as const)]);
}

describe('Wave 4 Stability: TCP client, AckBatcher and BatchAccumulator', () => {
  const servers: Array<TCPSocketListener<unknown>> = [];
  const clients: TcpClient[] = [];

  afterEach(() => {
    while (clients.length > 0) clients.pop()?.close();
    while (servers.length > 0) servers.pop()?.stop(true);
  });

  test('W4-01: concurrent TcpClient.connect() waiters reject when the active connect or auth attempt fails', async () => {
    const parser = new FrameParser();
    const server = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        data(socket, data) {
          for (const frame of parser.addData(data)) {
            const cmd = decodeMessagePack<Record<string, unknown>>(frame);
            const reply = encodeMessagePack({
              ok: false,
              reqId: cmd.reqId,
              error: 'Invalid token',
            });
            socket.write(FrameParser.frame(reply));
          }
        },
      },
    });
    servers.push(server);

    const client = new TcpClient({
      host: '127.0.0.1',
      port: server.port,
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
    const server = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open(socket) {
          (socket as unknown as { data: FrameParser }).data = new FrameParser();
        },
        data(socket, data) {
          const parser = (socket as unknown as { data: FrameParser }).data;
          for (const frame of parser.addData(data)) {
            const cmd = decodeMessagePack<Record<string, unknown>>(frame);
            socket.write(
              FrameParser.frame(encodeMessagePack({ ok: true, reqId: cmd.reqId, cmd: cmd.cmd }))
            );
          }
        },
      },
    });
    servers.push(server);

    const client = new TcpClient({
      host: '127.0.0.1',
      port: server.port,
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
      socket: { write: (data: Uint8Array | string) => void } | null;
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

    // sendDirect must reject its returned promise rather than throwing synchronously with leaked inFlight.
    const directPromise = internal.sendDirect({ cmd: 'Auth', data: poisonPayload });
    await expect(directPromise).rejects.toThrow('encode-boom');
    expect(client.getInFlightCount()).toBe(0);

    // A socket.write throw in processQueue must also isolate the failing command and continue draining.
    const origWrite = internal.socket!.write;
    let writeCount = 0;
    internal.socket!.write = (data) => {
      if (++writeCount === 1) throw new Error('write-boom');
      return origWrite(data);
    };
    internal.connected = false;
    internal.connecting = true;
    const writeFailPromise = client.send({ cmd: 'Ping' });
    const afterWriteFailPromise = client.send({ cmd: 'Ping' });
    internal.connecting = false;
    internal.connected = true;
    try {
      expect(() => internal.processQueue()).not.toThrow();
    } finally {
      internal.socket!.write = origWrite;
    }
    await expect(writeFailPromise).rejects.toThrow('write-boom');
    const afterWriteRes = await raceTimeout(afterWriteFailPromise, 1000);
    expect((afterWriteRes as Record<string, unknown>).ok).toBe(true);
    expect(client.getInFlightCount()).toBe(0);
  });

  test('W4-03: client createConnection terminates the desynced socket on FrameSizeError', async () => {
    const oversizedHeader = Buffer.alloc(12);
    oversizedHeader.writeUInt32BE(100_000_000, 0);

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
    servers.push(server);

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
    const batcher = new AckBatcher({
      batchSize: 100,
      interval: 60_000,
      embedded: false,
      maxRetries: 0,
    });
    batcher.setTcp({ send: async () => ({ ok: true }) });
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
    const fakeJob = (id: string) =>
      ({ id, name: 'j', data: { id } }) as unknown as Job<FlowJobData>;

    const syncThrowAcc = new BatchAccumulator<unknown, string>({
      size: 2,
      timeout: 500,
      processor: (() => {
        throw new Error('sync-batch-boom');
      }) as unknown as (jobs: Job<unknown>[]) => Promise<string[]>,
    });
    const syncRun = syncThrowAcc.buildProcessor();
    const p1 = Promise.resolve(
      syncRun(fakeJob('b1'), { signal: new AbortController().signal })
    ).then(
      () => 'OK',
      (e: Error) => `ERR:${e.message}`
    );
    const p2 = Promise.resolve()
      .then(() => syncRun(fakeJob('b2'), { signal: new AbortController().signal }))
      .then(
        () => 'OK',
        (e: Error) => `ERR:${e.message}`
      );
    const syncOutcomes = await raceTimeout(Promise.all([p1, p2]), 500);
    expect(syncOutcomes).toEqual(['ERR:sync-batch-boom', 'ERR:sync-batch-boom']);

    const nonArrayAcc = new BatchAccumulator<unknown, unknown>({
      size: 2,
      timeout: 500,
      processor: (async () => undefined) as unknown as (jobs: Job<unknown>[]) => Promise<unknown[]>,
    });
    const nonArrayRun = nonArrayAcc.buildProcessor();
    const n1 = nonArrayRun(fakeJob('n1'), { signal: new AbortController().signal });
    const n2 = nonArrayRun(fakeJob('n2'), { signal: new AbortController().signal });
    const nonArrayOutcomes = await raceTimeout(Promise.all([n1, n2]), 500);
    expect(nonArrayOutcomes).toEqual([undefined, undefined]);

    // A throwing element getter inside results must reject all batch entries cleanly.
    const getterAcc = new BatchAccumulator<unknown, unknown>({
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
    const g1 = Promise.resolve(
      getterRun(fakeJob('g1'), { signal: new AbortController().signal })
    ).then(
      () => 'OK',
      (e: Error) => `ERR:${e.message}`
    );
    const g2 = Promise.resolve(
      getterRun(fakeJob('g2'), { signal: new AbortController().signal })
    ).then(
      () => 'OK',
      (e: Error) => `ERR:${e.message}`
    );
    expect(await raceTimeout(Promise.all([g1, g2]), 500)).toEqual([
      'ERR:getter-boom',
      'ERR:getter-boom',
    ]);
  });
});
