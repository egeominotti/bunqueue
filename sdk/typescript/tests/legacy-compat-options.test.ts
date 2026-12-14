/**
 * Legacy entry: 0.2.2 compatibility of the Connection, ConnectionPool, Queue and
 * Worker options.
 *
 * 0.2.3 validates options where they enter. A value that 0.2.2 handled without a hot
 * loop, a hang or an immediate timeout must keep 0.2.2's result: a negative
 * `maxInFlight` is unbounded, a fractional pool size is floored, a numeric string is
 * read as its number where 0.2.2's arithmetic or timers did so, and `null` keeps
 * 0.2.2's meaning. Each expectation was verified against the 0.2.2 sources.
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { createServer, type Server, type Socket } from 'node:net';
import { Connection } from '../src/connection.js';
import { ConnectionPool } from '../src/connection-pool.js';
import { CommandTimeoutError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import type { PulledJobsResponse } from '../src/responses.js';
import { Worker } from '../src/worker.js';
import type { WorkerOptions } from '../src/worker-types.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const asNumber = (value: unknown) => value as number;
const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function waitFor(check: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitFor timed out');
    await sleep(10);
  }
}

/** Whether the in-flight gate admits a command when `inFlight` are pending. */
function admits(conn: Connection, inFlight: number): boolean {
  const gate = (conn as unknown as { backpressure: { acquire(n: number): unknown } }).backpressure;
  return gate.acquire(inFlight) === undefined;
}

let silent: Server;
let silentPort = 0;
const sockets: Socket[] = [];

beforeAll(async () => {
  silent = createServer((socket) => {
    sockets.push(socket);
    socket.on('error', () => {});
  });
  await new Promise<void>((resolve) => silent.listen(0, '127.0.0.1', resolve));
  silentPort = (silent.address() as { port: number }).port;
});

afterAll(async () => {
  for (const socket of sockets) socket.destroy();
  await new Promise<void>((resolve) => silent.close(() => resolve()));
});

describe('0.2.2 compatibility: Connection', () => {
  test('a negative maxInFlight (or -Infinity) is unbounded, as 0 is', () => {
    for (const maxInFlight of [-1, -50, Number.NEGATIVE_INFINITY]) {
      expect(admits(new Connection({ maxInFlight }), 10_000)).toBe(true);
    }
  });

  test('a fractional, huge or numeric-string maxInFlight gates as 0.2.2 compared it', () => {
    const fraction = new Connection({ maxInFlight: 2.5 });
    expect([admits(fraction, 2), admits(fraction, 3)]).toEqual([true, false]);
    const text = new Connection({ maxInFlight: asNumber('5') });
    expect([admits(text, 4), admits(text, 5)]).toEqual([true, false]);
    expect(admits(new Connection({ maxInFlight: 1e300 }), 1e6)).toBe(true);
  });

  test('a numeric-string connect or command timeout is read as its number', () => {
    const conn = new Connection({
      connectTimeoutMs: asNumber('250'),
      commandTimeoutMs: asNumber('5000'),
    });
    expect(Number(conn.connectTimeoutMs)).toBe(250);
    expect(Number(conn.commandTimeoutMs)).toBe(5000);
  });

  test('a numeric-string per-call timeout still times the command out', async () => {
    const conn = new Connection({ host: '127.0.0.1', port: silentPort });
    try {
      const error = await conn.call({ cmd: 'Ping' }, asNumber('20')).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(CommandTimeoutError);
    } finally {
      conn.close();
    }
  });
});

describe('0.2.2 compatibility: ConnectionPool and Queue', () => {
  test('a pool size is floored and read as a number; below 1 is one connection', () => {
    expect(new ConnectionPool(2.5).size).toBe(2);
    expect(new ConnectionPool(asNumber('4')).size).toBe(4);
    expect(new ConnectionPool(asNumber(null)).size).toBe(1);
    expect(new ConnectionPool(-2.5).size).toBe(1);
    expect(new ConnectionPool(Number.NEGATIVE_INFINITY).size).toBe(1);
  });

  test('Queue builds a pool only for a truthy poolSize above 1, as 0.2.2 did', () => {
    const shape = (poolSize: unknown) => {
      const conn = new Queue('q', { poolSize: asNumber(poolSize) }).connection;
      return conn instanceof ConnectionPool ? `pool/${conn.size}` : 'single';
    };
    expect(shape(Number.NaN)).toBe('single');
    expect(shape('abc')).toBe('single');
    expect(shape(1.5)).toBe('pool/1');
    expect(shape('4')).toBe('pool/4');
    expect(shape(0)).toBe('single');
  });

  test('Queue ignores options it never forwards, and every option with its own connection', () => {
    expect(() => new Queue('q', { unknownOption: 0 } as never)).not.toThrow();
    const own = new Connection();
    const queue = new Queue('q', {
      connection: own,
      connectTimeoutMs: 0,
      commandTimeoutMs: 0,
      maxInFlight: Number.NaN,
      maxWriteQueueBytes: 0,
      poolSize: Number.NaN,
    });
    expect(queue.connection).toBe(own);
  });

  test('waitForJob: null is a zero hold and a numeric string its number', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('compat-wait');
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const setupQueue = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    const helperConn = new Connection({ host: '127.0.0.1', port: brokerPort });
    const queue = new Queue(queueName, { host: '127.0.0.1', port: proxy.port });

    try {
      const created = await setupQueue.addBulk([
        { name: 'a', data: { i: 1 } },
        { name: 'b', data: { i: 2 } },
        { name: 'c', data: { i: 3 } },
      ]);
      const pulled = await helperConn.call<PulledJobsResponse>({
        cmd: 'PULLB',
        queue: queueName,
        count: 3,
        owner: 'compat-wait-owner',
        timeout: 2000,
      });
      await helperConn.call({
        cmd: 'ACKB',
        ids: (pulled.jobs ?? []).map((j) => String(j.id)),
        tokens: pulled.tokens ?? [],
        results: ['done', 'done', 'done'],
      });

      expect(await queue.waitForJob<string>(created[0].id, asNumber(null))).toBe('done');
      expect(await queue.waitForJob<string>(created[1].id, asNumber('5000'))).toBe('done');
      expect(
        await queue.waitJobUntilFinished<string>(created[2].id, undefined, asNumber(null))
      ).toBe('done');
      expect(
        proxy.commands.filter((c) => c.cmd === 'WaitJob').map((c) => c.payload.timeout)
      ).toEqual([0, 5000, 0]);
    } finally {
      queue.close();
      helperConn.close();
      setupQueue.close();
      await proxy.close();
    }
  });
});

describe('0.2.2 compatibility: Worker', () => {
  const make = (opts: WorkerOptions) => new Worker('compat', async () => 'ok', opts);

  test('numeric-string concurrency and pollTimeoutMs are read as numbers', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const worker = new Worker(uniqueQueue('compat-pull'), async () => 'ok', {
      host: '127.0.0.1',
      port: proxy.port,
      autorun: false,
      concurrency: asNumber('4'),
      pollTimeoutMs: asNumber('5000'),
    });
    expect(Number(worker.concurrency)).toBe(4);
    expect(worker.pollTimeoutMs).toBe(5000);
    worker.run();
    try {
      await worker.waitUntilReady();
      await waitFor(() => proxy.commands.some((c) => c.cmd === 'PULLB'));
      const pull = proxy.commands.find((c) => c.cmd === 'PULLB')?.payload;
      expect(pull?.count).toBe(4);
      expect(pull?.timeout).toBe(5000);
    } finally {
      await worker.close(true);
      await proxy.close();
    }
  });

  test('concurrency below 1 still throws with the 0.2.2 message', () => {
    for (const concurrency of [0, -1, asNumber('0')]) {
      expect(() => make({ autorun: false, concurrency })).toThrow('concurrency must be >= 1');
    }
  });

  test('a non-number batchSize means 10 and a non-number heartbeat disables heartbeats', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const worker = new Worker(uniqueQueue('compat-hb'), async () => 'ok', {
      host: '127.0.0.1',
      port: proxy.port,
      autorun: false,
      pollTimeoutMs: 0,
      batchSize: asNumber('5'),
      heartbeatIntervalS: asNumber('0.01'),
    });
    expect(worker.batchSize).toBe(10);
    worker.run();
    try {
      await worker.waitUntilReady();
      await sleep(60);
      expect(proxy.commands.filter((c) => c.cmd === 'Heartbeat')).toHaveLength(0);
    } finally {
      await worker.close(true);
      await proxy.close();
    }
  });

  test('ackBatch: maxSize 0 sends every ACK at once; a negative maxDelayMs flushes at once', async () => {
    const brokerPort = await getSharedBrokerPort();
    for (const ackBatch of [
      { enabled: true, maxSize: 0, maxDelayMs: 10_000 },
      { enabled: true, maxSize: 50, maxDelayMs: -1 },
      { enabled: true, maxSize: 50, maxDelayMs: Number.NaN },
      { enabled: true, maxSize: asNumber('1'), maxDelayMs: asNumber('10000') },
    ]) {
      const queueName = uniqueQueue('compat-ackb');
      const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
      const queue = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
      const worker = new Worker(queueName, async () => 'ok', {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        heartbeatIntervalS: 0,
        pollTimeoutMs: 50,
        ackBatch,
      });
      try {
        const pushed = await queue.addBulk([
          { name: 'j0', data: { i: 0 } },
          { name: 'j1', data: { i: 1 } },
        ]);
        const ackedIds = () =>
          proxy.commands
            .filter((c) => c.cmd === 'ACKB')
            .flatMap((c) => (c.payload.ids as string[]) ?? []);
        const t0 = performance.now();
        worker.run();
        await worker.waitUntilReady();
        await waitFor(() => ackedIds().length === 2, 1500);
        expect(performance.now() - t0).toBeLessThan(1500);
        expect(ackedIds().sort()).toEqual(pushed.map((j) => j.id).sort());
      } finally {
        await worker.close(true);
        queue.close();
        await proxy.close();
      }
    }
  });
});
