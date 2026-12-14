/**
 * Legacy entry: connection-level durations and counts.
 *
 * Bun and Node.js arm a timer whose delay is NaN, negative or above 2^31 - 1 ms after
 * about 1 ms. These tests pin that the legacy Connection, ConnectionPool and Queue
 * reject such values where they enter, with the main client's messages, and honour
 * long delays instead of firing at once. Values 0.2.2 handled correctly keep 0.2.2's
 * result: see legacy-compat-options.test.ts.
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { createServer, type Server, type Socket } from 'node:net';
import { Connection } from '../src/connection.js';
import { ConnectionPool } from '../src/connection-pool.js';
import { CommandTimeoutError, ConnectionClosedError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import type { PulledJobsResponse } from '../src/responses.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const BEYOND_TIMER_LIMIT = 2 ** 31 + 1_000;

/** A broker stand-in that accepts connections and never answers. */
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

/** Settle state of a promise after `ms`, without awaiting it to completion. */
async function stateAfter(promise: Promise<unknown>, ms: number): Promise<string> {
  let state = 'pending';
  promise.then(
    () => {
      state = 'resolved';
    },
    (error: unknown) => {
      state = error instanceof Error ? error.constructor.name : 'rejected';
    }
  );
  await new Promise((resolve) => setTimeout(resolve, ms));
  return state;
}

describe('legacy Connection options', () => {
  test('rejects a NaN, zero or negative commandTimeoutMs, naming the option', () => {
    for (const value of [Number.NaN, 0, -1, Number.NEGATIVE_INFINITY]) {
      expect(() => new Connection({ commandTimeoutMs: value })).toThrow(
        'Connection: commandTimeoutMs must be a finite number of milliseconds >= 1 or Infinity'
      );
    }
    // A numeric string is its number (0.2.2's setTimeout read it so); any other throws.
    expect(() => new Connection({ commandTimeoutMs: 'soon' as unknown as number })).toThrow(
      TypeError
    );
  });

  test('rejects a NaN, zero or infinite connectTimeoutMs', () => {
    for (const value of [Number.NaN, 0, -5, Number.POSITIVE_INFINITY]) {
      expect(() => new Connection({ connectTimeoutMs: value })).toThrow(
        'Connection: connectTimeoutMs must be a finite number of milliseconds >= 1'
      );
    }
  });

  test('rejects a maxInFlight that would park every command (NaN or not a number)', () => {
    expect(() => new Connection({ maxInFlight: Number.NaN })).toThrow(
      'Connection: maxInFlight must be a number of commands, 0 or below for unbounded (got NaN)'
    );
    expect(() => new Connection({ maxInFlight: 'many' as unknown as number })).toThrow(TypeError);
    // 0 and below keep their 0.2.2 meaning (unbounded), Infinity is unbounded too.
    for (const value of [0, -1, Number.POSITIVE_INFINITY]) {
      expect(() => new Connection({ maxInFlight: value })).not.toThrow();
    }
  });

  test('undefined and null keep the defaults', () => {
    const conn = new Connection({
      commandTimeoutMs: undefined,
      connectTimeoutMs: null as unknown as number,
    });
    expect(conn.commandTimeoutMs).toBe(10_000);
    expect(conn.connectTimeoutMs).toBe(5000);
  });

  test('a commandTimeoutMs beyond the timer limit does not time out after ~1 ms', async () => {
    const conn = new Connection({
      host: '127.0.0.1',
      port: silentPort,
      commandTimeoutMs: BEYOND_TIMER_LIMIT,
    });
    try {
      const reply = conn.call({ cmd: 'Ping' });
      expect(await stateAfter(reply, 80)).toBe('pending');
      conn.close();
      expect(await stateAfter(reply, 0)).toBe(ConnectionClosedError.name);
    } finally {
      conn.close();
    }
  });

  test('commandTimeoutMs: Infinity means no client-side deadline', async () => {
    const conn = new Connection({
      host: '127.0.0.1',
      port: silentPort,
      commandTimeoutMs: Number.POSITIVE_INFINITY,
    });
    try {
      const reply = conn.call({ cmd: 'Ping' });
      expect(await stateAfter(reply, 80)).toBe('pending');
    } finally {
      conn.close();
    }
  });

  test('a finite commandTimeoutMs still times out', async () => {
    const conn = new Connection({ host: '127.0.0.1', port: silentPort, commandTimeoutMs: 20 });
    try {
      expect(await stateAfter(conn.call({ cmd: 'Ping' }), 150)).toBe(CommandTimeoutError.name);
    } finally {
      conn.close();
    }
  });

  test('call() rejects an invalid per-call timeout instead of timing out at once', async () => {
    const conn = new Connection({ host: '127.0.0.1', port: silentPort });
    try {
      for (const value of [Number.NaN, 0, -1]) {
        await expect(conn.call({ cmd: 'Ping' }, value)).rejects.toThrow(
          'Connection: call() timeoutMs must be a finite number of milliseconds >= 1 or Infinity'
        );
      }
    } finally {
      conn.close();
    }
  });
});

describe('legacy ConnectionPool and Queue options', () => {
  test('ConnectionPool rejects a NaN, infinite or oversized size', () => {
    for (const value of [Number.NaN, Number.POSITIVE_INFINITY, 70_000]) {
      expect(() => new ConnectionPool(value)).toThrow(
        'ConnectionPool: size must be a number of connections up to 65535'
      );
    }
    // Floored as in 0.2.2; below 1 still means one connection.
    expect(new ConnectionPool(2.5).size).toBe(2);
    expect(new ConnectionPool(0).size).toBe(1);
    expect(new ConnectionPool(-3).size).toBe(1);
  });

  test('ConnectionPool validates the member connection options once, with its own name', () => {
    expect(() => new ConnectionPool(2, { commandTimeoutMs: Number.NaN })).toThrow(
      'ConnectionPool: commandTimeoutMs'
    );
  });

  test('Queue validates poolSize, commandTimeoutMs and maxInFlight with its own name', () => {
    expect(() => new Queue('q', { poolSize: Number.POSITIVE_INFINITY })).toThrow(
      'Queue: poolSize must be a number of connections up to 65535'
    );
    expect(() => new Queue('q', { commandTimeoutMs: -1 })).toThrow(
      'Queue: commandTimeoutMs must be a finite number of milliseconds >= 1 or Infinity'
    );
    expect(() => new Queue('q', { maxInFlight: Number.NaN })).toThrow(
      'Queue: maxInFlight must be a number of commands'
    );
    expect(() => new Queue('q', { poolSize: 3 })).not.toThrow();
  });
});

describe('legacy Queue.waitForJob ttl', () => {
  async function setupCompletedJobs(count: number) {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('wait-ttl');
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const setupQueue = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    const helperConn = new Connection({ host: '127.0.0.1', port: brokerPort });
    const queue = new Queue(queueName, { host: '127.0.0.1', port: proxy.port });

    const created = await setupQueue.addBulk(
      Array.from({ length: count }, (_, i) => ({ name: `j-${i}`, data: { i } }))
    );
    const pulled = await helperConn.call<PulledJobsResponse>({
      cmd: 'PULLB',
      queue: queueName,
      count,
      owner: 'wait-ttl-owner',
      timeout: 2000,
    });
    await helperConn.call({
      cmd: 'ACKB',
      ids: (pulled.jobs ?? []).map((j) => String(j.id)),
      tokens: pulled.tokens ?? [],
      results: Array.from({ length: count }, () => 'done'),
    });

    return {
      queue,
      proxy,
      jobIds: created.map((j) => j.id),
      async cleanup() {
        queue.close();
        helperConn.close();
        setupQueue.close();
        await proxy.close();
      },
    };
  }

  // sdk/CLAUDE.md rule 4 and protocol spec: waitForJob clamps to [0, 600000] with a
  // finite guard. NaN used to fail serialization; it now means the default hold.
  test('a NaN ttl falls back to the 30000 ms default; a non-numeric value throws', async () => {
    const { queue, proxy, jobIds, cleanup } = await setupCompletedJobs(1);
    try {
      expect(await queue.waitForJob<string>(jobIds[0], Number.NaN)).toBe('done');
      expect(proxy.commands.map((c) => c.payload.timeout)).toEqual([30_000]);
      await expect(queue.waitForJob(jobIds[0], 'soon' as unknown as number)).rejects.toThrow(
        'Queue: waitForJob() ttlMs must be a number of milliseconds (got "soon")'
      );
      expect(proxy.commands).toHaveLength(1);
    } finally {
      await cleanup();
    }
  });

  test('the documented clamp to [0, 600000] is kept and null is a zero hold, as in 0.2.2', async () => {
    const { queue, proxy, jobIds, cleanup } = await setupCompletedJobs(4);
    try {
      expect(await queue.waitForJob<string>(jobIds[0], 900_000)).toBe('done');
      expect(await queue.waitForJob<string>(jobIds[1], -5)).toBe('done');
      expect(await queue.waitForJob<string>(jobIds[2], Number.POSITIVE_INFINITY)).toBe('done');
      expect(await queue.waitForJob<string>(jobIds[3], null as unknown as number)).toBe('done');
      expect(proxy.commands.map((c) => c.payload.timeout)).toEqual([600_000, 0, 600_000, 0]);
    } finally {
      await cleanup();
    }
  });
});
