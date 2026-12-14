import { afterEach, describe, expect, test } from 'bun:test';
import net, { type Socket } from 'node:net';
import { QueueManager } from '../src/application/queueManager';
import { MAX_FRAME_SIZE } from '../src/infrastructure/server/protocol/frameParser';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { SerializationError } from '../src/client/errors';
import { encodeClientFrame } from '../src/client/tcp/runtime/encodeCommand';
import { CoalescedTimeoutPool } from '../src/shared/deadlineTimer';
import {
  decodeMessagePack,
  encodeFramedClientMessagePack,
  encodeFramedMessagePack,
} from '../src/shared/msgpack';
import { ensureRoom, makeEncoderState, writeRaw } from '../src/shared/msgpack/slab';
import { SocketCork } from '../sdk/typescript/src/socket-cork';
import { Connection } from '../sdk/typescript/src/connection';
import { ConnectionClosedError } from '../sdk/typescript/src/errors';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

interface LoopbackPair {
  server: net.Server;
  client: Socket;
  peer: Socket;
  receivedBytes(): number;
  close(): Promise<void>;
}

const loopbackPairs: LoopbackPair[] = [];

async function openLoopbackPair(): Promise<LoopbackPair> {
  let peer!: Socket;
  let received = 0;
  let resolvePeer!: () => void;
  const peerReady = new Promise<void>((resolve) => {
    resolvePeer = resolve;
  });
  const server = net.createServer((sock) => {
    peer = sock;
    sock.on('data', (chunk) => {
      received += typeof chunk === 'string' ? Buffer.byteLength(chunk) : chunk.byteLength;
    });
    sock.on('error', () => {});
    resolvePeer();
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as net.AddressInfo).port;
  const client = net.connect(port, '127.0.0.1');
  client.on('error', () => {});
  await Promise.all([new Promise<void>((resolve) => client.once('connect', resolve)), peerReady]);
  const pair: LoopbackPair = {
    server,
    client,
    peer,
    receivedBytes: () => received,
    async close() {
      client.destroy();
      peer.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
  loopbackPairs.push(pair);
  return pair;
}

afterEach(async () => {
  while (loopbackPairs.length > 0) {
    await loopbackPairs.pop()!.close();
  }
});

describe('CoalescedTimeoutPool', () => {
  test('unlinks only, head, middle, and tail nodes cleanly and tolerates double clear()', async () => {
    const pool = new CoalescedTimeoutPool();
    const fired: string[] = [];

    // Only node
    const only = pool.schedule(() => fired.push('only'), 20);
    only.clear();
    only.clear(); // idempotent double clear

    // Head, middle, tail unlink scenarios
    const h1 = pool.schedule(() => fired.push('h1'), 20);
    pool.schedule(() => fired.push('h2'), 20);
    pool.schedule(() => fired.push('h3'), 20);
    h1.clear(); // remove head
    h1.clear(); // double clear on head

    pool.schedule(() => fired.push('m1'), 20);
    const m2 = pool.schedule(() => fired.push('m2'), 20);
    pool.schedule(() => fired.push('m3'), 20);
    m2.clear(); // remove middle
    m2.clear(); // double clear on middle

    pool.schedule(() => fired.push('t1'), 20);
    pool.schedule(() => fired.push('t2'), 20);
    const t3 = pool.schedule(() => fired.push('t3'), 20);
    t3.clear(); // remove tail
    t3.clear(); // double clear on tail

    await sleep(60);
    expect(fired).toEqual(['h2', 'h3', 'm1', 'm3', 't1', 't2']);
    pool.clearAll();
  });

  test('handles re-entrant clear(), schedule(), clearAll(), and throwing callbacks in onTick()', async () => {
    // 1. Re-entrant clear() + schedule()
    const pool1 = new CoalescedTimeoutPool();
    const events1: string[] = [];
    let handleB!: { clear(): void };
    pool1.schedule(() => {
      events1.push('A');
      handleB.clear();
      pool1.schedule(() => events1.push('D'), 15);
    }, 15);
    handleB = pool1.schedule(() => events1.push('B'), 15);
    pool1.schedule(() => events1.push('C'), 15);

    await sleep(70);
    expect(events1).toEqual(['A', 'C', 'D']);
    pool1.clearAll();

    // 2. Re-entrant clearAll() stops remaining expired entries in the same tick
    const pool2 = new CoalescedTimeoutPool();
    const events2: string[] = [];
    pool2.schedule(() => {
      events2.push('first');
      pool2.clearAll();
    }, 15);
    pool2.schedule(() => events2.push('second'), 15);

    await sleep(50);
    expect(events2).toEqual(['first']);
    pool2.clearAll();

    // 3. Throwing callback still re-arms remaining entries via finally
    const origSetTimeout = globalThis.setTimeout;
    const origClearTimeout = globalThis.clearTimeout;
    const queuedTicks: Array<() => void> = [];
    globalThis.setTimeout = ((fn: () => void) => {
      queuedTicks.push(fn);
      return queuedTicks.length as unknown as ReturnType<typeof setTimeout>;
    }) as typeof setTimeout;
    globalThis.clearTimeout = (() => {}) as typeof clearTimeout;

    try {
      const pool3 = new CoalescedTimeoutPool();
      const events3: string[] = [];
      const past = performance.now() - 20;
      pool3.schedule(
        () => {
          events3.push('boom');
          throw new Error('intentional tick error');
        },
        10,
        past
      );
      pool3.schedule(() => events3.push('survivor'), 10, past);

      expect(queuedTicks.length).toBe(1);
      expect(() => queuedTicks[0]()).toThrow('intentional tick error');
      // finally re-armed a second timer for the surviving entry
      expect(queuedTicks.length).toBe(2);
      queuedTicks[1]();
      expect(events3).toEqual(['boom', 'survivor']);
      pool3.clearAll();
    } finally {
      globalThis.setTimeout = origSetTimeout;
      globalThis.clearTimeout = origClearTimeout;
    }
  });

  test('handles Infinity, <= 0, > 2^31-1, NaN, and non-number delays', async () => {
    const pool = new CoalescedTimeoutPool();
    const fired: string[] = [];

    expect(() => pool.schedule(() => {}, Number.NaN)).toThrow(TypeError);
    expect(() => pool.schedule(() => {}, '10' as unknown as number)).toThrow(TypeError);
    expect(() => pool.schedule(() => {}, undefined as unknown as number)).toThrow(TypeError);

    const inf = pool.schedule(() => fired.push('inf'), Number.POSITIVE_INFINITY);
    expect(inf.ref()).toBe(inf);
    expect(inf.unref()).toBe(inf);
    inf.clear();

    const longHandle = pool.schedule(() => fired.push('long'), 2 ** 31 + 10_000);
    pool.schedule(() => fired.push('zero'), 0);
    pool.schedule(() => fired.push('neg'), -25);

    await sleep(50);
    expect(fired).toEqual(['zero', 'neg']);
    longHandle.clear();
    pool.clearAll();
  });

  test('arms from remaining deadline when given a stale now timestamp (no overshoot)', async () => {
    const pool = new CoalescedTimeoutPool();
    const started = performance.now();
    let firedAt = 0;

    // Stale `now` 80 ms in the past with 100 ms delay => should fire in ~20 ms, NOT ~100 ms
    pool.schedule(
      () => {
        firedAt = performance.now();
      },
      100,
      started - 80
    );

    await sleep(65);
    expect(firedAt).toBeGreaterThan(0);
    expect(firedAt - started).toBeLessThan(65);

    // Already-past deadline (`now` 120 ms ago with 100 ms delay) fires immediately
    let expiredFiredAt = 0;
    const t2 = performance.now();
    pool.schedule(
      () => {
        expiredFiredAt = performance.now();
      },
      100,
      t2 - 120
    );
    await sleep(35);
    expect(expiredFiredAt).toBeGreaterThan(0);
    expect(expiredFiredAt - t2).toBeLessThan(35);
    pool.clearAll();
  });

  test('coalesces pipelined schedules to one native timer and leaves 0 timers after microtask cleanup', async () => {
    const origSetTimeout = globalThis.setTimeout;
    const origClearTimeout = globalThis.clearTimeout;
    const active = new Set<ReturnType<typeof setTimeout>>();
    let created = 0;

    globalThis.setTimeout = ((...args: Parameters<typeof setTimeout>) => {
      created += 1;
      const id = origSetTimeout(...args);
      active.add(id);
      return id;
    }) as typeof setTimeout;
    globalThis.clearTimeout = ((id?: ReturnType<typeof setTimeout>) => {
      if (id !== undefined) active.delete(id);
      origClearTimeout(id);
    }) as typeof clearTimeout;

    try {
      const pool = new CoalescedTimeoutPool();
      const handles = [
        pool.schedule(() => {}, 5_000),
        pool.schedule(() => {}, 5_000),
        pool.schedule(() => {}, 5_000),
      ];
      expect(created).toBe(1);
      expect(active.size).toBe(1);

      for (const h of handles) h.clear();
      // Single deferred microtask clears the idle timer before the event-loop turn ends
      await Promise.resolve();
      expect(active.size).toBe(0);
    } finally {
      globalThis.setTimeout = origSetTimeout;
      globalThis.clearTimeout = origClearTimeout;
    }
  });
});

describe('SocketCork', () => {
  test('coalesces < 64 KiB writes into one cork and uncorks on microtask flush', async () => {
    const pair = await openLoopbackPair();
    const cork = new SocketCork();

    cork.beforeWrite(pair.client, 128);
    pair.client.write(Buffer.alloc(128, 1));
    cork.afterWrite(pair.client);

    cork.beforeWrite(pair.client, 256);
    pair.client.write(Buffer.alloc(256, 2));
    cork.afterWrite(pair.client);

    expect(pair.client.writableCorked).toBe(1);
    expect(pair.client.writableLength).toBe(384);

    await Promise.resolve();
    expect(pair.client.writableCorked).toBe(0);

    const deadline = Date.now() + 2_000;
    while (pair.receivedBytes() < 384 && Date.now() < deadline) {
      await sleep(5);
    }
    expect(pair.receivedBytes()).toBe(384);
  });

  test('flushes immediately at >= 64 KiB threshold and skips corking when already over threshold', async () => {
    const pair = await openLoopbackPair();
    const cork = new SocketCork();

    cork.beforeWrite(pair.client, 1024);
    expect(pair.client.writableCorked).toBe(1);
    pair.client.write(Buffer.alloc(64 * 1024, 3));
    expect(pair.client.writableLength).toBeGreaterThanOrEqual(64 * 1024);
    cork.afterWrite(pair.client);
    expect(pair.client.writableCorked).toBe(0);

    await Promise.resolve();
    expect(pair.client.writableCorked).toBe(0);

    // Oversized single write skips corking entirely
    cork.beforeWrite(pair.client, 64 * 1024);
    expect(pair.client.writableCorked).toBe(0);
  });

  test('resets cleanly on socket swap and explicit reset()', async () => {
    const pairA = await openLoopbackPair();
    const pairB = await openLoopbackPair();
    const cork = new SocketCork();

    cork.beforeWrite(pairA.client, 64);
    expect(pairA.client.writableCorked).toBe(1);

    // Swapping socket drops sockA and corks sockB
    cork.beforeWrite(pairB.client, 64);
    expect(pairB.client.writableCorked).toBe(1);

    await Promise.resolve();
    expect(pairA.client.writableCorked).toBe(1);
    expect(pairB.client.writableCorked).toBe(0);
    pairA.client.uncork();

    // Explicit reset prevents microtask from uncorking
    cork.beforeWrite(pairB.client, 64);
    expect(pairB.client.writableCorked).toBe(1);
    cork.reset();
    await Promise.resolve();
    expect(pairB.client.writableCorked).toBe(1);
    pairB.client.uncork();
  });

  test('ignores destroyed or ended real sockets cleanly on uncork()', async () => {
    const errors: Array<{ sock: Socket; message: string }> = [];
    const cork = new SocketCork((sock, err) => errors.push({ sock, message: err.message }));

    // 1. Destroyed socket before microtask flush does not throw or emit onError
    const pair1 = await openLoopbackPair();
    cork.beforeWrite(pair1.client, 64);
    pair1.client.write(Buffer.alloc(64, 1));
    pair1.client.destroy();
    await Promise.resolve();
    expect(errors.length).toBe(0);

    // 2. Ended socket before microtask flush does not throw or emit onError
    const pair2 = await openLoopbackPair();
    cork.beforeWrite(pair2.client, 64);
    pair2.client.end();
    await Promise.resolve();
    expect(errors.length).toBe(0);
  });

  test('Connection pipelines real Ping commands and tears down with telemetry error when peer resets', async () => {
    // 1. Happy path over real createTcpServer
    const qm = new QueueManager();
    const tcpServer = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const okConn = new Connection({
      host: '127.0.0.1',
      port: tcpServer.server.port,
    });
    try {
      await okConn.connect();
      const pongs = await Promise.all([okConn.ping(), okConn.ping(), okConn.ping()]);
      expect(pongs).toEqual([true, true, true]);
    } finally {
      okConn.close();
      tcpServer.stop();
      qm.shutdown();
    }

    // 2. Peer abruptly resets TCP socket -> Connection reports telemetry error and rejects in-flight call
    const telemetryErrors: Array<{ operation: string; errorType: string; code?: string }> = [];
    let peer!: Socket;
    let resolvePeer!: () => void;
    const peerReady = new Promise<void>((resolve) => {
      resolvePeer = resolve;
    });
    const rawServer = net.createServer((sock) => {
      peer = sock;
      sock.on('error', () => {});
      resolvePeer();
    });
    await new Promise<void>((resolve) => rawServer.listen(0, '127.0.0.1', resolve));
    const port = (rawServer.address() as net.AddressInfo).port;

    const conn = new Connection({
      host: '127.0.0.1',
      port,
      onTelemetry: (event) => {
        if (event.type === 'error') {
          telemetryErrors.push({
            operation: event.operation,
            errorType: event.errorType,
            code: event.code,
          });
        }
      },
    });
    try {
      await Promise.all([conn.connect(), peerReady]);
      const callPromise = conn.call({ cmd: 'Ping' });
      peer.resetAndDestroy();
      await expect(callPromise).rejects.toBeInstanceOf(ConnectionClosedError);
      expect(telemetryErrors.length).toBeGreaterThanOrEqual(1);
    } finally {
      conn.close();
      peer?.destroy();
      await new Promise<void>((resolve) => rawServer.close(() => resolve()));
    }
  });
});

describe('encodeFramedClientMessagePack & slab guards', () => {
  test('extraReqId replaces/deduplicates existing command.reqId without mutating caller command', () => {
    const command = { cmd: 'Ping', reqId: 'old-req-id', extra: 42 };
    const frame = encodeClientFrame(command, 'new-req-99');

    // Caller object must remain untouched
    expect(command.reqId).toBe('old-req-id');

    const payloadLen = ((frame[0] << 24) | (frame[1] << 16) | (frame[2] << 8) | frame[3]) >>> 0;
    expect(payloadLen).toBe(frame.byteLength - 4);
    const decoded = decodeMessagePack<Record<string, unknown>>(frame.subarray(4));
    expect(decoded).toEqual({ cmd: 'Ping', extra: 42, reqId: 'new-req-99' });

    // Confirm wire map header declares exact 3 entries (fixmap 0x83), not 4
    expect(frame[4]).toBe(0x83);
  });

  test('rejects oversized Array, Set, and Map BEFORE iterating elements or growing slab', () => {
    // 1. Sparse oversized Array (> MAX_FRAME_SIZE) rejects instantaneously without iterating
    const hugeSparseArray: unknown[] = [];
    hugeSparseArray.length = MAX_FRAME_SIZE + 100;
    const t0 = performance.now();
    expect(() => encodeClientFrame({ cmd: 'PUSH', data: hugeSparseArray })).toThrow(
      SerializationError
    );
    expect(performance.now() - t0).toBeLessThan(100);

    // 2. Oversized Set rejects before [Symbol.iterator] is entered
    class SpySet<T> extends Set<T> {
      iterated = false;
      override get size(): number {
        return 2_000;
      }
      override [Symbol.iterator](): SetIterator<T> {
        this.iterated = true;
        return super[Symbol.iterator]();
      }
    }
    const spySet = new SpySet<number>();
    expect(() => encodeFramedClientMessagePack(spySet, 1024)).toThrow(RangeError);
    expect(spySet.iterated).toBe(false);

    // 3. Oversized Map rejects before [Symbol.iterator] is entered (len * 2 > limit)
    class SpyMap<K, V> extends Map<K, V> {
      iterated = false;
      override get size(): number {
        return 600; // 600 * 2 = 1200 > 1024
      }
      override [Symbol.iterator](): MapIterator<[K, V]> {
        this.iterated = true;
        return super[Symbol.iterator]();
      }
    }
    const spyMap = new SpyMap<string, number>();
    expect(() => encodeFramedClientMessagePack(spyMap, 1024)).toThrow(RangeError);
    expect(spyMap.iterated).toBe(false);

    // 4. Shared slab resets cleanly after throw — subsequent valid frames decode intact
    const valid = encodeClientFrame({ cmd: 'Ping' }, 'after-throw');
    const decoded = decodeMessagePack<Record<string, unknown>>(valid.subarray(4));
    expect(decoded).toEqual({ cmd: 'Ping', reqId: 'after-throw' });
    expect(encodeFramedMessagePack({ ok: true }).byteLength).toBeGreaterThan(4);
  });

  test('writeRaw and ensureRoom enforce limit upfront and clamp growth without overshoot', () => {
    // writeRaw rejects before growing slab
    const rawState = makeEncoderState(64);
    rawState.limit = 128;
    expect(() => writeRaw(rawState, new Uint8Array(200))).toThrow(RangeError);
    expect(rawState.buf.byteLength).toBe(64);

    // ensureRoom rejects at exact used === limit before allocating
    const atLimit = makeEncoderState(100);
    atLimit.limit = 100;
    atLimit.pos = 100;
    expect(() => ensureRoom(atLimit, 1)).toThrow(RangeError);
    expect(atLimit.buf.byteLength).toBe(100);

    // ensureRoom clamps nextSize to s.limit when targetMin <= s.limit (no 1.5x/2x overshoot)
    const clampState = makeEncoderState(64);
    clampState.limit = 100;
    clampState.pos = 64;
    ensureRoom(clampState, 20); // targetMin = 84 <= 100; naive 2x would allocate 128
    expect(clampState.buf.byteLength).toBe(100);
  });
});
