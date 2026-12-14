/**
 * Repro: SandboxedWorker lifecycle defects (real worker threads, real broker).
 *
 * 1. `concurrency` was unvalidated: start() asked for an endless number of threads
 *    under Infinity, and 1 under NaN. Both throw now; a finite value keeps the thread
 *    count 2.9.10 started (rounded up, at least 1).
 * 2. stop() was not idempotent: every call released the shared TCP pool again, so a
 *    second stop() closed the connections of the pool's other users.
 * 3. A user stop() did not win over the idle watch: a stop() during the idle stop's
 *    drain was followed by the watch being armed, and a watch check (or the restart
 *    it began) in flight during stop() still restarted the pool.
 * 4. The idle watch sent a Count every autoStartPollMs even while the previous one
 *    was still in flight, so a slow broker accumulated requests.
 */

import { afterAll, afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { SandboxedWorker, type SandboxedWorkerOptions } from '../src/client/sandboxed';
import { getSharedPool, releaseSharedPool, type TcpConnectionPool } from '../src/client/tcpPool';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { waitUntil } from './docs-guide-support';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

let dir = '';
let processor = '';
let gatedProcessor = '';
let slowLoadProcessor = '';
const cleanups: Array<() => Promise<void> | void> = [];
const pools: TcpConnectionPool[] = [];

beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), 'bunqueue-sandboxed-lifecycle-'));
  processor = join(dir, 'processor.ts');
  gatedProcessor = join(dir, 'gated-processor.ts');
  slowLoadProcessor = join(dir, 'slow-load-processor.ts');
  writeFileSync(processor, 'export default async () => "ok";\n');
  writeFileSync(
    gatedProcessor,
    `export default async (job: { data?: { gateUrl?: string } }) => {
  if (job.data?.gateUrl) {
    const res = await fetch(job.data.gateUrl);
    await res.text();
  }
  return "ok";
};\n`
  );
  writeFileSync(
    slowLoadProcessor,
    `await Bun.sleep(90);
export default async () => "ok";\n`
  );
});

afterEach(async () => {
  while (cleanups.length > 0) await cleanups.pop()!();
  for (const pool of pools.splice(0)) pool.close();
});

afterAll(() => {
  rmSync(dir, { recursive: true, force: true });
});

function createManager(): QueueManager {
  const manager = new QueueManager();
  cleanups.push(() => manager.shutdown());
  return manager;
}

function startHttpGate(): { url: string; waiting: () => number; release: () => void } {
  const waiters: Array<() => void> = [];
  let released = false;
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    fetch() {
      if (released) return new Response('ok');
      return new Promise<Response>((resolve) => {
        waiters.push(() => resolve(new Response('ok')));
      });
    },
  });
  const release = () => {
    released = true;
    for (const wake of waiters.splice(0)) wake();
  };
  cleanups.push(() => {
    release();
    server.stop(true);
  });
  return { url: `${server.url.origin}/wait`, waiting: () => waiters.length, release };
}

function startTcpProxyBroker(
  onRequest?: (cmd: string, payload: Record<string, unknown>) => ProxyAction,
  onResponse?: (payload: Record<string, unknown>) => ProxyAction
) {
  const manager = createManager();
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  cleanups.push(() => server.stop());
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: onRequest ? (cmd, payload) => onRequest(cmd, payload) : undefined,
    onResponse: onResponse ? (payload) => onResponse(payload) : undefined,
  });
  cleanups.push(() => proxy.stop());
  const connection = {
    host: '127.0.0.1',
    port: proxy.port,
    poolSize: 1,
    pingInterval: 0,
    reconnectDelay: 10,
  };
  return { manager, server, proxy, connection };
}

function createWorker(
  queue: string,
  options: Omit<SandboxedWorkerOptions, 'processor'> & { processor?: string }
): SandboxedWorker {
  const created = new SandboxedWorker(queue, {
    processor: options.processor ?? processor,
    heartbeatInterval: 0,
    skipStalledCheck: true,
    ...options,
  });
  cleanups.push(() => created.stop(true));
  return created;
}

function tryCreateWorker(
  options: Omit<SandboxedWorkerOptions, 'processor'> & { processor?: string }
): SandboxedWorker | Error {
  try {
    return createWorker('sandboxed-conc', options);
  } catch (error) {
    return error as Error;
  }
}

/** A TCP connection nothing listens on: the pool is shared but never connects. */
function idleConnection(): { host: string; port: number; poolSize: number } {
  const listener = Bun.listen({ hostname: '127.0.0.1', port: 0, socket: { data() {} } });
  const port = listener.port;
  listener.stop(true);
  return { host: '127.0.0.1', port, poolSize: 3 };
}

/** The pool's other user, holding its own reference; closed in afterEach. */
function otherUser(connection: ReturnType<typeof idleConnection>): TcpConnectionPool {
  const pool = getSharedPool(connection);
  pools.push(pool);
  return pool;
}

describe('concurrency (issue 1)', () => {
  for (const value of [NaN, Infinity]) {
    test(`concurrency ${value} is rejected instead of starting a different thread count`, async () => {
      const manager = createManager();
      const created = tryCreateWorker({ manager, concurrency: value });
      if (created instanceof Error) {
        expect(created).toBeInstanceOf(RangeError);
        expect(created.message).toBe(
          `SandboxedWorker: concurrency must be a finite number of threads (got ${value})`
        );
        return;
      }
      throw new Error(`concurrency ${value} was unexpectedly accepted`);
    });
  }

  // 2.9.10 spawned slot 0, then `for (i = 1; i < concurrency; i++)`: kept, as the
  // thread count it started (test/repro-compat-client-sandboxed-autobatch.test.ts).
  test.each([
    [1, 1],
    [3, 3],
    [2.5, 3],
    [1.5, 2],
    [0, 1],
    [-1, 1],
    [-Infinity, 1],
    ['2', 2],
  ] as const)('concurrency %p starts %p real threads', async (value, threads) => {
    const manager = createManager();
    const created = createWorker('sandboxed-conc', { manager, concurrency: value as number });
    await created.start();
    expect(created.getStats().total).toBe(threads);
    expect(created.getStats().idle).toBe(threads);
  });

  test.each([
    [2 ** 53, RangeError],
    ['two', TypeError],
  ] as const)('concurrency %p throws %p', (value, kind) => {
    const manager = createManager();
    expect(() => createWorker('sandboxed-conc', { manager, concurrency: value as number })).toThrow(
      kind
    );
    expect(() => createWorker('sandboxed-conc', { manager, concurrency: value as number })).toThrow(
      'SandboxedWorker: concurrency must be a finite number of threads'
    );
  });

  test('a string is shown quoted', () => {
    const manager = createManager();
    expect(() =>
      createWorker('sandboxed-conc', { manager, concurrency: 'two' as unknown as number })
    ).toThrow('SandboxedWorker: concurrency must be a finite number of threads (got "two")');
  });

  test('null and undefined select the default of 1', async () => {
    const manager = createManager();
    const created = createWorker('sandboxed-conc', {
      manager,
      concurrency: null as unknown as number,
    });
    await created.start();
    expect(created.getStats().total).toBe(1);
  });
});

describe('stop() is idempotent (issue 2)', () => {
  test('a second stop() does not release the shared pool again', async () => {
    const connection = idleConnection();
    const other = otherUser(connection);
    const worker = new SandboxedWorker('sandboxed-pool-a', { processor, connection });
    await worker.stop();
    await worker.stop();
    expect(other.isClosed()).toBe(false);
    // The other user's reference is now the last one: releasing it closes the pool.
    releaseSharedPool(other);
    expect(other.isClosed()).toBe(true);
  });

  test('concurrent stop() calls release the shared pool once', async () => {
    const connection = idleConnection();
    const other = otherUser(connection);
    const worker = new SandboxedWorker('sandboxed-pool-b', { processor, connection });
    await Promise.all([worker.stop(), worker.stop(true), worker.stop()]);
    expect(other.isClosed()).toBe(false);
    releaseSharedPool(other);
    expect(other.isClosed()).toBe(true);
  });

  test('start() during a stop() waits for the teardown, then starts cleanly', async () => {
    const manager = createManager();
    const gate1 = startHttpGate();
    const created = createWorker('sandboxed-restart-during-stop', {
      manager,
      processor: gatedProcessor,
      heartbeatInterval: 40,
    });
    await manager.push('sandboxed-restart-during-stop', { data: { gateUrl: gate1.url } });
    await created.start();
    await waitUntil(() => gate1.waiting() === 1, 'job to occupy thread');

    const stopping = created.stop();
    const starting = created.start();
    gate1.release();
    await Promise.all([stopping, starting]);

    expect(created.isRunning()).toBe(true);
    expect(created.getStats()).toMatchObject({ total: 1, idle: 1, busy: 0 });

    // Confirm heartbeats are armed and active after restart.
    const gate2 = startHttpGate();
    let renewed = 0;
    created.on('locksRenewed', () => renewed++);
    await manager.push('sandboxed-restart-during-stop', { data: { gateUrl: gate2.url } });
    await waitUntil(() => renewed >= 1, 'heartbeat renewal after clean restart', 3_000);
    gate2.release();
  });

  test('stop(true) cuts short a graceful stop() that is draining', async () => {
    const manager = createManager();
    const gate = startHttpGate();
    const created = createWorker('sandboxed-force-cuts-graceful', {
      manager,
      processor: gatedProcessor,
    });
    await manager.push('sandboxed-force-cuts-graceful', { data: { gateUrl: gate.url } });
    await created.start();
    await waitUntil(() => gate.waiting() === 1, 'job to occupy thread');

    let gracefulDone = false;
    const graceful = created.stop().then(() => {
      gracefulDone = true;
    });
    await Bun.sleep(40);
    expect(gracefulDone).toBe(false);
    await created.stop(true);
    await graceful;
    expect(created.getStats().total).toBe(0);
  });

  test('closed is emitted once, by the first stop()', async () => {
    const manager = createManager();
    const created = createWorker('sandboxed-closed-once', { manager });
    await created.start();
    let closed = 0;
    created.on('closed', () => closed++);
    await created.stop();
    await created.stop();
    expect(closed).toBe(1);
  });
});

describe('a user stop() wins over the idle watch (issue 3)', () => {
  test('stop() during the idle stop drain leaves no watch armed', async () => {
    let counts = 0;
    let fastEmpty = false;
    const { manager, connection } = startTcpProxyBroker((cmd) => {
      if (cmd === 'GetJobCounts') counts++;
      if ((cmd === 'PULL' || cmd === 'PULLB') && fastEmpty) {
        return { reply: { ok: true, job: null } };
      }
      return 'forward';
    });
    const gate = startHttpGate();
    await manager.push('sandboxed-stop-during-idle-drain', { data: { gateUrl: gate.url } });

    const created = createWorker('sandboxed-stop-during-idle-drain', {
      processor: gatedProcessor,
      connection,
      concurrency: 2,
      autoStart: true,
      idleTimeout: 25,
      autoStartPollMs: 15,
    });
    let readyCount = 0;
    created.on('ready', () => readyCount++);

    await created.start();
    await waitUntil(() => gate.waiting() === 1, 'slot 0 to block on gated job');
    await Bun.sleep(40);
    // Let slot 1 receive an empty pull past idleTimeout so stopAndWatch() starts draining slot 0.
    fastEmpty = true;
    await waitUntil(() => !created.isRunning(), 'idle stop drain to begin', 3_000);

    const userStop = created.stop();
    gate.release();
    await userStop;
    await Bun.sleep(80);
    expect(counts).toBe(0);
    expect(readyCount).toBe(1);
    expect(created.isRunning()).toBe(false);
  });

  test('stop() while a watch check is in flight prevents the restart', async () => {
    let counts = 0;
    let fastEmpty = true;
    const { manager, connection } = startTcpProxyBroker((cmd) => {
      if (cmd === 'GetJobCounts') {
        counts++;
        return { delayMs: 120 };
      }
      if ((cmd === 'PULL' || cmd === 'PULLB') && fastEmpty) {
        return { reply: { ok: true, job: null } };
      }
      return 'forward';
    });
    const created = createWorker('sandboxed-stop-during-watch-check', {
      connection,
      autoStart: true,
      idleTimeout: 10,
      autoStartPollMs: 15,
    });
    let readyCount = 0;
    created.on('ready', () => readyCount++);

    await created.start();
    await waitUntil(() => !created.isRunning(), 'initial idle stop into watch', 3_000);
    fastEmpty = false;
    for (let i = 0; i < 3; i++) {
      await manager.push('sandboxed-stop-during-watch-check', { data: { i } });
    }
    await waitUntil(() => counts === 1, 'first Count request in flight', 3_000);
    await created.stop();
    // Wait past the 120 ms proxy delay so the waiting=3 reply arrives after stop().
    await Bun.sleep(180);
    expect(readyCount).toBe(1);
    expect(created.isRunning()).toBe(false);
    expect(created.getStats().total).toBe(0);
    expect(manager.getQueueJobCounts('sandboxed-stop-during-watch-check').waiting).toBe(3);
  });

  test('stop() during the restart leaves nothing running', async () => {
    let counts = 0;
    let fastEmpty = true;
    let triggerStop = false;
    let userStop: Promise<void> | null = null;
    const { manager, connection } = startTcpProxyBroker((cmd) => {
      if (cmd === 'GetJobCounts') {
        counts++;
        if (triggerStop && userStop === null) {
          // Stop mid-restart while slowLoadProcessor is still loading (~90 ms).
          setTimeout(() => {
            userStop ??= created.stop();
          }, 20);
        }
      }
      if ((cmd === 'PULL' || cmd === 'PULLB') && fastEmpty) {
        return { reply: { ok: true, job: null } };
      }
      return 'forward';
    });
    const created = createWorker('sandboxed-stop-during-restart', {
      processor: slowLoadProcessor,
      connection,
      autoStart: true,
      idleTimeout: 10,
      autoStartPollMs: 15,
      heartbeatInterval: 50,
    });
    let readyCount = 0;
    created.on('ready', () => readyCount++);

    await created.start();
    await waitUntil(() => !created.isRunning(), 'initial idle stop into watch', 3_000);
    fastEmpty = false;
    await manager.push('sandboxed-stop-during-restart', { data: { n: 1 } });
    triggerStop = true;

    await waitUntil(() => userStop !== null, 'restart and mid-restart user stop', 3_000);
    await userStop;
    const countsAfterStop = counts;
    await Bun.sleep(140);
    expect(readyCount).toBe(1);
    expect(created.isRunning()).toBe(false);
    expect(created.getStats().total).toBe(0);
    expect(counts).toBe(countsAfterStop);
  });
});

describe('the idle watch keeps at most one Count in flight (issue 4)', () => {
  test('a slow Count is not overlapped by the next poll', async () => {
    let calls = 0;
    let inFlight = 0;
    let maxInFlight = 0;
    let fastEmpty = true;
    const { connection } = startTcpProxyBroker(
      (cmd) => {
        if (cmd === 'GetJobCounts') {
          calls++;
          inFlight++;
          maxInFlight = Math.max(maxInFlight, inFlight);
          return { delayMs: 120 };
        }
        if ((cmd === 'PULL' || cmd === 'PULLB') && fastEmpty) {
          return { reply: { ok: true, job: null } };
        }
        return 'forward';
      },
      (payload) => {
        if (payload.counts !== undefined && inFlight > 0) {
          inFlight--;
        }
        return 'forward';
      }
    );

    const created = createWorker('sandboxed-watch-no-overlap', {
      connection,
      autoStart: true,
      idleTimeout: 10,
      autoStartPollMs: 15,
    });
    let readyCount = 0;
    created.on('ready', () => readyCount++);

    await created.start();
    await waitUntil(() => !created.isRunning(), 'initial idle stop into watch', 3_000);
    fastEmpty = false;

    await waitUntil(() => calls === 1, 'first Count request', 3_000);
    await Bun.sleep(70);
    expect(inFlight).toBe(1);
    expect(maxInFlight).toBe(1);
    expect(calls).toBe(1);

    await waitUntil(() => calls >= 2, 'second Count after first settles', 3_000);
    await Bun.sleep(50);
    expect(maxInFlight).toBe(1);
    expect(readyCount).toBe(1);
  });

  test('a failed Count frees the slot for the next poll', async () => {
    let calls = 0;
    let inFlight = 0;
    let maxInFlight = 0;
    let fastEmpty = true;
    const { connection } = startTcpProxyBroker((cmd) => {
      if (cmd === 'GetJobCounts') {
        calls++;
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        inFlight--;
        return 'drop';
      }
      if ((cmd === 'PULL' || cmd === 'PULLB') && fastEmpty) {
        return { reply: { ok: true, job: null } };
      }
      return 'forward';
    });

    const created = createWorker('sandboxed-watch-failed-count', {
      connection,
      autoStart: true,
      idleTimeout: 10,
      autoStartPollMs: 15,
    });
    let readyCount = 0;
    created.on('ready', () => readyCount++);

    await created.start();
    await waitUntil(() => !created.isRunning(), 'initial idle stop into watch', 3_000);
    fastEmpty = false;

    await waitUntil(() => calls >= 3, 'three retried Count requests after drops', 5_000);
    expect(maxInFlight).toBe(1);
    expect(readyCount).toBe(1);
    expect(created.isRunning()).toBe(false);
  });
});
