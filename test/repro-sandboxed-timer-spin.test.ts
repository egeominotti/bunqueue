/**
 * Repro: SandboxedWorker durations that the runtime rewrites to about 1 ms.
 *
 * Bun and Node.js arm setTimeout/setInterval after ~1 ms when the delay is NaN,
 * ±Infinity, negative or above 2^31 - 1 ms, and Bun.sleep resolves NaN, negative, 0
 * and sub-millisecond delays at once. Before the fix:
 *
 * 1. runtime/dispatch.ts: a `timeout` of Infinity or above the limit failed every
 *    job after ~1 ms (a per-job path).
 * 2. runtime/lifecycle.ts: `autoStartPollMs` had no guard, so the idle watch sent a
 *    Count request about 870 times per second.
 * 3. runtime/recovery.ts: a NaN `heartbeatInterval` slipped past the `<= 0` guard and
 *    the heartbeat interval spun.
 * 4. runtime/pool.ts: a NaN or negative `pollInterval` made Bun.sleep resolve at once,
 *    so the pull loop ran hot whenever every thread was busy.
 */

import { afterAll, afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { SandboxedWorker, type SandboxedWorkerOptions } from '../src/client/sandboxed';
import { getSharedPool, releaseSharedPool } from '../src/client/tcpPool';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { installFakeTimers, restoreTimers } from './shared-timers-support';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

const realSetTimeout = globalThis.setTimeout;
const realNow = performance.now.bind(performance);
const realDateNow = Date.now.bind(Date);

/** About 34.7 days: above the 2^31 - 1 ms (24.8 days) native timer limit. */
const LONG = 3_000_000_000;

let dir = '';
let noopProcessor = '';
let blockingProcessor = '';
const cleanups: Array<() => Promise<void> | void> = [];

beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), 'bunqueue-sandboxed-timer-spin-'));
  noopProcessor = join(dir, 'noop.ts');
  blockingProcessor = join(dir, 'blocking.ts');
  writeFileSync(noopProcessor, 'export default async () => "ok";\n');
  writeFileSync(blockingProcessor, 'export default async () => new Promise(() => {});\n');
});

afterEach(async () => {
  restoreTimers();
  while (cleanups.length > 0) await cleanups.pop()!();
});

afterAll(() => {
  rmSync(dir, { recursive: true, force: true });
});

async function until(check: () => boolean, label: string, timeoutMs = 4_000): Promise<void> {
  const deadline = realNow() + timeoutMs;
  while (!check()) {
    if (realNow() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => realSetTimeout(resolve, 2));
  }
}

async function realPause(ms: number): Promise<void> {
  await new Promise((resolve) => realSetTimeout(resolve, ms));
}

function createEmbeddedManager(): QueueManager {
  const manager = new QueueManager();
  cleanups.push(() => manager.shutdown());
  return manager;
}

function createTcpProxyBroker(
  onRequest: (cmd: string, payload: Record<string, unknown>) => ProxyAction
) {
  const manager = createEmbeddedManager();
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  cleanups.push(() => server.stop());
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd, payload) => onRequest(cmd, payload),
  });
  cleanups.push(() => proxy.stop());
  const connection = {
    host: '127.0.0.1',
    port: proxy.port,
    poolSize: 1,
    pingInterval: 0,
    commandTimeout: Infinity,
  };
  return { manager, server, proxy, connection };
}

function expectRejectedConstructor(options: SandboxedWorkerOptions, option: string): void {
  let thrown: unknown;
  try {
    const worker = new SandboxedWorker('spin-invalid', options);
    cleanups.push(() => worker.stop(true));
  } catch (error) {
    thrown = error;
  }
  expect(thrown).toBeInstanceOf(RangeError);
  expect((thrown as Error).message).toStartWith(`SandboxedWorker: ${option} must be`);
}

describe('timeout (defect 1, per job)', () => {
  for (const timeout of [LONG, Infinity]) {
    test(`timeout ${timeout} does not time the job out after about 1 ms`, async () => {
      const manager = createEmbeddedManager();
      const job = await manager.push('spin-timeout-no-early', { data: {}, maxAttempts: 1 });
      const worker = new SandboxedWorker('spin-timeout-no-early', {
        manager,
        processor: blockingProcessor,
        timeout,
        heartbeatInterval: 0,
        skipStalledCheck: true,
        autoRestart: false,
      });
      cleanups.push(() => worker.stop(true));
      let active = 0;
      const failures: string[] = [];
      worker.on('active', () => active++);
      worker.on('failed', (_job, err) => failures.push(err.message));

      await worker.start();
      await until(() => active === 1, 'blocking job to become active');
      await Bun.sleep(50);
      expect(failures).toEqual([]);
      expect(await manager.getJobState(job.id)).toBe('active');
    });
  }

  test('a timeout above the limit fires exactly when due, through in-range timers', async () => {
    const manager = createEmbeddedManager();
    const worker = new SandboxedWorker('spin-timeout-long', {
      manager,
      processor: blockingProcessor,
      timeout: LONG,
      pollInterval: 2 * LONG,
      heartbeatInterval: 0,
      skipStalledCheck: true,
      autoRestart: false,
    });
    cleanups.push(() => worker.stop(true));
    let active = 0;
    const failures: string[] = [];
    worker.on('active', () => active++);
    worker.on('failed', (_job, err) => failures.push(err.message));

    await worker.start();
    const timers = installFakeTimers();
    const job = await manager.push('spin-timeout-long', { data: {}, maxAttempts: 1 });
    await until(() => active === 1, 'blocking job to become active');
    expect(timers.invalid).toEqual([]);
    timers.advance(LONG - 1);
    await realPause(15);
    expect(failures).toEqual([]);
    timers.advance(1);
    await until(() => failures.length === 1, 'job timeout failure');
    expect(failures).toEqual([`Job timed out after ${LONG}ms`]);
    expect(await manager.getJobState(job.id)).toBe('failed');
  });

  test('an in-range timeout is one native timer with exactly that delay', async () => {
    const manager = createEmbeddedManager();
    const worker = new SandboxedWorker('spin-timeout-in-range', {
      manager,
      processor: blockingProcessor,
      timeout: 30_000,
      pollInterval: 2 * LONG,
      heartbeatInterval: 0,
      skipStalledCheck: true,
      autoRestart: false,
    });
    cleanups.push(() => worker.stop(true));

    await worker.start();
    const timers = installFakeTimers();
    let delaysAtActive: number[] | null = null;
    worker.on('active', () => {
      delaysAtActive = [...timers.delays()];
    });
    await manager.push('spin-timeout-in-range', { data: {} });
    await until(() => delaysAtActive !== null, 'job to become active');
    expect(delaysAtActive!).toEqual([30_000]);
  });

  test('timeout 0 still disables the per-job timer (documented)', async () => {
    const manager = createEmbeddedManager();
    const worker = new SandboxedWorker('spin-timeout-disabled', {
      manager,
      processor: blockingProcessor,
      timeout: 0,
      pollInterval: 2 * LONG,
      heartbeatInterval: 0,
      skipStalledCheck: true,
      autoRestart: false,
    });
    cleanups.push(() => worker.stop(true));

    await worker.start();
    const timers = installFakeTimers();
    let delaysAtActive: number[] | null = null;
    worker.on('active', () => {
      delaysAtActive = [...timers.delays()];
    });
    await manager.push('spin-timeout-disabled', { data: {} });
    await until(() => delaysAtActive !== null, 'job to become active');
    expect(delaysAtActive!).toEqual([]);
  });
});

describe('autoStartPollMs (defect 2)', () => {
  test('autoStartPollMs NaN is rejected instead of flooding Count', () => {
    const manager = createEmbeddedManager();
    expectRejectedConstructor(
      { manager, processor: noopProcessor, autoStart: true, autoStartPollMs: NaN },
      'autoStartPollMs'
    );
  });

  test('a long autoStartPollMs is honoured instead of polling every ~1 ms', async () => {
    let counts = 0;
    const { connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'GetJobCounts') counts++;
      if (cmd === 'PULL' || cmd === 'PULLB') return { reply: { ok: true, job: null } };
      return 'forward';
    });
    const worker = new SandboxedWorker('spin-autostart-long', {
      processor: noopProcessor,
      connection,
      idleTimeout: 10,
      autoStart: true,
      autoStartPollMs: LONG,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let closed = false;
    worker.on('closed', () => {
      closed = true;
    });
    await worker.start();
    await until(() => closed && !worker.isRunning(), 'idle stop into autoStart watch');
    await Bun.sleep(60);
    expect(counts).toBe(0);
  });

  test('the idle watch polls exactly every autoStartPollMs, through in-range timers', async () => {
    let counts = 0;
    let timers: ReturnType<typeof installFakeTimers> | undefined;
    const { connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'GetJobCounts') counts++;
      if (cmd === 'PULL' || cmd === 'PULLB') {
        if (!timers) {
          const wall = realDateNow();
          timers = installFakeTimers();
          timers.clock.wall = wall + 200;
        }
        return { reply: { ok: true, job: null } };
      }
      return 'forward';
    });
    const worker = new SandboxedWorker('spin-autostart-chunked', {
      processor: noopProcessor,
      connection,
      idleTimeout: 50,
      autoStart: true,
      autoStartPollMs: LONG,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let closed = false;
    worker.on('closed', () => {
      closed = true;
    });
    await worker.start();
    await until(() => closed && !worker.isRunning() && timers !== undefined, 'idle stop');
    expect(timers!.invalid).toEqual([]);
    timers!.advance(LONG - 1);
    await realPause(15);
    expect(counts).toBe(0);
    timers!.advance(1);
    await until(() => counts === 1, 'first autoStart watch Count request');
  });
});

describe('heartbeatInterval (defect 3)', () => {
  test('heartbeatInterval NaN is rejected instead of spinning', () => {
    const manager = createEmbeddedManager();
    expectRejectedConstructor(
      { manager, processor: noopProcessor, heartbeatInterval: NaN },
      'heartbeatInterval'
    );
  });

  test('a long heartbeatInterval is honoured instead of beating every ~1 ms', async () => {
    let heartbeats = 0;
    const { manager, connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'JobHeartbeat' || cmd === 'JobHeartbeatB') heartbeats++;
      return 'forward';
    });
    await manager.push('spin-hb-long-real', { data: {} });
    const worker = new SandboxedWorker('spin-hb-long-real', {
      processor: blockingProcessor,
      connection,
      timeout: 0,
      heartbeatInterval: LONG,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let active = 0;
    worker.on('active', () => active++);
    await worker.start();
    await until(() => active === 1, 'blocking job to become active');
    await Bun.sleep(60);
    expect(heartbeats).toBe(0);
  });

  test('a long heartbeatInterval beats once per period, through in-range timers', async () => {
    let heartbeats = 0;
    const { manager, connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'JobHeartbeat' || cmd === 'JobHeartbeatB') heartbeats++;
      return 'forward';
    });
    await manager.push('spin-hb-chunked', { data: {} });
    const warmPool = getSharedPool(connection);
    cleanups.push(() => releaseSharedPool(warmPool));
    await warmPool.connect();

    const wall = realDateNow();
    const timers = installFakeTimers();
    timers.clock.wall = wall;
    const worker = new SandboxedWorker('spin-hb-chunked', {
      processor: blockingProcessor,
      connection,
      timeout: 0,
      pollInterval: 2 * LONG,
      heartbeatInterval: LONG,
      lockDuration: 10 * LONG,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let active = 0;
    let renewed = 0;
    worker.on('active', () => active++);
    worker.on('locksRenewed', () => renewed++);

    await worker.start();
    await until(() => active === 1, 'blocking job to become active');
    expect(timers.invalid).toEqual([]);
    timers.advance(LONG - 1);
    await realPause(15);
    expect(heartbeats).toBe(0);
    timers.advance(1);
    await until(() => heartbeats === 1 && renewed === 1, 'first heartbeat renewal');
    timers.advance(LONG);
    await until(() => heartbeats === 2 && renewed === 2, 'second heartbeat renewal');
  });

  test.each([0, -1, -Infinity])('heartbeatInterval %p still disables heartbeats', async (value) => {
    let heartbeats = 0;
    const { manager, connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'JobHeartbeat' || cmd === 'JobHeartbeatB') heartbeats++;
      return 'forward';
    });
    await manager.push('spin-hb-disabled', { data: {} });
    const warmPool = getSharedPool(connection);
    cleanups.push(() => releaseSharedPool(warmPool));
    await warmPool.connect();

    const wall = realDateNow();
    const timers = installFakeTimers();
    timers.clock.wall = wall;
    const worker = new SandboxedWorker('spin-hb-disabled', {
      processor: blockingProcessor,
      connection,
      timeout: 0,
      pollInterval: 2 * LONG,
      heartbeatInterval: value,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let active = 0;
    worker.on('active', () => active++);
    await worker.start();
    await until(() => active === 1, 'blocking job to become active');
    expect(timers.armed.filter((entry) => entry.kind === 'interval')).toEqual([]);
    expect(heartbeats).toBe(0);
  });
});

describe('pollInterval (defect 4)', () => {
  test('pollInterval NaN is rejected instead of running the pull loop hot', () => {
    const manager = createEmbeddedManager();
    expectRejectedConstructor(
      { manager, processor: noopProcessor, pollInterval: NaN },
      'pollInterval'
    );
  });

  test('the pull loop sleeps pollInterval between passes while every thread is busy', async () => {
    const manager = createEmbeddedManager();
    await manager.push('spin-poll-busy', { data: {} });
    const worker = new SandboxedWorker('spin-poll-busy', {
      manager,
      processor: blockingProcessor,
      concurrency: 1,
      pollInterval: 20,
      timeout: 0,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let active = 0;
    worker.on('active', () => active++);
    await worker.start();
    await until(() => active === 1, 'blocking job to occupy the only thread');

    let passes = 0;
    const origSetTimeout = globalThis.setTimeout;
    const started = performance.now();
    globalThis.setTimeout = ((fn: () => void, ms?: number, ...args: unknown[]) => {
      if (ms === 20) passes++;
      return origSetTimeout(fn, ms, ...args);
    }) as typeof setTimeout;
    let elapsed = 0;
    try {
      await new Promise((resolve) => origSetTimeout(resolve, 200));
      elapsed = performance.now() - started;
    } finally {
      globalThis.setTimeout = origSetTimeout;
    }
    await worker.stop(true);
    // One pass per 20 ms wait; a hot loop would make thousands.
    expect(passes).toBeGreaterThanOrEqual(2);
    expect(passes).toBeLessThanOrEqual(Math.ceil(elapsed / 20) + 2);
  });

  test('a long pollInterval is honoured, and stop() does not wait it out', async () => {
    const manager = createEmbeddedManager();
    await manager.push('spin-poll-long', { data: {} });
    const worker = new SandboxedWorker('spin-poll-long', {
      manager,
      processor: blockingProcessor,
      concurrency: 1,
      pollInterval: LONG,
      timeout: 0,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let active = 0;
    worker.on('active', () => active++);
    await worker.start();
    await until(() => active === 1, 'blocking job to occupy the only thread');

    await Bun.sleep(40);
    const outcome = await Promise.race([
      worker.stop(true).then(() => 'stopped'),
      Bun.sleep(1_000).then(() => 'stop() still waiting after 1 s'),
    ]);
    expect(outcome).toBe('stopped');
  });

  test('the poll sleep hands native timers only in-range delays (portable runtime)', async () => {
    // bunqueue-client maps Bun.sleep to a native setTimeout on Node.js and Deno.
    const manager = createEmbeddedManager();
    const worker = new SandboxedWorker('spin-poll-portable', {
      manager,
      processor: blockingProcessor,
      concurrency: 1,
      pollInterval: LONG,
      timeout: 0,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let active = 0;
    worker.on('active', () => active++);
    await worker.start();

    const timers = installFakeTimers();
    await manager.push('spin-poll-portable', { data: {} });
    await until(() => active === 1 && timers.armed.length >= 1, 'poll sleep timer armed');
    await realPause(10);
    expect(timers.invalid).toEqual([]);
  });
});
