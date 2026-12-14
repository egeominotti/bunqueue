/**
 * Repro: SandboxedWorker resilience (real worker threads, real broker).
 *
 * 1. The pull loop had no error handling: one rejected pull (a TCP error, a broker
 *    refusal) or one failed thread respawn rejected the loop's promise, and the
 *    pool never pulled again. A refused TCP PULL was also read as an empty queue.
 * 2. A failed start() left `running` true with no pull loop, so a later start()
 *    did nothing; it kept its threads, wrapper and TCP pool reference; and an
 *    `autoStart` restart failure was swallowed, with the watch already cancelled.
 */

import { afterAll, afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { SandboxedWorker } from '../src/client/sandboxed';
import { createTcpOps } from '../src/client/sandboxed/queueOps';
import { TcpConnectionPool, getSharedPool, releaseSharedPool } from '../src/client/tcpPool';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { installFakeTimers, restoreTimers } from './shared-timers-support';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

type ReportedError = Error & { context?: string; consecutiveErrors?: number; queue?: string };

const realSetTimeout = globalThis.setTimeout;
const realNow = performance.now.bind(performance);
const realDateNow = Date.now.bind(Date);

let dir = '';
let processor = '';
const cleanups: Array<() => Promise<void> | void> = [];
const pools: TcpConnectionPool[] = [];

beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), 'bunqueue-sandboxed-resilience-'));
  processor = join(dir, 'processor.ts');
  writeFileSync(processor, 'export default async () => "ok";\n');
});

afterEach(async () => {
  restoreTimers();
  while (cleanups.length > 0) await cleanups.pop()!();
  for (const pool of pools.splice(0)) pool.close();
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

function captureConsoleError(): { lines: string[]; restore: () => void } {
  const lines: string[] = [];
  const original = console.error;
  console.error = (...args: unknown[]) => {
    lines.push(String(args[0]));
  };
  return {
    lines,
    restore: () => {
      console.error = original;
    },
  };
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

function createTcpProxyBroker(
  onRequest: (cmd: string, payload: Record<string, unknown>) => ProxyAction
) {
  const manager = new QueueManager();
  cleanups.push(() => manager.shutdown());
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

const summary = (errors: ReportedError[]) =>
  errors.map((error) => [error.message, error.context, error.consecutiveErrors]);

describe('the pull loop survives errors (defect 1)', () => {
  test('a pull error is reported and retried with the Worker backoff', async () => {
    let pulls = 0;
    let timers: ReturnType<typeof installFakeTimers> | undefined;
    const { manager, connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        if (!timers) {
          const wall = realDateNow();
          timers = installFakeTimers();
          timers.clock.wall = wall;
        }
        if (pulls <= 3) return { reply: { ok: false, error: 'Invalid queue name' } };
      }
      return 'forward';
    });
    await manager.push('sandboxed-probe', { data: { n: 1 } });

    const worker = new SandboxedWorker('sandboxed-probe', {
      processor,
      connection,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: ReportedError[] = [];
    let completed = 0;
    worker.on('error', (error) => errors.push(error));
    worker.on('completed', () => completed++);

    await worker.start();
    for (const [count, backoff] of [
      [1, 100],
      [2, 200],
      [3, 400],
    ]) {
      await until(
        () => errors.length === count && timers !== undefined && timers.armed.length >= count,
        `pull error ${count}`
      );
      expect(timers!.delays().at(-1)).toBe(backoff);
      timers!.advance(backoff);
    }
    await until(() => pulls >= 4 && completed === 1, 'pull and completion after the errors');
    expect(summary(errors)).toEqual([
      ['PULL refused by the broker: Invalid queue name', 'pull', 1],
      ['PULL refused by the broker: Invalid queue name', 'pull', 2],
      ['PULL refused by the broker: Invalid queue name', 'pull', 3],
    ]);
    expect(errors[0].queue).toBe('sandboxed-probe');
  });

  test('an answered pull, even an empty one, resets the backoff', async () => {
    let pulls = 0;
    let timers: ReturnType<typeof installFakeTimers> | undefined;
    const { connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        timers ??= installFakeTimers();
        if (pulls === 1) return { reply: { ok: false, error: 'err-a' } };
        if (pulls === 2) return { reply: { ok: false, error: 'err-b' } };
        if (pulls === 3) return { reply: { ok: true, job: null } };
        if (pulls === 4) return { reply: { ok: false, error: 'err-c' } };
        return 'hold';
      }
      return 'forward';
    });

    const worker = new SandboxedWorker('sandboxed-reset-backoff', {
      processor,
      connection,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: ReportedError[] = [];
    worker.on('error', (error) => errors.push(error));

    await worker.start();
    await until(() => errors.length === 1 && timers !== undefined, 'error a');
    timers!.advance(100);
    await until(() => errors.length === 2, 'error b');
    timers!.advance(200);
    await until(() => errors.length === 3, 'error c');
    expect(timers!.delays()).toEqual([100, 200, 100]);
    expect(summary(errors).map(([, , streak]) => streak)).toEqual([1, 2, 1]);
  });

  test('a refused TCP PULL is a pull error, not an empty queue', async () => {
    let pulls = 0;
    const { connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'PULL') {
        pulls++;
        if (pulls === 1) return { reply: { ok: false, error: 'Invalid queue name' } };
      }
      return 'forward';
    });
    const pool = new TcpConnectionPool({
      host: connection.host,
      port: connection.port,
      poolSize: 1,
    });
    cleanups.push(() => pool.close());
    await pool.connect();

    const ops = createTcpOps(pool);
    await expect(ops.pull('q', 'w', 1000)).rejects.toThrow(
      'PULL refused by the broker: Invalid queue name'
    );
    expect(await ops.pull('q', 'w', 10)).toEqual({ job: null, token: null });
  });

  test('a transient refusal is an empty pull: pollInterval, no backoff, not emitted', async () => {
    let pulls = 0;
    let timers: ReturnType<typeof installFakeTimers> | undefined;
    const { manager, connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        if (!timers) {
          const wall = realDateNow();
          timers = installFakeTimers();
          timers.clock.wall = wall;
        }
        if (pulls <= 2) return { reply: { ok: false, error: 'Rate limit exceeded' } };
      }
      return 'forward';
    });
    await manager.push('sandboxed-transient', { data: { n: 1 } });

    const log = captureConsoleError();
    cleanups.push(log.restore);
    const worker = new SandboxedWorker('sandboxed-transient', {
      processor,
      connection,
      pollInterval: 10,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let completed = 0;
    worker.on('completed', () => completed++);

    await worker.start();
    await until(() => timers !== undefined && timers.delays().length === 1, 'the first wait');
    timers!.advance(10);
    await until(() => timers!.delays().length === 2, 'the second wait');
    const refusalDelays = [...timers!.delays()];
    timers!.advance(10);
    await until(() => pulls >= 3 && completed === 1, 'pulls after the refusals');
    expect(refusalDelays).toEqual([10, 10]);
    expect(log.lines.filter((line) => line.includes('sandboxed-transient'))).toEqual([]);
  });

  test('a transient refusal is not reported, even to an attached listener (as on 2.9.10)', async () => {
    let pulls = 0;
    const { manager, connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        if (pulls === 1) return { reply: { ok: false, error: 'Rate limit exceeded' } };
      }
      return 'forward';
    });
    await manager.push('sandboxed-transient-listener', { data: { n: 1 } });

    const worker = new SandboxedWorker('sandboxed-transient-listener', {
      processor,
      connection,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: ReportedError[] = [];
    let completed = 0;
    worker.on('error', (error) => errors.push(error));
    worker.on('completed', () => completed++);

    await worker.start();
    await until(() => pulls >= 2 && completed === 1, 'a pull after the refusal');
    expect(errors).toEqual([]);
  });

  test('with no listener a permanent refusal is logged once, never emitted (it could end the process)', async () => {
    let pulls = 0;
    const { connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        return { reply: { ok: false, error: 'Invalid queue name' } };
      }
      return 'forward';
    });

    const log = captureConsoleError();
    cleanups.push(log.restore);
    const worker = new SandboxedWorker('sandboxed-probe', {
      processor,
      connection,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));

    await worker.start();
    await until(() => pulls >= 3, 'pulls after the refusal');
    expect(
      log.lines.filter((line) => line.includes('SandboxedWorker "sandboxed-probe"'))
    ).toHaveLength(1);
  });

  test('stop() ends the loop at once while it backs off', async () => {
    const { connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        return { reply: { ok: false, error: 'Invalid queue name' } };
      }
      return 'forward';
    });

    const worker = new SandboxedWorker('sandboxed-stop-backoff', {
      processor,
      connection,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: ReportedError[] = [];
    worker.on('error', (error) => errors.push(error));

    await worker.start();
    // The third error arms a 400 ms backoff.
    await until(() => errors.length === 3, 'three pull errors');
    const started = performance.now();
    await worker.stop();
    expect(performance.now() - started).toBeLessThan(150);
    expect(worker.isRunning()).toBe(false);
  });

  test('a failed thread respawn is reported and retried', async () => {
    const subDir = mkdtempSync(join(tmpdir(), 'bunqueue-flaky-respawn-'));
    cleanups.push(() => rmSync(subDir, { recursive: true, force: true }));
    const counterPath = join(subDir, 'loads.txt');
    const flakyProcessor = join(subDir, 'flaky.ts');
    writeFileSync(counterPath, '0');
    writeFileSync(
      flakyProcessor,
      `import { readFileSync, writeFileSync } from 'node:fs';
const stateFile = ${JSON.stringify(counterPath)};
const count = Number(readFileSync(stateFile, 'utf8'));
writeFileSync(stateFile, String(count + 1));
if (count === 2) throw new Error('processor module failed to load');
export default async (job: { data?: { gateUrl?: string; n?: number } }) => {
  if (job.data?.gateUrl) {
    const res = await fetch(job.data.gateUrl);
    await res.text();
  }
  return (job.data?.n ?? 0) + 1;
};\n`
    );

    let fastEmpty = true;
    const { manager, connection } = createTcpProxyBroker((cmd) => {
      if ((cmd === 'PULL' || cmd === 'PULLB') && fastEmpty) {
        return { reply: { ok: true, job: null } };
      }
      return 'forward';
    });

    const worker = new SandboxedWorker('sandboxed-flaky-respawn', {
      processor: flakyProcessor,
      connection,
      concurrency: 2,
      idleRecycleMs: 25,
      autoRestart: true,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: ReportedError[] = [];
    let completed = 0;
    worker.on('error', (error) => errors.push(error));
    worker.on('completed', () => completed++);

    await worker.start();
    // Wait until idleRecycleMs recycles the spare slot 1 while keeping slot 0 warm.
    await until(() => worker.getStats().recycled === 1, 'spare thread to be recycled', 3_000);
    fastEmpty = false;

    const gate = startHttpGate();
    await manager.push('sandboxed-flaky-respawn', { data: { gateUrl: gate.url } });
    await manager.push('sandboxed-flaky-respawn', { data: { n: 41 } });

    // Slot 0 picks up the gated job; awaiting a thread for job 2 respawns slot 1 (load #2 fails, load #3 succeeds).
    await until(() => completed >= 1, 'second job to complete after respawn retry', 5_000);
    gate.release();
    await until(() => completed === 2, 'gated job to complete', 3_000);

    const spawnErrors = errors.filter((error) => error.context === 'spawn');
    expect(spawnErrors.length).toBeGreaterThanOrEqual(1);
    expect(spawnErrors[0].message).toContain('processor module failed to load');
  });

  test('a job pulled for a thread that then fails to respawn is failed, not leaked', async () => {
    const subDir = mkdtempSync(join(tmpdir(), 'bunqueue-pull-then-dead-'));
    cleanups.push(() => rmSync(subDir, { recursive: true, force: true }));
    const exitingProcessor = join(subDir, 'exiting.ts');
    writeFileSync(
      exitingProcessor,
      `export default async (job: { data?: { exitAfterMs?: number } }) => {
  if (job.data?.exitAfterMs) {
    setTimeout(() => process.exit(1), job.data.exitAfterMs);
    return 'armed';
  }
  return 'ok';
};\n`
    );

    let pulls = 0;
    const { manager, connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        // Delay PULL #2 so the single thread exits while PULL #2 is in flight.
        if (pulls === 2) return { delayMs: 120 };
      }
      return 'forward';
    });

    await manager.push('sandboxed-dead-mid-pull', { data: { exitAfterMs: 30 }, maxAttempts: 1 });
    const pulledJob = await manager.push('sandboxed-dead-mid-pull', {
      data: { n: 2 },
      maxAttempts: 1,
    });

    const worker = new SandboxedWorker('sandboxed-dead-mid-pull', {
      processor: exitingProcessor,
      connection,
      concurrency: 1,
      autoRestart: false,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: ReportedError[] = [];
    const failedReasons: string[] = [];
    worker.on('error', (error) => errors.push(error));
    worker.on('failed', (_job, err) => failedReasons.push(err.message));

    await worker.start();
    await until(() => failedReasons.length === 1, 'the pulled job to be failed', 4_000);
    expect(failedReasons[0]).toStartWith('Dispatch failed:');
    expect(await manager.getJobState(pulledJob.id)).toBe('failed');
    expect(errors.some((error) => error.context === 'spawn')).toBe(true);
  });
});

describe('a failed start() leaves the worker stopped (defect 2)', () => {
  test('a start() that cannot load the processor rejects, then a later start() works', async () => {
    const missing = join(dir, 'written-later.ts');
    const manager = new QueueManager();
    cleanups.push(() => manager.shutdown());
    const worker = new SandboxedWorker('sandboxed-missing-proc', {
      manager,
      processor: missing,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    await expect(worker.start()).rejects.toThrow('Processor file not visible');
    expect(worker.isRunning()).toBe(false);

    writeFileSync(missing, 'export default async () => "loaded";\n');
    let completed = 0;
    worker.on('completed', () => completed++);
    await worker.start();
    expect(worker.isRunning()).toBe(true);
    expect(worker.getStats().total).toBe(1);

    await manager.push('sandboxed-missing-proc', { data: {} });
    await until(() => completed === 1, 'job to complete after recovery start');
  });

  test('a start() whose threads fail to load terminates the ones that started', async () => {
    const subDir = mkdtempSync(join(tmpdir(), 'bunqueue-partial-start-fail-'));
    cleanups.push(() => rmSync(subDir, { recursive: true, force: true }));
    const counterPath = join(subDir, 'loads.txt');
    const failSecond = join(subDir, 'fail-second.ts');
    writeFileSync(counterPath, '0');
    writeFileSync(
      failSecond,
      `import { readFileSync, writeFileSync } from 'node:fs';
const stateFile = ${JSON.stringify(counterPath)};
const count = Number(readFileSync(stateFile, 'utf8'));
writeFileSync(stateFile, String(count + 1));
if (count === 1) throw new Error('processor module failed to load');
export default async () => 'ok';\n`
    );

    const manager = new QueueManager();
    cleanups.push(() => manager.shutdown());
    const worker = new SandboxedWorker('sandboxed-partial-start', {
      manager,
      processor: failSecond,
      concurrency: 3,
      heartbeatInterval: 5_000,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: ReportedError[] = [];
    worker.on('error', (error) => errors.push(error));

    await expect(worker.start()).rejects.toThrow('processor module failed to load');
    expect(worker.isRunning()).toBe(false);
    expect(worker.getStats().total).toBe(0);
    const internals = worker as unknown as {
      wrapperPath: string | null;
      heartbeatTimer: unknown;
    };
    expect(internals.wrapperPath).toBeNull();
    expect(internals.heartbeatTimer).toBeNull();
    expect(errors.filter((error) => error.context !== 'crash')).toEqual([]);
  });

  test('a failed TCP start() releases its shared pool reference', async () => {
    const listener = Bun.listen({ hostname: '127.0.0.1', port: 0, socket: { data() {} } });
    const connection = { host: '127.0.0.1', port: listener.port, poolSize: 3 };
    listener.stop(true);
    const other = getSharedPool(connection);
    pools.push(other);
    const worker = new SandboxedWorker('sandboxed-failed-start', { processor, connection });
    cleanups.push(() => worker.stop(true));
    await expect(worker.start()).rejects.toThrow();
    expect(worker.isRunning()).toBe(false);
    releaseSharedPool(other);
    expect(other.isClosed()).toBe(true);
  });

  test('autoStart: a failed restart is reported, backed off and retried', async () => {
    const subDir = mkdtempSync(join(tmpdir(), 'bunqueue-autostart-backoff-'));
    cleanups.push(() => rmSync(subDir, { recursive: true, force: true }));
    const restartProc = join(subDir, 'restart-proc.ts');
    writeFileSync(restartProc, 'export default async () => "ok";\n');

    let counts = 0;
    let fastEmpty = true;
    let timers: ReturnType<typeof installFakeTimers> | undefined;
    const { manager, connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'GetJobCounts') counts++;
      if ((cmd === 'PULL' || cmd === 'PULLB') && fastEmpty) {
        if (!timers) {
          const wall = realDateNow();
          timers = installFakeTimers();
          timers.clock.wall = wall + 200;
        }
        return { reply: { ok: true, job: null } };
      }
      return 'forward';
    });

    const worker = new SandboxedWorker('sandboxed-autostart-backoff', {
      processor: restartProc,
      connection,
      idleTimeout: 50,
      autoStart: true,
      autoStartPollMs: 1_000,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: ReportedError[] = [];
    let closed = false;
    let completed = 0;
    worker.on('error', (error) => errors.push(error));
    worker.on('closed', () => {
      closed = true;
    });
    worker.on('completed', () => completed++);

    await worker.start();
    await until(() => closed && !worker.isRunning() && timers !== undefined, 'idle stop');
    fastEmpty = false;
    expect(timers!.delays().at(-1)).toBe(1_000);

    // Remove the processor so restart attempts 1 and 2 fail before spawning threads.
    unlinkSync(restartProc);
    await manager.push('sandboxed-autostart-backoff', { data: { n: 1 } });

    for (const [attempt, backoff] of [
      [1, 2_000],
      [2, 4_000],
    ]) {
      timers!.advance(timers!.delays().at(-1) as number);
      await until(
        () => counts === attempt && errors.length === attempt,
        `restart failure ${attempt}`
      );
      expect(worker.isRunning()).toBe(false);
      expect(worker.getStats().total).toBe(0);
      expect(timers!.delays().at(-1)).toBe(backoff);
    }

    timers!.advance(1_999);
    await realPause(15);
    expect(counts).toBe(2);

    // Restore the processor file before attempt 3 so the restart succeeds cleanly.
    writeFileSync(restartProc, 'export default async () => "recovered";\n');
    timers!.advance(2_001);
    await until(
      () => counts === 3 && worker.isRunning() && worker.getStats().total === 1 && completed === 1,
      'the restart and job completion',
      5_000
    );
    expect(summary(errors)).toEqual([
      [expect.stringContaining('Processor file not visible'), 'restart', 1],
      [expect.stringContaining('Processor file not visible'), 'restart', 2],
    ]);
  });

  test('a user start() that fails while idle-watching rejects and keeps watching', async () => {
    const subDir = mkdtempSync(join(tmpdir(), 'bunqueue-user-start-watch-'));
    cleanups.push(() => rmSync(subDir, { recursive: true, force: true }));
    const watchProc = join(subDir, 'watch-proc.ts');
    writeFileSync(watchProc, 'export default async () => "ok";\n');

    const { connection } = createTcpProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') return { reply: { ok: true, job: null } };
      return 'forward';
    });

    const worker = new SandboxedWorker('sandboxed-user-start-watch', {
      processor: watchProc,
      connection,
      idleTimeout: 10,
      autoStart: true,
      autoStartPollMs: 60_000,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: ReportedError[] = [];
    let closed = false;
    worker.on('error', (error) => errors.push(error));
    worker.on('closed', () => {
      closed = true;
    });

    await worker.start();
    await until(() => closed && !worker.isRunning(), 'idle stop into watch');
    unlinkSync(watchProc);

    await expect(worker.start()).rejects.toThrow('Processor file not visible');
    expect(worker.isRunning()).toBe(false);
    expect((worker as unknown as { autoStartTimer: unknown }).autoStartTimer).not.toBeNull();
    expect(errors).toEqual([]);
  });
});
