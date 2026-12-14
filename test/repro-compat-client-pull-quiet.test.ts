/**
 * Repro (2.9.10 compatibility, pre-commit review):
 *
 * 1. On 2.9.10 a refused pull looked like an empty queue, so a Worker emitted no `error`
 *    for a rate limit, a broker lock timeout or a redacted internal error. The candidate
 *    reported those transient refusals to an attached `error` listener, so an app that
 *    alerts on every `error` would start firing on rate limits. They stay silent now
 *    (re-polled on the empty-pull cadence); only a permanent refusal reaches the
 *    listener. The same holds for `getNextJob()` and the SandboxedWorker pull loop.
 * 2. An `error` listener that throws while a pull failure is reported must not turn
 *    into an unhandled rejection (one per failed pull) or end the pull loop: the
 *    listener's own failure is logged, never rethrown.
 * 3. `autoBatch.maxDelayMs: Infinity` or a non-number flushed at once on 2.9.10 (its
 *    timer ran after ~1 ms); it is 0 now instead of a throw. A non-numeric `maxSize`
 *    never flushed by size (`pending >= NaN`), so it is no size limit.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Worker } from '../src/client';
import { resolveAutoBatchConfig } from '../src/client/queue/addBatcher';
import { SandboxedWorker } from '../src/client/sandboxed';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { installFakeTimers, restoreTimers } from './shared-timers-support';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

const ROOT = join(import.meta.dir, '..');
const TRANSIENT = ['Rate limit exceeded', 'Internal server error', 'Lock acquisition timed out'];
const realSetTimeout = globalThis.setTimeout;
const realNow = performance.now.bind(performance);

let dir = '';
let processor = '';
const cleanups: Array<() => Promise<void> | void> = [];

beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), 'bunqueue-compat-quiet-'));
  processor = join(dir, 'processor.ts');
  writeFileSync(processor, 'export default async () => "ok";\n');
});

afterEach(async () => {
  restoreTimers();
  while (cleanups.length > 0) await cleanups.pop()!();
});

afterAll(() => {
  rmSync(dir, { recursive: true, force: true });
});

async function until(check: () => boolean, label: string, timeoutMs = 3_000): Promise<void> {
  const deadline = realNow() + timeoutMs;
  while (!check()) {
    if (realNow() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => realSetTimeout(resolve, 2));
  }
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

function startProxyBroker(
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

/** A real TCP Worker behind RealTcpFaultProxy whose PULL/PULLB replies are `refusal`. */
async function refusedWorker(refusal: string): Promise<{ worker: Worker; pulls: () => number }> {
  let pulls = 0;
  const { connection } = startProxyBroker((cmd) => {
    if (cmd !== 'PULL' && cmd !== 'PULLB') return 'forward';
    pulls++;
    return { reply: { ok: false, error: refusal } };
  });
  const worker = new Worker('quiet-refusal', async () => 1, {
    embedded: false,
    autorun: false,
    heartbeatInterval: 0,
    skipStalledCheck: true,
    connection,
  });
  cleanups.push(() => worker.close(true));
  await worker.waitUntilReady();
  return { worker, pulls: () => pulls };
}

describe('transient pull refusals stay silent, as on 2.9.10', () => {
  describe.each([0, 50])('with %i ms callback lateness', (lateness) => {
    test.each(TRANSIENT)('a Worker with an error listener hears nothing for %p', async (reason) => {
      const { worker, pulls } = await refusedWorker(reason);
      const errors: Error[] = [];
      worker.on('error', (error) => errors.push(error));
      const timers = installFakeTimers();
      worker.run();
      // Exercise the real loop for repeated refused pulls, independently of CPU load.
      for (let cycle = 1; cycle <= 8; cycle++) {
        await until(() => timers.armed.length >= cycle, `refused pull ${cycle} to arm its wait`);
        expect(timers.delays()).toEqual(Array(cycle).fill(50));
        expect(timers.pending.size).toBe(1);
        expect(pulls()).toBe(cycle);
        expect(errors).toEqual([]);
        timers.advance(49);
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(pulls()).toBe(cycle);
        expect(errors).toEqual([]);
        if (cycle < 8) timers.runNext({ mono: timers.clock.mono + 1 + lateness });
      }
      expect(timers.invalid).toEqual([]);
    });
  });

  test('a permanent refusal still reaches the listener', async () => {
    const { worker } = await refusedWorker('Not authenticated');
    const errors: Array<Error & { context?: string }> = [];
    worker.on('error', (error) => errors.push(error));
    worker.run();
    await until(() => errors.length >= 1, 'permanent refusal error event');
    expect(errors[0].context).toBe('pull');
  });

  test('getNextJob() reports no transient refusal to the listener', async () => {
    const { worker } = await refusedWorker('Rate limit exceeded');
    const errors: Error[] = [];
    worker.on('error', (error) => errors.push(error));
    expect(await worker.getNextJob()).toBeUndefined();
    expect(errors).toEqual([]);
  });

  test('a SandboxedWorker with an error listener hears nothing for a transient refusal', async () => {
    let pulls = 0;
    const { manager, connection } = startProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        if (pulls <= TRANSIENT.length) {
          return { reply: { ok: false, error: TRANSIENT[pulls - 1] } };
        }
      }
      return 'forward';
    });
    await manager.push('quiet-sandboxed', { data: { n: 1 } });

    const worker = new SandboxedWorker('quiet-sandboxed', {
      processor,
      connection,
      pollInterval: 10,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: Error[] = [];
    let completed = 0;
    worker.on('error', (error) => errors.push(error));
    worker.on('completed', () => completed++);
    await worker.start();
    await until(() => pulls >= 4 && completed === 1, 'pull and completion after refusals', 3_000);
    expect(errors).toEqual([]);
  });
});

describe('an error listener that throws', () => {
  test('getNextJob() still resolves undefined', async () => {
    const { worker } = await refusedWorker('Not authenticated');
    worker.on('error', () => {
      throw new Error('listener failed');
    });
    const log = captureConsoleError();
    try {
      expect(await worker.getNextJob()).toBeUndefined();
      expect(log.lines.some((line) => line.includes('listener failed'))).toBe(true);
    } finally {
      log.restore();
    }
  });

  test('the pull loop raises no unhandled rejection and keeps backing off', async () => {
    const probeDir = mkdtempSync(join(tmpdir(), 'bunqueue-throwing-listener-'));
    try {
      const probe = join(probeDir, 'probe.ts');
      writeFileSync(
        probe,
        `let unhandled = 0;
process.on('unhandledRejection', () => void unhandled++);
process.on('uncaughtException', () => void unhandled++);
const { QueueManager } = await import(${JSON.stringify(join(ROOT, 'src/application/queueManager'))});
const { createTcpServer } = await import(${JSON.stringify(join(ROOT, 'src/infrastructure/server/tcp'))});
const { Worker } = await import(${JSON.stringify(join(ROOT, 'src/client'))});
const { RealTcpFaultProxy } = await import(${JSON.stringify(join(ROOT, 'test/support/real-tcp-fault-proxy'))});
const manager = new QueueManager();
const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
let pulls = 0;
const proxy = new RealTcpFaultProxy({
  upstreamPort: server.server.port,
  onRequest: (cmd) => {
    if (cmd !== 'PULL' && cmd !== 'PULLB') return 'forward';
    pulls++;
    return { reply: { ok: false, error: 'Not authenticated' } };
  },
});
const worker = new Worker('throwing-listener', async () => 1, {
  embedded: false, autorun: false, heartbeatInterval: 0, skipStalledCheck: true,
  connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
});
worker.on('error', () => { throw new Error('listener failed'); });
await worker.waitUntilReady();
worker.run();
await Bun.sleep(450);
console.log(JSON.stringify({ pulls, unhandled }));
await worker.close(true);
proxy.stop();
server.stop();
manager.shutdown();
process.exit(0);
`
      );
      const child = Bun.spawn([process.execPath, probe], {
        cwd: ROOT,
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const [stdout, stderr, exitCode] = await Promise.all([
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
        child.exited,
      ]);
      expect(exitCode, stderr).toBe(0);
      const result = JSON.parse(stdout.trim().split('\n').pop() ?? '{}') as Record<string, number>;
      expect(result.unhandled).toBe(0);
      expect(result.pulls).toBeGreaterThanOrEqual(2);
      expect(result.pulls).toBeLessThanOrEqual(4);
      expect(stderr.split('\n').filter((line) => line.includes('listener failed'))).toHaveLength(1);
    } finally {
      rmSync(probeDir, { recursive: true, force: true });
    }
  }, 20_000);
});

describe('autoBatch values that flushed at once on 2.9.10', () => {
  test('maxDelayMs Infinity or a non-number is 0', () => {
    for (const maxDelayMs of [Infinity, 'soon', {}, true]) {
      expect(resolveAutoBatchConfig({ maxDelayMs: maxDelayMs as never })?.maxDelayMs).toBe(0);
    }
  });

  test('a non-numeric maxSize is no size limit (Infinity)', () => {
    for (const maxSize of ['many', {}]) {
      expect(resolveAutoBatchConfig({ maxSize: maxSize as never })?.maxSize).toBe(Infinity);
    }
  });
});
