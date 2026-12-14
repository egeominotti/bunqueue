/**
 * Repro (2.9.10 compatibility, pre-commit review): the re-poll cadence after a
 * transient pull refusal (the broker's rate limit, a lock timeout, a redacted internal
 * error).
 *
 * On 2.9.10 a refused pull looked like an empty queue, so a Worker re-polled on its
 * empty-pull cadence (`pollTimeout > 0 ? 10 : drainDelay`, 50 ms by default) and a
 * native-batch refill on its 10 ms refill timer, with no failure streak. The candidate
 * backed off from 100 ms to 30 s instead, so sustained broker rate limiting or lock
 * contention could delay job pickup by up to 30 s. The empty-pull cadence is restored
 * for transient refusals; the 100 ms to 30 s backoff stays for permanent ones (a bad
 * token, an invalid queue name), which 2.9.10 never reported at all.
 *
 * The SandboxedWorker treats a transient refusal as an empty pull too (spare threads
 * recycled, `idleTimeout` counted, as on 2.9.10), then waits `pollInterval` before the
 * next pull: 2.9.10 re-pulled at once, a request flood against a rate-limiting broker.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue, Worker } from '../src/client';
import { SandboxedWorker } from '../src/client/sandboxed';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { installFakeTimers, restoreTimers } from './shared-timers-support';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

const realSetTimeout = globalThis.setTimeout;
const realNow = performance.now.bind(performance);
const realDateNow = Date.now.bind(Date);

let dir = '';
let processor = '';
const cleanups: Array<() => Promise<void> | void> = [];

beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), 'bunqueue-compat-cadence-'));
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

type Options = ConstructorParameters<typeof Worker>[2];
type PullError = Error & { context?: string; consecutiveErrors?: number };

async function until(check: () => boolean, label: string, timeoutMs = 3_000): Promise<void> {
  const deadline = realNow() + timeoutMs;
  while (!check()) {
    if (realNow() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => realSetTimeout(resolve, 2));
  }
}

/** Observe real loop decisions, advancing only after a pull has armed its wait. */
async function expectCadence(
  timers: ReturnType<typeof installFakeTimers>,
  pulls: () => number,
  delays: number[],
  firstPull = 1,
  lateness = 0
) {
  for (const [index, delay] of delays.entries()) {
    await until(() => timers.armed.length > index, `pull ${firstPull + index} to arm its wait`);
    expect(timers.delays()).toEqual(delays.slice(0, index + 1));
    expect(pulls()).toBe(firstPull + index);
    expect(timers.pending.size).toBe(1);
    // No early pull, even after all promise continuations have had a turn.
    timers.advance(delay - 1);
    await new Promise<void>((resolve) => setImmediate(resolve));
    expect(pulls()).toBe(firstPull + index);
    if (index + 1 < delays.length) {
      timers.runNext({ mono: timers.clock.mono + 1 + lateness });
    }
  }
  expect(timers.invalid).toEqual([]);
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

/** A real TCP Worker behind RealTcpFaultProxy whose nth PULL/PULLB is answered by `reply(n)`. */
async function startRefusedWorker(reply: (n: number) => string, options: Options = {}) {
  let pulls = 0;
  const { connection } = startProxyBroker((cmd) => {
    if (cmd !== 'PULL' && cmd !== 'PULLB') return 'forward';
    pulls++;
    return { reply: { ok: false, error: reply(pulls) } };
  });
  const worker = new Worker('cadence', async () => 1, {
    embedded: false,
    autorun: false,
    heartbeatInterval: 0,
    skipStalledCheck: true,
    connection,
    ...options,
  });
  cleanups.push(() => worker.close(true));
  const errors: PullError[] = [];
  worker.on('error', (error: PullError) => errors.push(error));
  await worker.waitUntilReady();
  return { worker, errors, pulls: () => pulls };
}

describe.each([0, 50])('Worker pull cadence with %i ms callback lateness', (lateness) => {
  test('drainDelay (50 ms by default) without a long-poll, as on 2.9.10', async () => {
    const { worker, errors, pulls } = await startRefusedWorker(() => 'Rate limit exceeded');
    const timers = installFakeTimers();
    worker.run();
    await expectCadence(timers, pulls, Array(8).fill(50), 1, lateness);
    expect(errors).toEqual([]);
  });

  test('10 ms with a long-poll (pollTimeout > 0), as on 2.9.10', async () => {
    const { worker, errors, pulls } = await startRefusedWorker(() => 'Lock acquisition timed out', {
      pollTimeout: 1_000,
    });
    const timers = installFakeTimers();
    worker.run();
    await expectCadence(timers, pulls, Array(12).fill(10), 1, lateness);
    expect(errors).toEqual([]);
  });

  test('transient refusals do not escalate the backoff of a later permanent one', async () => {
    const { worker, errors, pulls } = await startRefusedWorker((n) =>
      n <= 4 ? 'Internal server error' : 'Not authenticated'
    );
    const timers = installFakeTimers();
    worker.run();
    await expectCadence(timers, pulls, [50, 50, 50, 50, 100, 200], 1, lateness);
    expect(errors).toHaveLength(2);
    expect(errors[0].consecutiveErrors).toBe(1);
    expect(errors[1].consecutiveErrors).toBe(2);
  });

  test('a permanent refusal still backs off from 100 ms', async () => {
    const { worker, errors, pulls } = await startRefusedWorker(() => 'Not authenticated');
    const timers = installFakeTimers();
    worker.run();
    await expectCadence(timers, pulls, [100, 200, 400, 800], 1, lateness);
    expect(errors.map((error) => error.consecutiveErrors)).toEqual([1, 2, 3, 4]);
  });

  test('a native batch refill retries a transient refusal on its 10 ms refill timer', async () => {
    let pulls = 0;
    let timers: ReturnType<typeof installFakeTimers> | undefined;
    const { connection } = startProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        if (pulls > 1) {
          timers ??= installFakeTimers();
          return { reply: { ok: false, error: 'Rate limit exceeded' } };
        }
      }
      return 'forward';
    });
    const queue = new Queue('refill', { embedded: false, connection });
    cleanups.push(() => queue.close());
    const worker = new Worker('refill', async () => 'done', {
      embedded: false,
      autorun: false,
      heartbeatInterval: 0,
      skipStalledCheck: true,
      connection,
      batch: { size: 4, minSize: 2 },
    });
    cleanups.push(() => worker.close(true));
    const errors: Error[] = [];
    worker.on('error', (error) => errors.push(error));
    await queue.add('job', {});
    await worker.waitUntilReady();
    worker.run();
    await until(() => pulls >= 2 && timers !== undefined, 'the first refill', 2_000);
    await expectCadence(timers!, () => pulls, Array(12).fill(10), 2, lateness);
    expect(errors).toEqual([]);
  });
});

describe('SandboxedWorker: a transient refusal is an empty pull', () => {
  test.each([0, 50])('pollInterval stays 10 ms with %i ms callback lateness', async (lateness) => {
    let pulls = 0;
    let timers: ReturnType<typeof installFakeTimers> | undefined;
    const { connection } = startProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        timers ??= installFakeTimers();
        return { reply: { ok: false, error: 'Rate limit exceeded' } };
      }
      return 'forward';
    });
    const worker = new SandboxedWorker('cadence-sandboxed', {
      processor,
      connection,
      pollInterval: 10,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: Error[] = [];
    worker.on('error', (error) => errors.push(error));
    await worker.start();
    await until(() => pulls >= 1 && timers !== undefined, 'first refused pull', 3_000);
    await expectCadence(timers!, () => pulls, Array(12).fill(10), 1, lateness);
    expect(errors).toEqual([]);
  });

  test('it counts toward idleTimeout, as an empty pull did on 2.9.10', async () => {
    let pulls = 0;
    let timers: ReturnType<typeof installFakeTimers> | undefined;
    const { connection } = startProxyBroker((cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls++;
        if (!timers) {
          const wall = realDateNow();
          timers = installFakeTimers();
          timers.clock.wall = wall + 200;
        }
        return { reply: { ok: false, error: 'Rate limit exceeded' } };
      }
      return 'forward';
    });
    const worker = new SandboxedWorker('cadence-sandboxed-idle', {
      processor,
      connection,
      idleTimeout: 50,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let delaysAtClosing: number[] | null = null;
    worker.on('closing', () => {
      delaysAtClosing = timers ? [...timers.delays()] : [];
    });
    await worker.start();
    // No retry timer may fire: the refused pull itself must take the idle-stop path.
    await until(() => !worker.isRunning() && delaysAtClosing !== null, 'the idle stop', 3_000);
    expect(pulls).toBe(1);
    expect(delaysAtClosing!).toEqual([]);
  });
});
