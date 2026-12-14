/**
 * Repro (2.9.10 compatibility): a PULL the broker refuses for good (a wrong token, an
 * invalid queue name, a rejected option) must never end the process.
 *
 * On 2.9.10 such a refusal looked like an empty queue: the Worker idled and the process
 * (which may host other Workers or an HTTP server) kept running. The 2.9.11 candidate
 * emitted it as `error` even without a listener, and EventEmitter throws an unheard
 * `error`, which surfaced as an unhandled rejection and ended the process.
 *
 * Now a refusal stays observable without being fatal: with an `error` listener it is
 * emitted (context 'pull'); without one it is logged once (at most once a minute) with
 * the queue and the reason. Either way the pull backs off from 100 ms to 30 s and
 * resumes as soon as the cause is fixed. getNextJob() resolves undefined, as on 2.9.10,
 * and reports the refusal the same way. The SandboxedWorker pull loop follows suit.
 */
import { afterAll, afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Worker } from '../src/client';
import { SandboxedWorker } from '../src/client/sandboxed';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { waitUntil } from './docs-guide-support';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const ROOT = join(import.meta.dir, '..');
const src = (path: string) => JSON.stringify(join(ROOT, path));

let sharedDir = '';
let sharedProcessor = '';
const cleanups: Array<() => Promise<void> | void> = [];

beforeAll(() => {
  sharedDir = mkdtempSync(join(tmpdir(), 'bunqueue-compat-refusal-shared-'));
  sharedProcessor = join(sharedDir, 'processor.ts');
  writeFileSync(sharedProcessor, 'export default async () => "ok";\n');
});

afterEach(async () => {
  while (cleanups.length > 0) await cleanups.pop()!();
});

afterAll(() => {
  rmSync(sharedDir, { recursive: true, force: true });
});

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

interface ProbeRun {
  exitCode: number;
  stderr: string;
  result: Record<string, unknown>;
}

/**
 * Run `body` as a script in a child process. The prelude counts unhandled rejections
 * (Bun prints each and keeps running, Node.js ends the process) as `unhandled`.
 */
async function runProbe(body: (dir: string) => string): Promise<ProbeRun> {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-compat-refusal-'));
  try {
    const probe = join(dir, 'probe.ts');
    const prelude = `let unhandled = 0;
process.on('unhandledRejection', () => void unhandled++);
process.on('uncaughtException', () => void unhandled++);
`;
    writeFileSync(probe, prelude + body(dir));
    const child = Bun.spawn([process.execPath, probe], {
      cwd: ROOT,
      env: { ...process.env, LOG_LEVEL: 'error', BUNQUEUE_DATA_PATH: join(dir, 'q.db') },
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
      child.exited,
    ]);
    const last = stdout.trim().split('\n').pop() ?? '';
    return { exitCode, stderr, result: last.startsWith('{') ? JSON.parse(last) : {} };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe('a permanent pull refusal without an error listener', () => {
  test('a Worker survives, logs once, backs off and recovers once the cause is fixed', async () => {
    const run = await runProbe(
      () => `
import { QueueManager } from ${src('src/application/queueManager')};
import { createTcpServer } from ${src('src/infrastructure/server/tcp')};
import { Queue, Worker } from ${src('src/client')};
import { RealTcpFaultProxy } from ${src('test/support/real-tcp-fault-proxy')};

const manager = new QueueManager();
const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
let refusing = true;
let pulls = 0;
const proxy = new RealTcpFaultProxy({
  upstreamPort: server.server.port,
  onRequest: (cmd) => {
    if (cmd === 'PULL' || cmd === 'PULLB') {
      pulls++;
      if (refusing) return { reply: { ok: false, error: 'Not authenticated' } };
    }
    return 'forward';
  },
});
const connection = { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 };
const worker = new Worker('refused', async () => 'done', {
  embedded: false, connection, autorun: false, heartbeatInterval: 0, skipStalledCheck: true,
});
let completed = 0;
worker.on('completed', () => completed++);
await worker.waitUntilReady();
worker.run();
await Bun.sleep(450);
const refusedPulls = pulls;
refusing = false;
const queue = new Queue('refused', { embedded: false, connection });
await queue.add('job', {});
const deadline = Date.now() + 5000;
while (completed === 0 && Date.now() < deadline) await Bun.sleep(20);
console.log(JSON.stringify({ refusedPulls, completed, unhandled }));
await worker.close(true);
await queue.close();
proxy.stop();
server.stop();
manager.shutdown();
process.exit(0);
`
    );
    expect(run.exitCode, run.stderr).toBe(0);
    expect(run.result).toMatchObject({ completed: 1, unhandled: 0 });
    // Backoff 100 ms then 200 ms: pulls at about 0, 100 and 300 ms (a 50 ms drainDelay
    // re-poll would have made about 9).
    expect(run.result.refusedPulls).toBeGreaterThanOrEqual(2);
    expect(run.result.refusedPulls).toBeLessThanOrEqual(4);
    const lines = run.stderr.split('\n').filter((line) => line.includes('Not authenticated'));
    expect(lines).toHaveLength(1);
    expect(lines[0]).toContain('Worker "refused"');
  }, 20_000);

  test('a SandboxedWorker survives, logs once and keeps pulling', async () => {
    const run = await runProbe((dir) => {
      const proc = join(dir, 'proc.ts');
      writeFileSync(proc, 'export default async () => "ok";\n');
      return `
import { QueueManager } from ${src('src/application/queueManager')};
import { createTcpServer } from ${src('src/infrastructure/server/tcp')};
import { SandboxedWorker } from ${src('src/client/sandboxed')};
import { RealTcpFaultProxy } from ${src('test/support/real-tcp-fault-proxy')};

const manager = new QueueManager();
await manager.push('sandboxed-probe', { data: { n: 1 } });
const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
let pulls = 0;
const proxy = new RealTcpFaultProxy({
  upstreamPort: server.server.port,
  onRequest: (cmd) => {
    if (cmd === 'PULL' || cmd === 'PULLB') {
      pulls++;
      if (pulls <= 3) return { reply: { ok: false, error: 'Not authenticated' } };
    }
    return 'forward';
  },
});
const worker = new SandboxedWorker('sandboxed-probe', {
  processor: ${JSON.stringify(proc)},
  connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
  heartbeatInterval: 0,
  skipStalledCheck: true,
});
let completed = 0;
worker.on('completed', () => completed++);
await worker.start();
const deadline = Date.now() + 5000;
while (completed === 0 && Date.now() < deadline) await Bun.sleep(20);
console.log(JSON.stringify({ pullsAfterRefusals: pulls >= 4, completed, unhandled }));
await worker.stop(true);
proxy.stop();
server.stop();
manager.shutdown();
process.exit(0);
`;
    });
    expect(run.exitCode, run.stderr).toBe(0);
    expect(run.result).toEqual({ pullsAfterRefusals: true, completed: 1, unhandled: 0 });
    const lines = run.stderr.split('\n').filter((line) => line.includes('Not authenticated'));
    expect(lines).toHaveLength(1);
    expect(lines[0]).toContain('sandboxed-probe');
  }, 20_000);
});

describe('a permanent pull refusal with an error listener', () => {
  test('a SandboxedWorker emits it (context pull) and keeps pulling', async () => {
    const manager = new QueueManager();
    cleanups.push(() => manager.shutdown());
    await manager.push('sandboxed-probe', { data: { n: 1 } });
    const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    cleanups.push(() => server.stop());
    let pulls = 0;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => {
        if (cmd === 'PULL' || cmd === 'PULLB') {
          pulls++;
          if (pulls === 1) return { reply: { ok: false, error: 'Invalid queue name' } };
        }
        return 'forward';
      },
    });
    cleanups.push(() => proxy.stop());

    const worker = new SandboxedWorker('sandboxed-probe', {
      processor: sharedProcessor,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    const errors: Array<Error & Record<string, unknown>> = [];
    let completed = 0;
    worker.on('error', (error) => errors.push(error as Error & Record<string, unknown>));
    worker.on('completed', () => completed++);

    await worker.start();
    await waitUntil(
      () => errors.length === 1 && pulls >= 2 && completed === 1,
      'the report and a later pull completing the job',
      3_000
    );
    expect(errors[0]).toMatchObject({
      name: 'PullRefusedError',
      reason: 'Invalid queue name',
      transient: false,
      context: 'pull',
      consecutiveErrors: 1,
      queue: 'sandboxed-probe',
    });
  });
});

describe('getNextJob() and a permanent refusal', () => {
  async function refusedWorker(): Promise<Worker> {
    const manager = new QueueManager();
    cleanups.push(() => manager.shutdown());
    const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    cleanups.push(() => server.stop());
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => {
        if (cmd === 'PULL' || cmd === 'PULLB') {
          return { reply: { ok: false, error: 'Not authenticated' } };
        }
        return 'forward';
      },
    });
    cleanups.push(() => proxy.stop());
    const worker = new Worker('manual-refused', async () => 1, {
      embedded: false,
      autorun: false,
      heartbeatInterval: 0,
      skipStalledCheck: true,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });
    cleanups.push(() => worker.close(true));
    await worker.waitUntilReady();
    return worker;
  }

  test('without a listener: resolves undefined, as on 2.9.10, and logs once', async () => {
    const log = captureConsoleError();
    const worker = await refusedWorker();
    try {
      expect(await worker.getNextJob()).toBeUndefined();
      expect(await worker.getNextJob()).toBeUndefined();
      expect(log.lines.filter((line) => line.includes('Not authenticated'))).toHaveLength(1);
    } finally {
      log.restore();
    }
  });

  test('with a listener: resolves undefined and emits error with context pull', async () => {
    const worker = await refusedWorker();
    const errors: Array<Error & { context?: string }> = [];
    worker.on('error', (error: Error & { context?: string }) => errors.push(error));
    expect(await worker.getNextJob()).toBeUndefined();
    expect(errors).toHaveLength(1);
    expect(errors[0].context).toBe('pull');
    expect(errors[0].message).toContain('Not authenticated');
  });
});
