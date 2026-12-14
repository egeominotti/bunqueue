/**
 * Repro: `pullTcp` read every refused PULL/PULLB reply (`ok: false`) as an empty queue,
 * and `getNextJob()` did the same. A Worker the broker refuses for good (an invalid
 * queue name, a rejected option, a missing auth token) therefore sat silently idle:
 * no `error` event, a false `drained` event, and a re-poll every `drainDelay` forever.
 *
 * A refusal is now a pull error. A permanent one is reported like any other pull
 * error (an `error` event with `context: 'pull'` when there is a listener, otherwise a
 * console line at most once a minute; then the 100 ms..30 s backoff). A transient one
 * (the broker's rate limit, a redacted storage error such as a PostgreSQL shutdown) is
 * read as an empty pull, as on 2.9.10: re-polled on the empty-pull cadence, not reported.
 * Neither ever crashes a Worker that has no listener (2.9.10 kept running; see
 * test/repro-compat-client-pull-refusal.test.ts).
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue, Worker, type WorkerOptions } from '../src/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { waitUntil } from './docs-guide-support';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

/** Rejected by the broker's queue-name validation, accepted by the Worker. */
const INVALID_QUEUE = 'bad queue!';
const ROOT = join(import.meta.dir, '..');

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
});

interface PullCount {
  count: number;
}

type PullError = Error & {
  context?: string;
  consecutiveErrors?: number;
  transient?: boolean;
  queue?: string;
};

/** Start a real TCP broker behind a wire-level fault proxy that counts and optionally refuses PULL/PULLB. */
function startProxiedBroker(refuse?: (pullNumber: number) => string | null) {
  const manager = new QueueManager();
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  const pulls: PullCount = { count: 0 };
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd) => {
      if (cmd === 'PULL' || cmd === 'PULLB') {
        pulls.count++;
        const message = refuse?.(pulls.count);
        if (message) return { reply: { ok: false, error: message } };
      }
      return 'forward';
    },
  });
  cleanups.push(() => {
    proxy.stop();
    server.stop();
    manager.shutdown();
  });

  const queue = (prefix: string) => {
    const q = new Queue(`${prefix}-${crypto.randomUUID()}`, {
      embedded: false,
      connection: { host: '127.0.0.1', port: server.server.port, poolSize: 1 },
      autoBatch: { enabled: false },
    });
    cleanups.push(() => q.disconnect());
    return q;
  };

  const worker = (
    queueName: string,
    extra: Partial<WorkerOptions> = {},
    processor = async () => 'done',
    port = proxy.port
  ) => {
    const w = new Worker(queueName, processor, {
      embedded: false,
      connection: { host: '127.0.0.1', port, poolSize: 1 },
      autorun: false,
      heartbeatInterval: 0,
      skipStalledCheck: true,
      ...extra,
    });
    cleanups.push(() => w.close(true));
    return w;
  };

  return { serverPort: server.server.port, proxyPort: proxy.port, pulls, queue, worker };
}

describe('Worker pull refusals [tcp]', () => {
  test('a permanent refusal is an error with backoff, not an empty queue', async () => {
    const broker = startProxiedBroker();
    const worker = broker.worker(INVALID_QUEUE);
    const errors: PullError[] = [];
    const errorTimes: number[] = [];
    let drained = 0;
    const threeRefusals = Promise.withResolvers<{
      pulls: number;
      drained: number;
      errors: number;
    }>();
    worker.on('error', (error: PullError) => {
      if (error.context !== 'pull') return;
      errors.push(error);
      errorTimes.push(performance.now());
      if (errors.length === 3) {
        const snapshot = { pulls: broker.pulls.count, drained, errors: errors.length };
        void worker.close(true);
        threeRefusals.resolve(snapshot);
      }
    });
    worker.on('drained', () => drained++);

    worker.run();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const seen = await Promise.race([
      threeRefusals.promise,
      new Promise<null>((resolve) => {
        timer = setTimeout(() => resolve(null), 5_000);
      }),
    ]).finally(() => clearTimeout(timer));
    await worker.close(true);

    // Backoff 100 ms then 200 ms: pulls at about 0, 100 and 300 ms (a drainDelay of
    // 50 ms used to re-poll about 9 times).
    expect(seen).toEqual({ pulls: 3, drained: 0, errors: 3 });
    expect(errorTimes[1] - errorTimes[0]).toBeGreaterThanOrEqual(80);
    expect(errorTimes[2] - errorTimes[1]).toBeGreaterThanOrEqual(170);
    expect(errorTimes[2] - errorTimes[0]).toBeGreaterThanOrEqual(270);
    expect(errors[0].message).toContain('Queue name contains invalid characters');
    expect(errors[0].name).toBe('PullRefusedError');
    expect(errors[0].transient).toBe(false);
    expect(errors[0].queue).toBe(INVALID_QUEUE);
    expect(errors.map((error) => error.consecutiveErrors)).toEqual([1, 2, 3]);
  });

  test('a transient refusal is re-polled and never crashes a Worker without an error listener', async () => {
    const broker = startProxiedBroker((n) => (n <= 2 ? 'Rate limit exceeded' : null));
    const queue = broker.queue('transient');
    const worker = broker.worker(queue.name);
    let drained = 0;
    const seen: { drainedBeforeActive: number | null } = { drainedBeforeActive: null };
    let completed = 0;
    worker.on('drained', () => drained++);
    worker.on('active', () => (seen.drainedBeforeActive ??= drained));
    worker.on('completed', () => completed++);

    await queue.add('job', {});
    worker.run();
    await waitUntil(() => completed === 1, 'the job to complete after the refusals', 3_000);

    // Two refused pulls, then the one that leased the job (a later empty poll may follow).
    expect(broker.pulls.count).toBeGreaterThanOrEqual(3);
    // A refusal is not an empty queue: no `drained` while the job was waiting.
    expect(seen.drainedBeforeActive).toBe(0);
  });

  test('a transient refusal is not reported, even to an attached error listener', async () => {
    const broker = startProxiedBroker((n) => (n === 1 ? 'Rate limit exceeded' : null));
    const queue = broker.queue('transient-listened');
    const worker = broker.worker(queue.name);
    const errors: PullError[] = [];
    let completed = 0;
    worker.on('error', (error: PullError) => {
      if (error.context === 'pull') errors.push(error);
    });
    worker.on('completed', () => completed++);

    await queue.add('job', {});
    worker.run();
    await waitUntil(() => completed === 1, 'the job to complete after the refusal', 3_000);

    // 2.9.10 read a refusal as an empty queue: an app alerting on every `error` never
    // heard of a rate limit (test/repro-compat-client-pull-quiet.test.ts).
    expect(errors).toHaveLength(0);
  });

  test('a successful empty pull resets the backoff streak', async () => {
    // Refuse the 1st and the 3rd pull; the 2nd succeeds with an empty queue.
    const broker = startProxiedBroker((n) =>
      n === 1 || n === 3 ? 'lockTtl must be at least 1' : null
    );
    const queue = broker.queue('streak');
    const worker = broker.worker(queue.name);
    const errors: PullError[] = [];
    worker.on('error', (error: PullError) => {
      if (error.context === 'pull') errors.push(error);
    });

    worker.run();
    await waitUntil(() => errors.length === 2, 'two refusals', 3_000);

    expect(errors.map((error) => error.consecutiveErrors)).toEqual([1, 1]);
  });

  test('a refusal while a native batch waits for minSize backs off too', async () => {
    // The first pull leases the only job; every refill while waiting for a second is refused.
    const broker = startProxiedBroker((n) => (n === 1 ? null : 'lockTtl must be at least 1'));
    const queue = broker.queue('batch-refill');
    const worker = broker.worker(queue.name, { batch: { size: 4, minSize: 2 } });
    const errors: PullError[] = [];
    worker.on('error', (error: PullError) => {
      if (error.context === 'pull') errors.push(error);
    });

    await queue.add('job', {});
    worker.run();
    await waitUntil(() => broker.pulls.count >= 2, 'the first refill', 2_000);
    await Bun.sleep(300);

    // Backoff 100 ms then 200 ms: about 3 refused refills (the 10 ms refill timer
    // used to retry about 30 times).
    expect(errors.length).toBeGreaterThanOrEqual(2);
    expect(errors.length).toBeLessThanOrEqual(4);
    expect(errors.map((error) => error.consecutiveErrors)).toEqual(
      errors.map((_error, index) => index + 1)
    );
  });

  test('getNextJob returns nothing on a refusal and reports a permanent one', async () => {
    const broker = startProxiedBroker();
    const refused = broker.worker(INVALID_QUEUE);
    const errors: PullError[] = [];
    refused.on('error', (error: PullError) => errors.push(error));
    expect(await refused.getNextJob()).toBeUndefined();
    expect(errors).toHaveLength(1);
    expect(errors[0].message).toContain('Queue name contains invalid characters');
    expect(errors[0].context).toBe('pull');

    const queue = broker.queue('manual-transient');
    await queue.add('job', {});
    let limitedPulls = 0;
    const limitedProxy = new RealTcpFaultProxy({
      upstreamPort: broker.serverPort,
      onRequest: (cmd) => {
        if ((cmd === 'PULL' || cmd === 'PULLB') && ++limitedPulls === 1) {
          return { reply: { ok: false, error: 'Rate limit exceeded' } };
        }
        return 'forward';
      },
    });
    cleanups.push(() => limitedProxy.stop());

    const limited = broker.worker(queue.name, {}, undefined, limitedProxy.port);
    expect(await limited.getNextJob()).toBeUndefined();
    expect(String((await limited.getNextJob())?.id)).not.toBe('undefined');
  });
});

describe('Worker pull refusals without an error listener', () => {
  test('a permanent refusal keeps the pull loop alive with backoff', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bunqueue-pull-refusal-'));
    try {
      const probe = join(dir, 'probe.ts');
      const src = (path: string) => JSON.stringify(join(ROOT, 'src', path));
      const support = (path: string) => JSON.stringify(join(ROOT, 'test/support', path));
      writeFileSync(
        probe,
        `import { QueueManager } from ${src('application/queueManager')};
import { createTcpServer } from ${src('infrastructure/server/tcp')};
import { Worker } from ${src('client')};
import { RealTcpFaultProxy } from ${support('real-tcp-fault-proxy')};

let unhandled = 0;
process.on('unhandledRejection', () => void unhandled++);
const manager = new QueueManager();
const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
let pulls = 0;
let resolved = false;
const pullTimes: number[] = [];
const threePulls = Promise.withResolvers<undefined>();
const proxy = new RealTcpFaultProxy({
  upstreamPort: server.server.port,
  onRequest: (cmd) => {
    if (cmd === 'PULL' || cmd === 'PULLB') {
      pulls++;
      pullTimes.push(performance.now());
    }
    return 'forward';
  },
  onResponse: () => {
    if (pulls === 3 && !resolved) {
      resolved = true;
      setTimeout(() => {
        void worker.close(true);
        threePulls.resolve(undefined);
      }, 10);
    }
    return 'forward';
  },
});
const worker = new Worker(${JSON.stringify(INVALID_QUEUE)}, async () => 1, {
  embedded: false,
  connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1 },
  autorun: false,
  heartbeatInterval: 0,
  skipStalledCheck: true,
});
worker.run();
let timer: ReturnType<typeof setTimeout> | undefined;
const settled = await Promise.race([
  threePulls.promise.then(() => true),
  new Promise<boolean>((resolve) => {
    timer = setTimeout(() => resolve(false), 5_000);
  }),
]).finally(() => clearTimeout(timer));
await worker.close(true);
console.log(
  JSON.stringify({
    settled,
    pulls,
    unhandled,
    gap1: pullTimes.length >= 2 ? pullTimes[1] - pullTimes[0] : 0,
    gap2: pullTimes.length >= 3 ? pullTimes[2] - pullTimes[1] : 0,
  })
);
proxy.stop();
server.stop();
manager.shutdown();
process.exit(0);
`
      );
      const child = Bun.spawn([process.execPath, probe], {
        cwd: ROOT,
        env: { ...process.env, LOG_LEVEL: 'error' },
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const [stdout, stderr, exitCode] = await Promise.all([
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
        child.exited,
      ]);
      expect(exitCode, stderr).toBe(0);
      const result = JSON.parse(stdout.trim().split('\n').pop() ?? '{}') as {
        settled: boolean;
        pulls: number;
        unhandled: number;
        gap1: number;
        gap2: number;
      };
      // No unheard `error` is emitted (it would surface as an unhandled rejection); the
      // refusal is logged once instead, and the loop keeps retrying with backoff.
      expect(result.settled).toBe(true);
      expect(result.pulls).toBe(3);
      expect(result.unhandled).toBe(0);
      expect(result.gap1).toBeGreaterThanOrEqual(80);
      expect(result.gap2).toBeGreaterThanOrEqual(170);
      const logged = stderr.split('\n').filter((line) => line.includes('invalid characters'));
      expect(logged).toHaveLength(1);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, 20_000);
});
