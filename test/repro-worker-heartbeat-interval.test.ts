/**
 * Repro: `WorkerOptions.heartbeatInterval` reached three native `setInterval` calls
 * guarded only by `> 0`: the embedded per-job heartbeat (`runtime/control.ts`), the TCP
 * JobHeartbeat timer (`workerHeartbeat.ts`) and the worker-registration heartbeat
 * (`runtime/execution.ts`). The runtime arms an interval above 2^31 - 1 ms, or of
 * Infinity, after about 1 ms, so a 34-day interval flooded the broker with heartbeats
 * at about 870 per second. NaN and negative values disabled heartbeats; they still do,
 * as 2.9.10's `> 0` guard read them (test/repro-compat-client-worker.test.ts).
 */
import { afterEach, describe, expect, spyOn, test } from 'bun:test';
import { Worker, shutdownManager, type WorkerOptions } from '../src/client';
import { getSharedManager } from '../src/client/manager';
import { MAX_TIMER_DELAY_MS } from '../src/shared/timers';
import { MODES, closeHarness, startHarness, type CoreE2eHarness } from './docs-guide-support';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

/** About 34.7 days: above the 2^31 - 1 ms that one native timer accepts. */
const BEYOND_TIMER_LIMIT = 3_000_000_000;

const realSetTimeout = globalThis.setTimeout;
const realSetInterval = globalThis.setInterval;
const restores: Array<() => void> = [];
let harness: CoreE2eHarness | null = null;

afterEach(async () => {
  globalThis.setTimeout = realSetTimeout;
  globalThis.setInterval = realSetInterval;
  for (const restore of restores.splice(0).reverse()) restore();
  await closeHarness(harness);
  harness = null;
  shutdownManager();
});

/** Record every delay the runtime would rewrite to 1 ms; the real timers still run. */
function recordInvalidTimerDelays(): unknown[] {
  const invalid: unknown[] = [];
  const check = (ms: unknown) => {
    if (typeof ms !== 'number' || !(ms >= 0 && ms <= MAX_TIMER_DELAY_MS)) invalid.push(ms);
  };
  globalThis.setTimeout = ((fn: () => void, ms?: number, ...args: unknown[]) => {
    check(ms ?? 0);
    return realSetTimeout(fn, ms, ...args);
  }) as typeof setTimeout;
  globalThis.setInterval = ((fn: () => void, ms?: number, ...args: unknown[]) => {
    check(ms ?? 0);
    return realSetInterval(fn, ms, ...args);
  }) as typeof setInterval;
  return invalid;
}

interface HeartbeatObserver {
  workerOptions: WorkerOptions;
  snapshot(): { worker: number; job: number };
}

/** Observe registration and per-job heartbeats reaching the real broker without monkey-patching pool.send. */
function observeHeartbeats(active: CoreE2eHarness, overrides: WorkerOptions): HeartbeatObserver {
  const baseOptions = active.workerOptions(overrides);
  if (active.mode === 'embedded') {
    const manager = getSharedManager(active.dataPath);
    const workerSpy = spyOn(manager.workerManager, 'heartbeat');
    const jobSpy = spyOn(manager, 'jobHeartbeat');
    const batchSpy = spyOn(manager, 'jobHeartbeatBatch');
    restores.push(() => {
      workerSpy.mockRestore();
      jobSpy.mockRestore();
      batchSpy.mockRestore();
    });
    return {
      workerOptions: baseOptions,
      snapshot: () => ({
        worker: workerSpy.mock.calls.length,
        job: jobSpy.mock.calls.length + batchSpy.mock.calls.length,
      }),
    };
  }
  const connection = baseOptions.connection;
  if (!connection || typeof connection.port !== 'number') {
    throw new Error('Expected TCP connection port from CoreE2eHarness');
  }
  const proxy = new RealTcpFaultProxy({ upstreamPort: connection.port });
  active.addCleanup(() => proxy.stop());
  return {
    workerOptions: {
      ...baseOptions,
      connection: { ...connection, port: proxy.port },
    },
    snapshot: () => ({
      worker: proxy.commands.filter((cmd) => cmd.cmd === 'Heartbeat').length,
      job: proxy.commands.filter((cmd) => cmd.cmd === 'JobHeartbeat' || cmd.cmd === 'JobHeartbeatB')
        .length,
    }),
  };
}

for (const mode of MODES) {
  describe(`Worker heartbeatInterval beyond the timer limit [${mode}]`, () => {
    test('sends no heartbeat early and never arms an out-of-range native timer', async () => {
      harness = await startHarness('worker-heartbeat-interval', mode);
      const queue = harness.queue('long-interval');
      const started = Promise.withResolvers<undefined>();
      const release = Promise.withResolvers<undefined>();
      const observer = observeHeartbeats(harness, {
        heartbeatInterval: BEYOND_TIMER_LIMIT,
        autorun: false,
      });
      const worker = new Worker(
        queue.name,
        async () => {
          started.resolve(undefined);
          await release.promise;
          return 'done';
        },
        observer.workerOptions
      );
      harness.addCleanup(async () => {
        release.resolve(undefined);
        await worker.close(true);
      });
      const invalid = recordInvalidTimerDelays();

      worker.run();
      await queue.add('held', {});
      await started.promise;
      await Bun.sleep(60);
      const seen = { invalidDelays: [...invalid], ...observer.snapshot() };
      release.resolve(undefined);

      expect(seen).toEqual({ invalidDelays: [], worker: 0, job: 0 });
    });

    test('a valid interval still renews the lease and the registration', async () => {
      harness = await startHarness('worker-heartbeat-interval', mode);
      const queue = harness.queue('short-interval');
      const started = Promise.withResolvers<undefined>();
      const release = Promise.withResolvers<undefined>();
      const observer = observeHeartbeats(harness, {
        heartbeatInterval: 15,
        autorun: false,
      });
      const worker = new Worker(
        queue.name,
        async () => {
          started.resolve(undefined);
          await release.promise;
          return 'done';
        },
        observer.workerOptions
      );
      harness.addCleanup(async () => {
        release.resolve(undefined);
        await worker.close(true);
      });

      worker.run();
      await queue.add('held', {});
      await started.promise;
      await Bun.sleep(100);
      const seen = observer.snapshot();
      release.resolve(undefined);

      expect(seen.worker).toBeGreaterThanOrEqual(2);
      expect(seen.job).toBeGreaterThanOrEqual(2);
    });
  });
}

describe('Worker heartbeatInterval validation', () => {
  const build = (heartbeatInterval: unknown) =>
    new Worker('repro-heartbeat-validation', async () => 1, {
      embedded: true,
      autorun: false,
      heartbeatInterval: heartbeatInterval as number,
    });

  // 0, a negative value and NaN disable (2.9.10's `> 0` guard); any other value must be
  // finite and >= 1, as in SandboxedWorker. A positive interval below 1 ms ticked about
  // every millisecond, flooding the broker, and so did Infinity.
  test.each([
    [Number.POSITIVE_INFINITY, 'Infinity'],
    [0.5, '0.5'],
    [0.999, '0.999'],
    [Number.MIN_VALUE, String(Number.MIN_VALUE)],
  ])('rejects %p at construction, naming the option', (value, shown) => {
    expect(() => build(value)).toThrow(
      new RangeError(
        `Worker: heartbeatInterval must be a finite number of milliseconds >= 1 (got ${shown})`
      )
    );
  });

  test('accepts 1 ms, the smallest positive interval', async () => {
    const worker = build(1);
    try {
      expect(worker.opts.heartbeatInterval).toBe(1);
    } finally {
      await worker.close(true);
    }
  });

  test('rejects a non-numeric string with a TypeError; a numeric one is a number', async () => {
    expect(() => build('often')).toThrow(TypeError);
    const worker = build('10000');
    try {
      expect(worker.opts.heartbeatInterval).toBe(10_000);
    } finally {
      await worker.close(true);
    }
  });

  test('0, -0, a negative value and NaN disable both heartbeat timers; undefined keeps 10 s', async () => {
    for (const value of [-0, -1, Number.NEGATIVE_INFINITY, Number.NaN]) {
      const worker = build(value);
      expect(worker.opts.heartbeatInterval).toBe(0);
      await worker.close(true);
    }
    const disabled = build(0);
    const defaulted = build(undefined);
    try {
      disabled.run();
      const timers = disabled as unknown as {
        heartbeatTimer: unknown;
        workerHeartbeatTimer: unknown;
      };
      expect(timers.heartbeatTimer).toBeNull();
      expect(timers.workerHeartbeatTimer).toBeNull();
      expect(defaulted.opts.heartbeatInterval).toBe(10_000);
    } finally {
      await disabled.close(true);
      await defaulted.close(true);
    }
  });
});
