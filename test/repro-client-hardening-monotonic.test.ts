/**
 * Wave 8C RED -> GREEN regressions (Item #12):
 * Monotonic `performance.now()` for internal relative timers, rate-limit windows,
 * cooldowns, latencies, uptimes, batch deadlines, and job-wait TTLs — immune to
 * wall-clock `Date.now()` jumps backward or forward, while preserving real wall-clock
 * epoch timestamps (`lastSuccessAt`, `lastErrorAt`, `startedAt`).
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { Queue, shutdownManager, Worker } from '../src/client';
import { waitJobUntilFinished } from '../src/client/jobWait';
import { TcpClient } from '../src/client/tcp/client';
import { HealthTracker } from '../src/client/tcp/health';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { WorkerRateLimiter } from '../src/client/worker/workerRateLimiter';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy, type RealTcpFaultProxyOptions } from './support/real-tcp-fault-proxy';

const realDateNow = Date.now;
const ONE_HOUR_MS = 3_600_000;
const cleanups: Array<() => void | Promise<void>> = [];

function trackCleanup(fn: () => void | Promise<void>): void {
  cleanups.push(fn);
}

function setWallClockOffset(offsetMs: number): void {
  Date.now = () => realDateNow() + offsetMs;
}

function restoreWallClock(): void {
  Date.now = realDateNow;
}

afterEach(async () => {
  restoreWallClock();
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
});

function startRealBroker(
  opts: {
    authTokens?: string[];
    proxy?: Omit<RealTcpFaultProxyOptions, 'upstreamPort'>;
  } = {}
): {
  qm: QueueManager;
  server: TcpServer;
  proxy: RealTcpFaultProxy;
  port: number;
} {
  const qm = new QueueManager();
  const server = createTcpServer(qm, {
    hostname: '127.0.0.1',
    port: 0,
    ...(opts.authTokens ? { authTokens: opts.authTokens } : {}),
  });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    ...opts.proxy,
  });
  trackCleanup(() => {
    proxy.stop();
    server.stop();
    qm.shutdown();
  });
  return { qm, server, proxy, port: proxy.port };
}

describe('Item #12: Monotonic performance.now() relative timers', () => {
  test('WorkerRateLimiter sliding window and rateLimit() ignore backward and forward Date.now() jumps', async () => {
    // 1. Backward jump must NOT freeze window expiration for an hour.
    const backwardLimiter = new WorkerRateLimiter({ max: 2, duration: 80 });
    expect(backwardLimiter.tryAcquire()).toBe(true);
    expect(backwardLimiter.tryAcquire()).toBe(true);
    expect(backwardLimiter.tryAcquire()).toBe(false);

    setWallClockOffset(-ONE_HOUR_MS);
    await Bun.sleep(100);
    expect(backwardLimiter.canProcessWithinLimit()).toBe(true);
    expect(backwardLimiter.getAvailableSlots()).toBe(2);
    expect(backwardLimiter.getTimeUntilNextSlot()).toBe(0);
    expect(backwardLimiter.getRateLimiterInfo()?.current).toBe(0);
    expect(backwardLimiter.tryAcquire()).toBe(true);

    restoreWallClock();

    // 2. Forward jump must NOT expire active window entries or rateLimit() override early.
    const forwardLimiter = new WorkerRateLimiter({ max: 2, duration: 5_000 });
    expect(forwardLimiter.tryAcquire()).toBe(true);
    forwardLimiter.recordJobForLimiter();
    forwardLimiter.rateLimit(5_000);
    expect(forwardLimiter.isRateLimited()).toBe(true);

    setWallClockOffset(ONE_HOUR_MS);
    expect(forwardLimiter.isRateLimited()).toBe(true);
    expect(forwardLimiter.canProcessWithinLimit()).toBe(false);
    expect(forwardLimiter.getAvailableSlots()).toBe(0);
    expect(forwardLimiter.getTimeUntilNextSlot()).toBeGreaterThan(4_000);
    expect(forwardLimiter.getRateLimiterInfo()?.current).toBe(2);
  });

  test('HealthTracker.uptimeMs stays monotonic across Date.now() jumps while preserving epoch lastSuccessAt/lastErrorAt', async () => {
    const tracker = new HealthTracker({ pingInterval: 0, maxPingFailures: 3 });
    tracker.recordConnected();
    await Bun.sleep(30);

    setWallClockOffset(-ONE_HOUR_MS);
    const afterBackward = tracker.getHealth('connected');
    expect(afterBackward.uptimeMs).toBeGreaterThanOrEqual(20);
    expect(afterBackward.uptimeMs).toBeLessThan(5_000);

    setWallClockOffset(ONE_HOUR_MS);
    const afterForward = tracker.getHealth('connected');
    expect(afterForward.uptimeMs).toBeGreaterThanOrEqual(20);
    expect(afterForward.uptimeMs).toBeLessThan(5_000);

    restoreWallClock();
    const before = realDateNow();
    tracker.recordSuccess(5);
    tracker.recordError();
    const after = realDateNow();
    const health = tracker.getHealth('connected');
    expect(health.lastSuccessAt).toBeGreaterThanOrEqual(before);
    expect(health.lastSuccessAt).toBeLessThanOrEqual(after);
    expect(health.lastErrorAt).toBeGreaterThanOrEqual(before);
    expect(health.lastErrorAt).toBeLessThanOrEqual(after);
  });

  test('TcpConnectionPool warmCooldownUntil ignores forward Date.now() jump', async () => {
    let authAttempts = 0;
    const broker = startRealBroker({
      authTokens: ['secret'],
      proxy: {
        onRequest(cmd) {
          if (cmd === 'Auth') {
            authAttempts++;
            // Force second pooled connection to fail so pool.connect() arms the 5s warm cooldown.
            if (authAttempts === 2) return 'drop';
          }
          return 'forward';
        },
      },
    });

    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: broker.port,
      poolSize: 2,
      token: 'secret',
      connectTimeout: 500,
      commandTimeout: 500,
      pingInterval: 0,
      autoReconnect: false,
    });
    trackCleanup(() => pool.close());

    await expect(pool.connect()).rejects.toThrow();
    // Connection 1 authenticates concurrently with connection 2's drop; wait briefly for its Auth reply.
    const waitStart = performance.now();
    while (pool.getConnectedCount() < 1 && performance.now() - waitStart < 500) {
      await Bun.sleep(5);
    }
    expect(pool.getConnectedCount()).toBe(1);
    const attemptsAfterFail = authAttempts;
    expect(attemptsAfterFail).toBe(2);

    // Jump wall clock forward 1 hour: the 5s monotonic cooldown must STILL hold!
    setWallClockOffset(ONE_HOUR_MS);
    const res = await pool.send({ cmd: 'Ping' });
    expect(res.ok).toBe(true);
    await Bun.sleep(60);

    expect(authAttempts).toBe(attemptsAfterFail);
    expect(broker.server.getConnectionCount()).toBe(1);
  });

  test('TcpClient command (sendDirect, fast-path, queued) and ping latencies stay non-negative and bounded across Date.now() jumps', async () => {
    let jumpOffset = 0;
    const broker = startRealBroker({
      authTokens: ['secret'],
      proxy: {
        onRequest() {
          return { delayMs: 15 };
        },
        onResponse() {
          if (jumpOffset !== 0) setWallClockOffset(jumpOffset);
          return 'forward';
        },
      },
    });

    const client = new TcpClient({
      host: '127.0.0.1',
      port: broker.port,
      token: 'secret',
      pingInterval: 0,
      commandTimeout: 1_000,
      autoReconnect: false,
      pipelining: false,
    });
    trackCleanup(() => client.close());

    const pingLatencies: number[] = [];
    client.on('health', (event: { type: string; latency?: number }) => {
      if (event.type === 'ping_success' && typeof event.latency === 'number') {
        pingLatencies.push(event.latency);
      }
    });

    // Backward jump mid-Auth (covers sendDirect path in commands.ts:42,70)
    jumpOffset = -ONE_HOUR_MS;
    await client.connect();
    const healthAfterAuth = client.getHealth();
    expect(healthAfterAuth.avgLatencyMs).toBeGreaterThanOrEqual(0);
    expect(healthAfterAuth.avgLatencyMs).toBeLessThan(5_000);
    restoreWallClock();

    // Backward jump mid-command (covers fast-path send + queued send with pipelining: false)
    jumpOffset = -ONE_HOUR_MS;
    const [r1, r2] = await Promise.all([
      client.send({ cmd: 'Stats' }),
      client.send({ cmd: 'Stats' }),
    ]);
    expect(r1.ok).toBe(true);
    expect(r2.ok).toBe(true);
    const healthAfterBack = client.getHealth();
    expect(healthAfterBack.avgLatencyMs).toBeGreaterThanOrEqual(0);
    expect(healthAfterBack.avgLatencyMs).toBeLessThan(5_000);
    // Epoch timestamp still reflects wall clock (shifted backward by ~1 hour)
    expect(healthAfterBack.lastSuccessAt).not.toBeNull();
    expect(healthAfterBack.lastSuccessAt!).toBeGreaterThan(1_000_000_000_000);

    restoreWallClock();

    // Forward jump mid-ping
    jumpOffset = ONE_HOUR_MS;
    const pong = await client.ping();
    expect(pong).toBe(true);
    expect(pingLatencies).toHaveLength(1);
    expect(pingLatencies[0]).toBeGreaterThanOrEqual(0);
    expect(pingLatencies[0]).toBeLessThan(5_000);
    const healthAfterFwd = client.getHealth();
    expect(healthAfterFwd.avgLatencyMs).toBeGreaterThanOrEqual(0);
    expect(healthAfterFwd.avgLatencyMs).toBeLessThan(5_000);
  });

  test('Worker drained throttle ignores forward Date.now() jumps', async () => {
    const queueName = `mono-worker-${realDateNow()}-${Math.random().toString(36).slice(2, 8)}`;
    const drainedQueue = new Queue(queueName, { embedded: true });
    trackCleanup(async () => {
      await drainedQueue.obliterate();
      drainedQueue.close();
      shutdownManager();
    });

    let drainedCount = 0;
    const drainedWorker = new Worker(queueName, async () => 'ok', {
      embedded: true,
      autorun: false,
      drainDelay: 20,
      pollTimeout: 0,
    });
    trackCleanup(() => drainedWorker.close(true));
    drainedWorker.on('drained', () => {
      drainedCount++;
    });

    drainedWorker.run();
    const waitStart = performance.now();
    while (drainedCount === 0 && performance.now() - waitStart < 1_000) {
      await Bun.sleep(10);
    }
    expect(drainedCount).toBe(1);

    // Jump wall clock forward 1 hour: drained MUST remain throttled for the rest of the 1s window!
    setWallClockOffset(ONE_HOUR_MS);
    await Bun.sleep(150);
    expect(drainedCount).toBe(1);
  });

  test('WorkerExecution batchWaitDeadline ignores forward Date.now() jumps', async () => {
    const batchQueueName = `mono-batch-${realDateNow()}-${Math.random().toString(36).slice(2, 8)}`;
    const batchQueue = new Queue(batchQueueName, { embedded: true });
    trackCleanup(async () => {
      await batchQueue.obliterate();
      batchQueue.close();
      shutdownManager();
    });

    const flushedAt: number[] = [];
    const batchWorker = new Worker(
      batchQueueName,
      async () => {
        flushedAt.push(performance.now());
        return 'ok';
      },
      {
        embedded: true,
        autorun: false,
        drainDelay: 20,
        pollTimeout: 0,
        batch: { size: 5, minSize: 5, timeout: 350 },
      }
    );
    trackCleanup(() => batchWorker.close(true));

    await batchQueue.add('single', { n: 1 });
    const startedAt = performance.now();
    batchWorker.run();

    // Let the worker pull the single job and arm batchWaitDeadline = now + 350ms
    await Bun.sleep(40);
    expect(flushedAt).toHaveLength(0);

    // Jump wall clock forward 1 hour: batch must NOT flush prematurely before ~350ms elapsed!
    setWallClockOffset(ONE_HOUR_MS);
    await Bun.sleep(100);
    expect(flushedAt).toHaveLength(0);

    // Wait past the 350ms monotonic deadline: batch MUST now flush.
    const pollEnd = performance.now() + 1_000;
    while (flushedAt.length === 0 && performance.now() < pollEnd) {
      await Bun.sleep(15);
    }
    expect(flushedAt).toHaveLength(1);
    expect(flushedAt[0] - startedAt).toBeGreaterThanOrEqual(280);
  });

  test('WorkerPolling pollDeadline deduplication ignores backward Date.now() jumps', () => {
    const queueName = `mono-poll-${realDateNow()}-${Math.random().toString(36).slice(2, 8)}`;
    const worker = new Worker(queueName, async () => 'ok', {
      embedded: true,
      autorun: false,
      drainDelay: 200,
      pollTimeout: 0,
    });
    trackCleanup(async () => {
      await worker.close(true);
      shutdownManager();
    });

    const internal = worker as unknown as {
      running: boolean;
      pollTimer: unknown;
      schedulePoll: (delay: number) => void;
    };
    internal.running = true;
    internal.schedulePoll(200);
    const firstTimer = internal.pollTimer;
    expect(firstTimer).not.toBeNull();

    // A backward wall-clock jump must NOT trick schedulePoll(500) into replacing an earlier 200ms timer!
    setWallClockOffset(-ONE_HOUR_MS);
    internal.schedulePoll(500);
    expect(internal.pollTimer).toBe(firstTimer);
  });

  test('waitJobUntilFinished TTL and brokerWait holds ignore backward and forward Date.now() jumps', async () => {
    // 1. Backward jump must NOT extend a 150ms TTL to 1 hour or inflate WaitJob timeout.
    const backwardTimeouts: number[] = [];
    const backBroker = startRealBroker({
      proxy: {
        onRequest(cmd, payload) {
          if (cmd === 'WaitJob') {
            backwardTimeouts.push(payload.timeout as number);
          }
          return 'forward';
        },
      },
    });
    const backPool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: backBroker.port,
      poolSize: 1,
      pingInterval: 0,
    });
    trackCleanup(() => backPool.close());
    await backPool.connect();

    const backJob = await backBroker.qm.push('mono-wait-back', { data: { n: 1 } });
    await backBroker.qm.pull('mono-wait-back');

    const startBack = performance.now();
    const backWait = waitJobUntilFinished({ tcp: backPool }, String(backJob.id), null, 150);
    await Bun.sleep(30);
    setWallClockOffset(-ONE_HOUR_MS);

    const backOutcome = await Promise.race([
      backWait.then(
        () => 'resolved',
        (err: Error) => err.message
      ),
      Bun.sleep(1_500).then(() => 'HUNG'),
    ]);
    expect(backOutcome).toBe('waitUntilFinished timed out after 150ms');
    expect(performance.now() - startBack).toBeLessThan(1_500);
    expect(backwardTimeouts.length).toBeGreaterThanOrEqual(1);
    expect(Math.max(...backwardTimeouts)).toBeLessThanOrEqual(150);

    restoreWallClock();

    // 2. Forward jump must NOT prematurely time out or turn fast WaitJob replies into a busy loop.
    let forwardWaitCalls = 0;
    const fwdBroker = startRealBroker({
      proxy: {
        onRequest(cmd) {
          if (cmd === 'WaitJob') {
            forwardWaitCalls++;
            if (forwardWaitCalls === 1) {
              // Jump forward while the first WaitJob hold is in flight, then drop the link
              // so brokerWait handles a transient failure early in the 1000ms hold window.
              setWallClockOffset(ONE_HOUR_MS);
              return 'drop';
            }
          }
          return 'forward';
        },
      },
    });
    const fwdPool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: fwdBroker.port,
      poolSize: 1,
      pingInterval: 0,
      autoReconnect: true,
      reconnectDelay: 20,
      maxReconnectDelay: 40,
    });
    trackCleanup(() => fwdPool.close());
    await fwdPool.connect();

    const fwdJob = await fwdBroker.qm.push('mono-wait-fwd', { data: { n: 2 } });
    await fwdBroker.qm.pull('mono-wait-fwd');

    const fwdWait = waitJobUntilFinished({ tcp: fwdPool }, String(fwdJob.id), null, 2_500);
    // The 1st WaitJob had timeout 1000ms and ended immediately on disconnect; brokerWait must pace
    // for ~1000ms via monotonic performance.now() instead of spinning or timing out early!
    await Bun.sleep(180);
    expect(forwardWaitCalls).toBe(1);

    await fwdBroker.qm.ack(fwdJob.id, 'done-after-forward-jump');

    const fwdResult = await Promise.race([
      fwdWait.then(
        (v) => v,
        (e: Error) => `ERR:${e.message}`
      ),
      Bun.sleep(2_500).then(() => 'HUNG'),
    ]);
    expect(fwdResult).toBe('done-after-forward-jump');
  });
});
