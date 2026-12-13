/**
 * Wave 8C RED -> GREEN regressions (Item #12):
 * Monotonic `performance.now()` for internal relative timers, rate-limit windows,
 * cooldowns, latencies, uptimes, batch deadlines, and job-wait TTLs — immune to
 * wall-clock `Date.now()` jumps backward or forward, while preserving real wall-clock
 * epoch timestamps (`lastSuccessAt`, `lastErrorAt`, `startedAt`).
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { Queue, shutdownManager, Worker } from '../src/client';
import { waitJobUntilFinished } from '../src/client/jobWait';
import { TcpClient } from '../src/client/tcp/client';
import { HealthTracker } from '../src/client/tcp/health';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { WorkerRateLimiter } from '../src/client/worker/workerRateLimiter';
import { FrameParser } from '../src/infrastructure/server/protocol/frameParser';
import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../src/shared/msgpack';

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

function encodeFrame(payload: Record<string, unknown>): Buffer {
  const body = pack(payload);
  const framed = Buffer.allocUnsafe(4 + body.byteLength);
  framed.writeUInt32BE(body.byteLength, 0);
  framed.set(body, 4);
  return framed;
}

async function startFrameServer(
  onCommand: (cmd: Record<string, unknown>, socket: Socket, connIndex: number) => void
): Promise<{
  port: number;
  connections: () => number;
  close: () => Promise<void>;
}> {
  const sockets = new Set<Socket>();
  let connectionCount = 0;

  const server = createServer((socket) => {
    const connIndex = ++connectionCount;
    sockets.add(socket);
    socket.on('error', () => {});
    socket.on('close', () => sockets.delete(socket));
    const parser = new FrameParser();
    socket.on('data', (chunk) => {
      for (const frame of parser.addData(chunk as Buffer)) {
        const msg = unpack<Record<string, unknown>>(frame);
        onCommand(msg, socket, connIndex);
      }
    });
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = (server.address() as { port: number }).port;

  const close = async () => {
    for (const s of sockets) s.destroy();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  trackCleanup(close);

  return {
    port,
    connections: () => connectionCount,
    close,
  };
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
    const srv = await startFrameServer((cmd, socket, connIndex) => {
      if (cmd.cmd === 'Auth') {
        if (connIndex === 1) {
          socket.write(encodeFrame({ ok: true, reqId: cmd.reqId }));
        } else {
          // Force second pooled connection to fail so pool.connect() arms the 5s warm cooldown.
          socket.destroy();
        }
        return;
      }
      socket.write(encodeFrame({ ok: true, reqId: cmd.reqId, data: { pong: true } }));
    });

    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: srv.port,
      poolSize: 2,
      token: 'secret',
      connectTimeout: 500,
      commandTimeout: 500,
      pingInterval: 0,
      autoReconnect: false,
    });
    trackCleanup(() => pool.close());

    await expect(pool.connect()).rejects.toThrow();
    expect(pool.getConnectedCount()).toBe(1);
    const connectionsAfterFail = srv.connections();
    expect(connectionsAfterFail).toBe(2);

    // Jump wall clock forward 1 hour: the 5s monotonic cooldown must STILL hold!
    setWallClockOffset(ONE_HOUR_MS);
    const res = await pool.send({ cmd: 'Ping' });
    expect(res.ok).toBe(true);
    await Bun.sleep(60);

    expect(srv.connections()).toBe(connectionsAfterFail);
  });

  test('TcpClient command (sendDirect, fast-path, queued) and ping latencies stay non-negative and bounded across Date.now() jumps', async () => {
    let jumpOffset = 0;
    const srv = await startFrameServer((cmd, socket) => {
      const offset = jumpOffset;
      setTimeout(() => {
        if (offset !== 0) setWallClockOffset(offset);
        if (cmd.cmd === 'Ping') {
          socket.write(encodeFrame({ ok: true, reqId: cmd.reqId, data: { pong: true } }));
        } else {
          socket.write(encodeFrame({ ok: true, reqId: cmd.reqId }));
        }
      }, 15);
    });

    const client = new TcpClient({
      host: '127.0.0.1',
      port: srv.port,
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
    const backwardTcp = {
      async send(cmd: Record<string, unknown>): Promise<Record<string, unknown>> {
        if (cmd.cmd === 'WaitJob') {
          backwardTimeouts.push(cmd.timeout as number);
          await Bun.sleep(40);
          return { ok: true, completed: false };
        }
        return { ok: true, state: 'active' };
      },
    };

    const startBack = performance.now();
    const backWait = waitJobUntilFinished({ tcp: backwardTcp }, 'job-back', null, 150);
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
    expect(Math.max(...backwardTimeouts)).toBeLessThanOrEqual(150);

    restoreWallClock();

    // 2. Forward jump must NOT prematurely time out or turn fast WaitJob replies into a busy loop.
    let forwardWaitCalls = 0;
    const forwardTcp = {
      async send(cmd: Record<string, unknown>): Promise<Record<string, unknown>> {
        if (cmd.cmd === 'WaitJob') {
          forwardWaitCalls++;
          if (forwardWaitCalls === 1) {
            // Jump forward while the first WaitJob hold is in flight, then return early.
            setWallClockOffset(ONE_HOUR_MS);
            return { ok: true, completed: false };
          }
          return { ok: true, completed: true, result: 'done-after-forward-jump' };
        }
        if (cmd.cmd === 'GetState') {
          return { ok: true, state: 'active' };
        }
        return { ok: true };
      },
    };

    const fwdWait = waitJobUntilFinished({ tcp: forwardTcp }, 'job-fwd', null, 2_000);
    // The 1st WaitJob had timeout 1000ms and returned immediately; brokerWait must pace
    // for ~1000ms via monotonic performance.now() instead of spinning or timing out early!
    await Bun.sleep(180);
    expect(forwardWaitCalls).toBe(1);

    const fwdResult = await Promise.race([
      fwdWait.then(
        (v) => v,
        (e: Error) => `ERR:${e.message}`
      ),
      Bun.sleep(2_000).then(() => 'HUNG'),
    ]);
    expect(fwdResult).toBe('done-after-forward-jump');
  });
});
