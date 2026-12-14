/**
 * Regression: Worker TCP heartbeat tick-drop idle amplification under slow RTT.
 * Uncovered at t=558.5m of Proxmox Soak v3 under tc netem (120ms +-80ms, 1.5% loss).
 *
 * Runs against a REAL QueueManager + REAL createTcpServer + REAL TcpConnectionPool / Worker,
 * using RealTcpFaultProxy strictly for wire-level RTT delay and fault injection.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { EventEmitter } from 'node:events';
import { QueueManager } from '../src/application/queueManager';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { Worker } from '../src/client/worker';
import { startHeartbeat, type HeartbeatDeps } from '../src/client/worker/workerHeartbeat';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy, type RealTcpFaultProxyOptions } from './support/real-tcp-fault-proxy';

const cleanups: Array<() => void | Promise<void>> = [];

function track(fn: () => void | Promise<void>): void {
  cleanups.push(fn);
}

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
});

interface RealHeartbeatFixture {
  qm: QueueManager;
  server: TcpServer;
  proxy: RealTcpFaultProxy;
  pool: TcpConnectionPool;
  jobId: string;
  token: string;
}

async function startHeartbeatFixture(
  proxyOpts: Omit<RealTcpFaultProxyOptions, 'upstreamPort'> = {},
  poolOpts: { commandTimeout?: number; autoReconnect?: boolean; lockTtlMs?: number } = {}
): Promise<RealHeartbeatFixture> {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    ...proxyOpts,
  });
  const pool = new TcpConnectionPool({
    host: '127.0.0.1',
    port: proxy.port,
    poolSize: 1,
    pingInterval: 0,
    commandTimeout: poolOpts.commandTimeout ?? 5_000,
    autoReconnect: poolOpts.autoReconnect ?? true,
  });
  track(() => {
    pool.close();
    proxy.stop();
    server.stop();
    qm.shutdown();
  });

  await qm.push('hb-catchup-q', { data: { slow: true } });
  const pulled = await qm.pullWithLock(
    'hb-catchup-q',
    'hb-worker',
    0,
    poolOpts.lockTtlMs ?? 30_000
  );
  if (!pulled.job || !pulled.token) throw new Error('Expected active locked job');
  await pool.connect();

  return {
    qm,
    server,
    proxy,
    pool,
    jobId: String(pulled.job.id),
    token: pulled.token,
  };
}

function makeDeps(
  fixture: RealHeartbeatFixture,
  extra: Partial<HeartbeatDeps> = {}
): HeartbeatDeps {
  const emitter = extra.emitter ?? new EventEmitter();
  if (emitter.listenerCount('error') === 0) emitter.on('error', () => {});
  return {
    pulledJobIds: new Set([fixture.jobId]),
    jobTokens: new Map([[fixture.jobId, fixture.token]]),
    tcp: fixture.pool,
    useLocks: true,
    emitter,
    ...extra,
  };
}

describe('Worker heartbeat overdue catch-up under slow RTT', () => {
  test('catches up immediately instead of sitting idle when a heartbeat RTT exceeds heartbeatInterval', async () => {
    const starts: number[] = [];
    const finishes: number[] = [];
    const hbReqIds = new Set<unknown>();
    let inFlight = 0;
    let maxInFlight = 0;
    const doneThree = Promise.withResolvers<undefined>();

    const fixture = await startHeartbeatFixture({
      onRequest(cmd, payload) {
        if (cmd === 'JobHeartbeat') {
          starts.push(performance.now());
          inFlight++;
          maxInFlight = Math.max(maxInFlight, inFlight);
          hbReqIds.add(payload.reqId);
          return { delayMs: 115 };
        }
        return 'forward';
      },
      onResponse(payload) {
        if (hbReqIds.delete(payload.reqId)) {
          inFlight--;
          finishes.push(performance.now());
          if (finishes.length === 3) doneThree.resolve(undefined);
        }
        return 'forward';
      },
    });

    const timer = startHeartbeat(makeDeps(fixture), 100);
    try {
      await doneThree.promise;
    } finally {
      timer.clear();
    }

    expect(maxInFlight).toBe(1);
    expect(starts[1] - finishes[0]).toBeLessThan(35);
    expect(starts[2] - finishes[1]).toBeLessThan(35);
  });

  test('TCP Worker keeps a tight lease alive when heartbeat RTT slightly exceeds heartbeatInterval', async () => {
    // interval=150ms, RTT=160ms (80ms up + 80ms down), lockDuration=280ms on a REAL QueueManager.
    // HB #1 arrives <=230ms (50ms margin) -> real lock renewed to ~510ms, reply at ~310ms.
    // Buggy safeInterval drops the 300ms tick -> HB #2 fires at 450ms -> arrives 530ms > 510ms (EXPIRED!).
    // Overdue catch-up fires HB #2 at ~310ms -> arrives ~390ms <= 510ms (120ms margin).
    const qm = new QueueManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const hbReqIds = new Set<unknown>();
    const heartbeatTimes: number[] = [];
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest(cmd, payload) {
        if (cmd === 'JobHeartbeat' || cmd === 'JobHeartbeatB') {
          heartbeatTimes.push(Date.now());
          hbReqIds.add(payload.reqId);
          return { delayMs: 80 };
        }
        return 'forward';
      },
      onResponse(payload) {
        if (hbReqIds.delete(payload.reqId)) {
          return { delayMs: 80 };
        }
        return 'forward';
      },
    });
    track(() => {
      proxy.stop();
      server.stop();
      qm.shutdown();
    });

    const job = await qm.push('repro-heartbeat-catchup', { data: { slow: true } });

    const release = Promise.withResolvers<undefined>();
    const lockRenewalFailures: string[][] = [];
    const renewedTicks: number[] = [];
    const worker = new Worker(
      'repro-heartbeat-catchup',
      async () => {
        await release.promise;
        return { ok: true };
      },
      {
        embedded: false,
        useLocks: true,
        lockDuration: 280,
        heartbeatInterval: 150,
        connection: {
          host: '127.0.0.1',
          port: proxy.port,
          pingInterval: 0,
          commandTimeout: 5_000,
        },
      }
    );
    track(() => worker.close(true).catch(() => {}));
    worker.on('error', () => {});
    worker.on('lockRenewalFailed', (ids) => lockRenewalFailures.push(ids));
    worker.on('locksRenewed', (ev) => renewedTicks.push(ev.count));

    const deadline = Date.now() + 4_000;
    while (renewedTicks.length < 5 && Date.now() < deadline) await Bun.sleep(20);
    release.resolve(undefined);

    const completeDeadline = Date.now() + 3_000;
    while ((await qm.getJobState(job.id)) !== 'completed' && Date.now() < completeDeadline) {
      await Bun.sleep(20);
    }

    expect(heartbeatTimes.length).toBeGreaterThanOrEqual(5);
    expect(renewedTicks.length).toBeGreaterThanOrEqual(5);
    expect(lockRenewalFailures).toEqual([]);
    expect(await qm.getJobState(job.id)).toBe('completed');
  });

  test('backs off for a full heartbeatInterval after slow thrown and resolved { ok: false } errors', async () => {
    // Mode 1: real transport Command timeout throw after ~110ms (proxy holds JobHeartbeat)
    {
      const starts: number[] = [];
      const doneTwo = Promise.withResolvers<undefined>();
      const fixture = await startHeartbeatFixture(
        {
          onRequest(cmd) {
            if (cmd === 'JobHeartbeat') {
              starts.push(performance.now());
              if (starts.length === 2) doneTwo.resolve(undefined);
              return 'hold';
            }
            return 'forward';
          },
        },
        { commandTimeout: 110, autoReconnect: true }
      );

      const timer = startHeartbeat(makeDeps(fixture), 100);
      try {
        await doneTwo.promise;
      } finally {
        timer.clear();
      }
      // 110ms command timeout + full 100ms backoff -> gap between starts >= 185ms (vs ~110ms if no backoff)
      expect(starts[1] - starts[0]).toBeGreaterThanOrEqual(185);
    }

    // Mode 2: broker { ok: false } error after 110ms RTT
    {
      const starts: number[] = [];
      const finishes: number[] = [];
      const hbReqIds = new Set<unknown>();
      const doneTwo = Promise.withResolvers<undefined>();
      const fixture = await startHeartbeatFixture({
        onRequest(cmd, payload) {
          if (cmd === 'JobHeartbeat') {
            starts.push(performance.now());
            hbReqIds.add(payload.reqId);
            return { delayMs: 110 };
          }
          return 'forward';
        },
        onResponse(payload) {
          if (hbReqIds.delete(payload.reqId)) {
            finishes.push(performance.now());
            if (finishes.length === 2) doneTwo.resolve(undefined);
            return {
              reply: { ok: false, reqId: payload.reqId, error: 'Storage unavailable' },
            };
          }
          return 'forward';
        },
      });

      const timer = startHeartbeat(makeDeps(fixture), 100);
      try {
        await doneTwo.promise;
      } finally {
        timer.clear();
      }
      expect(starts[1] - finishes[0]).toBeGreaterThanOrEqual(75);
    }
  });

  test('survives frozen errors and throwing isExpectedFailure without killing the heartbeat loop', async () => {
    let calls = 0;
    let hbWireCalls = 0;
    const doneThree = Promise.withResolvers<undefined>();
    const emitted: Error[] = [];
    const emitter = new EventEmitter();
    emitter.on('error', (err: Error) => emitted.push(err));
    emitter.on('locksRenewed', () => {
      if (calls >= 3) doneThree.resolve(undefined);
    });

    const fixture = await startHeartbeatFixture({
      onRequest(cmd) {
        if (cmd === 'JobHeartbeat') {
          hbWireCalls++;
          if (hbWireCalls === 1) {
            return { reply: { ok: false, error: 'expected-check-throws' } };
          }
        }
        return 'forward';
      },
    });

    const deps = makeDeps(fixture, {
      emitter,
      isExpectedFailure: (err) => {
        if (err instanceof Error && err.message === 'expected-check-throws') {
          throw new Error('predicate exploded');
        }
        return false;
      },
    });

    const timer = startHeartbeat(deps, 30, () => {
      calls++;
      if (calls === 1) throw Object.freeze(new Error('frozen transport error'));
      return deps.pulledJobIds;
    });
    try {
      await Promise.race([
        doneThree.promise,
        Bun.sleep(1_000).then(() => {
          throw new Error(`heartbeat loop died after ${calls} calls`);
        }),
      ]);
    } finally {
      timer.clear();
    }

    expect(calls).toBeGreaterThanOrEqual(3);
    expect(hbWireCalls).toBeGreaterThanOrEqual(2);
    expect(emitted.some((e) => e.message === 'frozen transport error')).toBe(true);
  });

  test('clear() while a slow heartbeat is in flight prevents any follow-up catch-up renewal', async () => {
    const firstEntered = Promise.withResolvers<undefined>();
    let hbCalls = 0;

    const fixture = await startHeartbeatFixture({
      onRequest(cmd) {
        if (cmd === 'JobHeartbeat') {
          hbCalls++;
          if (hbCalls === 1) {
            firstEntered.resolve(undefined);
            return { delayMs: 100 };
          }
        }
        return 'forward';
      },
    });

    const timer = startHeartbeat(makeDeps(fixture), 40);
    await firstEntered.promise;
    await Bun.sleep(60);
    timer.clear();
    await Bun.sleep(120);

    expect(hbCalls).toBe(1);
  });
});
