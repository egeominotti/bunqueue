/**
 * Reproduce-first regressions for TLA+/TLC formal verification counterexamples:
 * - TLA-1 (SdkTransport.tla): stale bpEpoch microtask across teardown+reconnect
 *   rejects cleanly instead of bypassing maxInFlight or corrupting inFlight.
 * - TLA-3 (SdkSimpleMode.tla): stale closed-era job finishing after open->half-open
 *   cannot hijack the active half-open circuit-breaker probe.
 * - TLA-4 (SdkSimpleMode.tla): WorkerCircuitBreaker.tryAcquire() refuses jobs after destroy().
 */

import { describe, expect, test } from 'bun:test';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { WorkerCircuitBreaker } from '../src/bunqueue/circuit-breaker.js';
import { Connection } from '../src/connection.js';
import { ConnectionClosedError } from '../src/errors.js';
import type { Job } from '../src/job.js';
import { Worker } from '../src/worker.js';
import { getSharedBrokerPort, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitUntil(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await sleep(15);
  }
}

describe('TLA+/TLC SDK concurrency regressions', () => {
  test('TLA-1: caller resumed from stale bpEpoch after teardown+reconnect rejects instead of bypassing maxInFlight', async () => {
    const brokerPort = await getSharedBrokerPort();
    let tripped = false;
    let conn!: Connection;
    conn = new Connection({
      host: '127.0.0.1',
      port: brokerPort,
      maxInFlight: 1,
      commandTimeoutMs: 2000,
      onTelemetry: (ev) => {
        // Runs synchronously immediately after backpressure.release(0) hands off to c2
        // and BEFORE c2's microtask resumes: disconnect tears down and bumps bpEpoch (0 -> 1).
        if (ev.type === 'command' && !tripped) {
          tripped = true;
          conn.disconnect();
        }
      },
    });
    const raw = conn as unknown as {
      backpressure: { epoch: number; inFlight: number };
    };
    try {
      await conn.connect();
      // Start c1 (holds the sole slot in epoch 0) and c2 (parks on backpressure in epoch 0)
      const p1 = conn.call({ cmd: 'Ping' });
      const p2 = conn.call({ cmd: 'Ping' });
      const p2Settled = p2.then(
        () => 'resolved',
        (err: unknown) => (err instanceof ConnectionClosedError ? 'closed' : String(err))
      );

      const r1 = await p1;
      expect(r1.ok).toBe(true);
      expect(await p2Settled).toBe('closed');
      expect(raw.backpressure.epoch).toBe(1);
      expect(raw.backpressure.inFlight).toBe(0);

      // Reconnecting cleanly works with intact backpressure accounting.
      await conn.connect();
      expect(await conn.ping()).toBe(true);
      expect(raw.backpressure.inFlight).toBe(0);
    } finally {
      conn.close();
    }
  });

  test('TLA-3 & TLA-4: stale closed-era job cannot hijack half-open probe and destroyed breaker refuses acquire', async () => {
    const brokerPort = await getSharedBrokerPort();
    let finishStale!: () => void;
    let finishProbe!: () => void;
    let staleStarted = false;
    let probeStarted = false;
    const failedById = new Map<string, Error>();

    const app = new Bunqueue<{ kind: string }, string>(uniqueQueue('tla-cb'), {
      processor: async (job) => {
        if (job.data.kind === 'stale-closed') {
          staleStarted = true;
          await new Promise<void>((r) => {
            finishStale = r;
          });
          return 'stale-done';
        }
        if (job.data.kind === 'trip') throw new Error('boom');
        if (job.data.kind === 'probe') {
          probeStarted = true;
          await new Promise<void>((r) => {
            finishProbe = r;
          });
          return 'probe-done';
        }
        return 'ok';
      },
      concurrency: 3,
      circuitBreaker: { threshold: 1, resetTimeout: 100 },
      connection: { host: '127.0.0.1', port: brokerPort },
      pollTimeout: 30,
      heartbeatInterval: 0,
    });
    app.on('failed', (job: Job<{ kind: string }>, err: Error) => {
      failedById.set(job.id, err);
    });

    try {
      await app.worker.waitUntilReady();

      // 1. Start stale-closed job in 'closed' state (epoch 0)
      const staleJob = await app.add('work', { kind: 'stale-closed' });
      await waitUntil(() => staleStarted);

      // 2. Another job fails in 'closed' state -> breaker opens (epoch 1)
      const tripJob = await app.add('work', { kind: 'trip' }, { attempts: 1 });
      await waitUntil(() => failedById.has(tripJob.id));
      expect(app.getCircuitState()).toBe('open');

      // 3. Wait for resetTimeout -> 'half-open' (epoch 2)
      await waitUntil(() => app.getCircuitState() === 'half-open');

      // 4. Start the real half-open probe (epoch 2)
      const probeJob = await app.add('work', { kind: 'probe' });
      await waitUntil(() => probeStarted);

      // 5. Now stale-closed (from epoch 0!) finishes with success — MUST NOT close the breaker!
      finishStale();
      expect(await app.queue.waitForJob<string>(staleJob.id, 3000)).toBe('stale-done');
      expect(app.getCircuitState()).toBe('half-open');

      // A second concurrent probe while probeJob is still running MUST still be rejected!
      const intruderJob = await app.add('work', { kind: 'intruder' }, { attempts: 1 });
      await waitUntil(() => failedById.has(intruderJob.id));
      expect(failedById.get(intruderJob.id)?.message).toMatch(/half-open/i);
      expect(app.getCircuitState()).toBe('half-open');

      // 6. Now the real probe finishes -> breaker closes cleanly!
      finishProbe();
      expect(await app.queue.waitForJob<string>(probeJob.id, 3000)).toBe('probe-done');
      expect(app.getCircuitState()).toBe('closed');
    } finally {
      finishStale?.();
      finishProbe?.();
      await app.close(true);
    }

    // TLA-4: destroyed breaker must refuse tryAcquire()
    const realWorker = new Worker(uniqueQueue('tla-4'), async () => 'ok', { autorun: false });
    const cb = new WorkerCircuitBreaker({ threshold: 1, resetTimeout: 10 }, realWorker);
    try {
      cb.destroy();
      expect(cb.tryAcquire()).toBe(false);
    } finally {
      cb.destroy();
      await realWorker.close(true);
    }
  });
});
