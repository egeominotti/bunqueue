/**
 * Reproduce-first regressions for TLA+/TLC formal verification counterexamples:
 * - TLA-1 (SdkTransport.tla): stale bpEpoch microtask across teardown+reconnect
 *   sneaks an uncounted command onto the replacement socket, bypassing maxInFlight.
 * - TLA-3 (SdkSimpleMode.tla): stale closed-era job finishing after open->half-open
 *   hijacks the active half-open circuit-breaker probe.
 * - TLA-4 (SdkSimpleMode.tla): WorkerCircuitBreaker.tryAcquire() admits jobs after destroy().
 */

import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { decodeMessagePackFrame } from '../src/msgpack-decode.js';
import { encodeMessagePack as pack } from '../src/msgpack-encode.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { WorkerCircuitBreaker } from '../src/bunqueue/circuit-breaker.js';
import { Connection } from '../src/connection.js';
import { ConnectionClosedError } from '../src/errors.js';
import { FrameParser, frame } from '../src/frame.js';
import type { Job } from '../src/job.js';
import type { WorkerBase } from '../src/worker-base.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe('TLA+/TLC SDK concurrency regressions', () => {
  test('TLA-1: caller resumed from stale bpEpoch after teardown+reconnect rejects instead of bypassing maxInFlight', async () => {
    const sockets: Socket[] = [];
    const server = createServer((sock) => {
      sockets.push(sock);
      const parser = new FrameParser();
      sock.on('data', (chunk: Buffer) => {
        for (const payload of parser.addData(chunk)) {
          const msg = decodeMessagePackFrame(payload) as {
            cmd: string;
            reqId: string;
          };
          sock.write(frame(pack({ ok: true, reqId: msg.reqId })));
        }
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const port = (server.address() as { port: number }).port;
    const conn = new Connection({
      host: '127.0.0.1',
      port,
      maxInFlight: 1,
      commandTimeoutMs: 1000,
    });
    try {
      await conn.connect();
      // Start c1 (holds the sole slot in epoch 0) and c2 (parks on backpressure in epoch 0)
      const p1 = conn.call({ cmd: 'Ping', tag: 'c1-reply-then-drop' });
      const p2 = conn.call({ cmd: 'Ping', tag: 'stale-c2' });
      const p2Settled = p2.then(
        () => 'resolved',
        (err: unknown) => (err instanceof ConnectionClosedError ? 'closed' : String(err))
      );
      // Intercept the exact moment c1's reply calls backpressure.release(0) -> hands off to c2
      // BEFORE c2's microtask resumes: teardown (epoch 0 -> 1) and reconnect (gen 2) synchronously/first!
      const raw = conn as unknown as {
        connected: boolean;
        socket: Socket | null;
        backpressure: {
          epoch: number;
          inFlight: number;
          release: (e?: number) => void;
          clear: () => void;
        };
      };
      const origRelease = raw.backpressure.release.bind(raw.backpressure);
      let tripped = false;
      raw.backpressure.release = (epoch?: number) => {
        origRelease(epoch);
        if (!tripped) {
          tripped = true;
          // Exact TLC State 7->9: teardown increments bpEpoch (0->1), resets inFlight=0,
          // and replacement socket is already connected before c2's microtask runs!
          raw.backpressure.clear();
          expect(raw.backpressure.epoch).toBe(1);
        }
      };
      await p1;
      const p2Outcome = await p2Settled;
      expect(p2Outcome).toBe('closed');
      expect(raw.backpressure.inFlight).toBe(0);
    } finally {
      conn.close();
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  test('TLA-3 & TLA-4: stale closed-era job cannot hijack half-open probe and destroyed breaker refuses acquire', async () => {
    let finishStale!: () => void;
    let finishProbe!: () => void;
    const app = new Bunqueue('tla-cb', {
      processor: async (job) => {
        if (job.id === 'stale-closed') {
          await new Promise<void>((r) => {
            finishStale = r;
          });
          return 'stale-done';
        }
        if (job.id === 'trip') throw new Error('boom');
        if (job.id === 'probe') {
          await new Promise<void>((r) => {
            finishProbe = r;
          });
          return 'probe-done';
        }
        return 'ok';
      },
      circuitBreaker: { threshold: 1, resetTimeout: 20 },
      autorun: false,
    });
    const runJob = (id: string) =>
      (app as unknown as { processJob: (j: Job<unknown>) => Promise<unknown> }).processJob({
        id,
        name: 'work',
        data: {},
        timestamp: Date.now(),
      } as Job<unknown>);

    try {
      // 1. Start stale-closed job in 'closed' state (epoch 0)
      const pStale = runJob('stale-closed');
      // 2. Another job fails in 'closed' state -> breaker opens (epoch 1)
      await expect(runJob('trip')).rejects.toThrow('boom');
      expect(app.getCircuitState()).toBe('open');
      // 3. Wait for resetTimeout -> 'half-open' (epoch 2)
      await sleep(35);
      expect(app.getCircuitState()).toBe('half-open');
      // 4. Start the real half-open probe (epoch 2)
      const pProbe = runJob('probe');
      // 5. Now stale-closed (from epoch 0!) finishes with success — MUST NOT close the breaker!
      finishStale();
      await pStale;
      expect(app.getCircuitState()).toBe('half-open');
      // A second concurrent probe while pProbe is still running MUST still be rejected!
      await expect(runJob('intruder')).rejects.toThrow(/half-open/i);
      // 6. Now the real probe finishes -> breaker closes cleanly!
      finishProbe();
      expect(await pProbe).toBe('probe-done');
      expect(app.getCircuitState()).toBe('closed');
    } finally {
      await app.close(true);
    }

    // TLA-4: destroyed breaker must refuse tryAcquire()
    const fakeWorker = {
      pause() {},
      resume() {},
      isPaused() {
        return false;
      },
    } as unknown as WorkerBase;
    const cb = new WorkerCircuitBreaker({ threshold: 1, resetTimeout: 10 }, fakeWorker);
    cb.destroy();
    expect(cb.tryAcquire()).toBe(false);
  });
});
