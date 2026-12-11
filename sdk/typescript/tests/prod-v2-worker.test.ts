/**
 * RED -> GREEN regressions for TypeScript SDK production-grade v2 Findings #2 & #8:
 * - #2: Post-startup Worker.register() failure backoff & AuthError storm prevention.
 * - #8: Worker.close(false) idle long-poll hang, dead-broker UnregisterWorker, self-close deadlock, run() race.
 */

import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { decodeMessagePackFrame } from '../src/msgpack-decode.js';
import { encodeMessagePack as pack } from '../src/msgpack-encode.js';
import { AuthError } from '../src/errors.js';
import { FrameParser, frame } from '../src/frame.js';
import { serializeCommand } from '../src/serialization.js';
import { Worker } from '../src/worker.js';
import { nextPollErrorBackoff } from '../src/worker-heartbeat.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
type Cmd = Record<string, unknown>;
type CallFn = (cmd: Cmd, t?: number) => Promise<Cmd>;

function stubWorker(w: Worker, fn: CallFn): Cmd[] {
  const sent: Cmd[] = [];
  (w.connection as unknown as { call: CallFn }).call = async (c, t) => {
    serializeCommand(c as { cmd: string }, '1');
    sent.push(c);
    return fn(c, t);
  };
  return sent;
}

describe('Prod v2 #2: Post-startup register failure & AuthError backoff', () => {
  test('post-startup register() failures apply exponential backoff instead of 50ms storm', async () => {
    let regCalls = 0;
    const w = new Worker('storm-q', async () => 'ok', {
      autorun: false,
      heartbeatIntervalS: 0,
      pollTimeoutMs: 0,
    });
    w.on('error', () => {});
    stubWorker(w, async (c) => {
      if (c.cmd === 'RegisterWorker') {
        regCalls += 1;
        if (regCalls === 1) return { ok: true };
        throw new AuthError('invalid token');
      }
      return { ok: true, jobs: [], tokens: [] };
    });

    w.run();
    await w.waitUntilReady();
    (w.connection as unknown as { connectGeneration: number }).connectGeneration = 2;
    await sleep(360);
    await w.close(true);
    expect(regCalls).toBeLessThanOrEqual(3);
  });

  test('nextPollErrorBackoff treats AuthError with escalating backoff and needsReregister', () => {
    const b0 = nextPollErrorBackoff(new AuthError('bad token'), 0);
    const b1 = nextPollErrorBackoff(new AuthError('bad token'), b0.nextIdx);
    expect(b0.nextIdx).toBe(1);
    expect(b0.needsReregister).toBe(true);
    expect(b0.delayMs).toBeGreaterThanOrEqual(250);
    expect(b1.nextIdx).toBe(2);
    expect(b1.delayMs).toBeGreaterThanOrEqual(500);
  });
});

describe('Prod v2 #8: Worker close(false) idle long-poll, dead-broker unregister, self-close, run() race', () => {
  test('8a: run() is ignored once close() has started', async () => {
    const w = new Worker('run-race', async () => 'ok', { autorun: false, heartbeatIntervalS: 0 });
    const sent = stubWorker(w, async () => ({ ok: true, jobs: [], tokens: [] }));
    const closing = w.close(false);
    w.run();
    expect(w.isRunning()).toBe(false);
    await closing;
    expect(sent).toHaveLength(0);
  });

  test('8b & 8d: close(false) aborts idle 30s long-poll promptly and skips UnregisterWorker on dead broker', async () => {
    const sockets: Socket[] = [];
    const seenCmds: string[] = [];
    const srv = createServer((sock) => {
      sockets.push(sock);
      const p = new FrameParser();
      sock.on('data', (chunk) => {
        for (const payload of p.addData(chunk)) {
          const msg = decodeMessagePackFrame(payload) as { cmd: string; reqId: string };
          seenCmds.push(msg.cmd);
          if (msg.cmd !== 'PULLB') sock.write(frame(pack({ ok: true, reqId: msg.reqId })));
        }
      });
    });
    await new Promise<void>((r) => srv.listen(0, '127.0.0.1', r));
    const port = (srv.address() as { port: number }).port;

    try {
      const wIdle = new Worker('idle-poll', async () => 'ok', {
        host: '127.0.0.1',
        port,
        pollTimeoutMs: 30_000,
        heartbeatIntervalS: 0,
      });
      await wIdle.waitUntilReady();
      await sleep(30);
      const t0 = performance.now();
      await wIdle.close(false);
      expect(performance.now() - t0).toBeLessThan(600);
      expect(seenCmds).toContain('UnregisterWorker');

      seenCmds.length = 0;
      const wDead = new Worker('dead-broker', async () => 'ok', {
        host: '127.0.0.1',
        port,
        pollTimeoutMs: 30_000,
        heartbeatIntervalS: 0,
      });
      wDead.on('error', () => {});
      await wDead.waitUntilReady();
      for (const s of sockets) s.destroy();
      await sleep(30);
      expect(wDead.connection.isConnected).toBe(false);
      let dialCount = 0;
      const origConnect = wDead.connection.connect.bind(wDead.connection);
      (wDead.connection as unknown as { connect: () => Promise<void> }).connect = async () => {
        dialCount += 1;
        return origConnect();
      };
      await wDead.close(false);
      expect(dialCount).toBe(0);
    } finally {
      for (const s of sockets) s.destroy();
      await new Promise<void>((r) => srv.close(() => r()));
    }
  });

  test('8c: awaiting worker.close(false) inside processor (incl. concurrency=2 mutual self-close) never deadlocks', async () => {
    let pulled = false;
    const acked: string[] = [];
    const w = new Worker(
      'self-close',
      async (job) => {
        await w.close(false);
        return `ok:${job.id}`;
      },
      { autorun: false, concurrency: 2, heartbeatIntervalS: 0, pollTimeoutMs: 0 }
    );
    stubWorker(w, async (c) => {
      if (c.cmd === 'PULLB' && !pulled) {
        pulled = true;
        return {
          ok: true,
          jobs: [
            { id: 's1', queue: 'self-close', data: {} },
            { id: 's2', queue: 'self-close', data: {} },
          ],
          tokens: ['t1', 't2'],
        };
      }
      if (c.cmd === 'ACK') acked.push(`${c.id}=${c.result}`);
      return c.cmd === 'PULLB' ? { ok: true, jobs: [], tokens: [] } : { ok: true };
    });

    w.run();
    await w.waitUntilReady();
    const closed = new Promise<void>((r) => w.once('closed', r));
    const outcome = await Promise.race([
      closed.then(() => 'closed'),
      sleep(600).then(() => 'deadlocked'),
    ]);
    expect(outcome).toBe('closed');
    expect(acked.sort()).toEqual(['s1=ok:s1', 's2=ok:s2']);
    expect(w.isClosed()).toBe(true);
  });
});
