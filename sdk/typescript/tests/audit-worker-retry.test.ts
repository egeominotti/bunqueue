/**
 * Focused RED -> GREEN regressions for TypeScript SDK audit bug #6:
 * Legacy Worker and AckBatcher bounded transient retry on ACK, ACKB, FAIL, and MoveToWait.
 */

import { describe, expect, test } from 'bun:test';
import { AckBatcher } from '../src/ack-batcher.js';
import type { Connection } from '../src/connection.js';
import { CommandError, CommandTimeoutError, ConnectionClosedError } from '../src/errors.js';
import { serializeCommand } from '../src/serialization.js';
import { Worker } from '../src/worker.js';

type Cmd = Record<string, unknown>;
type CallFn = (cmd: Cmd, t?: number) => Promise<Cmd>;

function createLatch(count: number): { tick: () => void; done: Promise<void> } {
  let remaining = count;
  let resolve!: () => void;
  const done = new Promise<void>((r) => (resolve = r));
  return {
    tick: () => {
      if (--remaining === 0) resolve();
    },
    done,
  };
}

function stubWorker(w: Worker, fn: CallFn): Cmd[] {
  const sent: Cmd[] = [];
  (w.connection as unknown as { call: CallFn }).call = async (c, t) => {
    serializeCommand(c as { cmd: string }, '1');
    sent.push(c);
    return fn(c, t);
  };
  return sent;
}

describe('Audit #6: Transient retry on ACK, ACKB, FAIL, and MoveToWait', () => {
  test('Worker retries transient errors on ACK, FAIL, and MoveToWait; fails fast on permanent', async () => {
    let pulls = 0;
    let ackOkCalls = 0;
    let ackPermCalls = 0;
    let failCalls = 0;
    let moveCalls = 0;
    const completed: string[] = [];
    const failed: string[] = [];
    const latch = createLatch(4);

    const w = new Worker(
      'retry-q',
      async (j) => {
        if (j.id === 'fail-transient') throw new Error('boom');
        if (j.id === 'ack-perm') return 'perm';
        return 'ok';
      },
      { autorun: false, heartbeatIntervalS: 0, pollTimeoutMs: 0, concurrency: 4 }
    );
    w.on('error', (err) => {
      if (err.message === 'Invalid lock token') latch.tick();
    });
    w.on('completed', (j) => {
      completed.push(j.id);
      latch.tick();
    });
    w.on('failed', (j) => {
      failed.push(j.id);
      latch.tick();
    });

    stubWorker(w, async (c) => {
      if (c.cmd === 'PULLB') {
        if (pulls === 0) {
          pulls = 1;
          return {
            ok: true,
            jobs: [
              { id: 'ack-ok', queue: 'retry-q', data: {} },
              { id: 'fail-transient', queue: 'retry-q', data: {} },
              { id: 'ack-perm', queue: 'retry-q', data: {} },
            ],
            tokens: ['t1', 't2', 't3'],
          };
        }
        if (pulls === 1) {
          pulls = 2;
          w.pause();
          return {
            ok: true,
            jobs: [{ id: 'rel-1', queue: 'retry-q', data: {} }],
            tokens: ['tr1'],
          };
        }
        return { ok: true, jobs: [], tokens: [] };
      }
      if (c.cmd === 'ACK' && c.id === 'ack-ok' && ++ackOkCalls <= 2) {
        throw new CommandError('PostgreSQL operation queue is saturated');
      }
      if (c.cmd === 'ACK' && c.id === 'ack-perm') {
        ackPermCalls += 1;
        throw new CommandError('Invalid lock token');
      }
      if (c.cmd === 'FAIL' && c.id === 'fail-transient' && ++failCalls === 1) {
        throw new CommandTimeoutError('timed out');
      }
      if (c.cmd === 'MoveToWait' && c.id === 'rel-1') {
        if (++moveCalls === 1) throw new ConnectionClosedError('connection lost');
        latch.tick();
      }
      return { ok: true };
    });

    w.run();
    await w.waitUntilReady();
    await latch.done;
    await w.close();

    expect(completed).toEqual(['ack-ok']);
    expect(failed).toEqual(['fail-transient']);
    expect(ackOkCalls).toBe(3);
    expect(ackPermCalls).toBe(1);
    expect(failCalls).toBe(2);
    expect(moveCalls).toBe(2);
  });

  test('AckBatcher retries ACKB on transient broker error without falling back to single ACK', async () => {
    const seen: string[] = [];
    const conn = {
      isClosed: false,
      async call(cmd: Cmd) {
        seen.push(String(cmd.cmd));
        if (cmd.cmd === 'ACKB' && seen.length <= 2) {
          throw new CommandError('Write lock acquisition timed out');
        }
        return { ok: true };
      },
    } as unknown as Connection;
    const batcher = new AckBatcher(conn, 10, 50);
    const results: Array<[unknown, boolean | undefined]> = [];
    batcher.add({ id: 'a', token: 'ta', result: 1, onSettled: (e, ok) => results.push([e, ok]) });
    batcher.add({ id: 'b', token: 'tb', result: 2, onSettled: (e, ok) => results.push([e, ok]) });
    await batcher.flushAll();
    expect(seen).toEqual(['ACKB', 'ACKB', 'ACKB']);
    expect(results).toEqual([
      [undefined, true],
      [undefined, true],
    ]);
  });

  test('AckBatcher stops retrying immediately when stop() is called', async () => {
    let calls = 0;
    let firstFailed!: () => void;
    const firstFailSeen = new Promise<void>((r) => (firstFailed = r));
    const conn = {
      isClosed: false,
      async call() {
        calls += 1;
        if (calls === 1) firstFailed();
        throw new ConnectionClosedError('connection lost');
      },
    } as unknown as Connection;
    const batcher = new AckBatcher(conn, 10, 50);
    const errors: unknown[] = [];
    batcher.add({ id: 'a', token: 'ta', result: 1, onSettled: (e) => errors.push(e) });
    const t0 = performance.now();
    const flushing = batcher.flush();
    await firstFailSeen;
    batcher.stop();
    await flushing;
    expect(performance.now() - t0).toBeLessThan(250);
    expect(calls).toBe(1);
    expect(errors[0]).toBeInstanceOf(ConnectionClosedError);
  });
});
