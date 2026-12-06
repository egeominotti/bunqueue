/**
 * Focused boundary tests for legacy Worker settlement retries:
 * - 5-retry bound exhaustion on persistent transient ACK refusal (6 total calls).
 * - Immediate fail-fast without retry on SerializationError and AuthError.
 * - Worker.close(true) aborting an in-flight retry backoff immediately.
 */

import { describe, expect, test } from 'bun:test';
import {
  AuthError,
  CommandError,
  ConnectionClosedError,
  SerializationError,
} from '../src/errors.js';
import { serializeCommand } from '../src/serialization.js';
import { Worker } from '../src/worker.js';
import { callWithTransientRetry, DEFAULT_SETTLEMENT_MAX_RETRIES } from '../src/worker-retry.js';

type Cmd = Record<string, unknown>;
type CallFn = (cmd: Cmd, t?: number) => Promise<Cmd>;

function stubWorker(w: Worker, fn: CallFn): void {
  (w.connection as unknown as { call: CallFn }).call = async (c, t) => {
    serializeCommand(c as { cmd: string }, '1');
    return fn(c, t);
  };
}

describe('Audit #6 bounds: exhaustion, permanent fail-fast, and force-close abort', () => {
  test('exhausts default 5-retry bound (6 total ACK attempts) and emits error without completing', async () => {
    let pulled = false;
    let ackCalls = 0;
    const completed: string[] = [];
    const errors: Error[] = [];
    let errored!: () => void;
    const errorSeen = new Promise<void>((r) => (errored = r));

    const w = new Worker('exhaust-q', async () => 'ok', {
      autorun: false,
      heartbeatIntervalS: 0,
      pollTimeoutMs: 0,
    });
    w.on('completed', (j) => completed.push(j.id));
    w.on('error', (err) => {
      errors.push(err);
      errored();
    });

    stubWorker(w, async (c) => {
      if (c.cmd === 'PULLB' && !pulled) {
        pulled = true;
        return { ok: true, jobs: [{ id: 'j-ex', queue: 'exhaust-q', data: {} }], tokens: ['t1'] };
      }
      if (c.cmd === 'PULLB') return { ok: true, jobs: [], tokens: [] };
      if (c.cmd === 'ACK') {
        ackCalls += 1;
        throw new CommandError('PostgreSQL operation queue is saturated');
      }
      return { ok: true };
    });

    w.run();
    await w.waitUntilReady();
    await errorSeen;
    await w.close();

    expect(ackCalls).toBe(DEFAULT_SETTLEMENT_MAX_RETRIES + 1);
    expect(completed).toEqual([]);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(CommandError);
  });

  test('fails fast with zero retries on SerializationError and AuthError', async () => {
    let serCalls = 0;
    await expect(
      callWithTransientRetry(
        {
          isClosed: false,
          async call() {
            serCalls += 1;
            throw new SerializationError('cannot encode');
          },
        },
        { cmd: 'ACK', id: 'j1', token: 't1' }
      )
    ).rejects.toBeInstanceOf(SerializationError);
    expect(serCalls).toBe(1);

    let authCalls = 0;
    await expect(
      callWithTransientRetry(
        {
          isClosed: false,
          async call() {
            authCalls += 1;
            throw new AuthError('invalid token');
          },
        },
        { cmd: 'ACK', id: 'j1', token: 't1' }
      )
    ).rejects.toBeInstanceOf(AuthError);
    expect(authCalls).toBe(1);
  });

  test('Worker.close(true) aborts an in-flight ACK retry backoff immediately', async () => {
    let pulled = false;
    let ackCalls = 0;
    let ackStarted!: () => void;
    const firstAckFailed = new Promise<void>((r) => (ackStarted = r));

    const w = new Worker('force-retry', async () => 'ok', {
      autorun: false,
      heartbeatIntervalS: 0,
      pollTimeoutMs: 0,
    });
    w.on('error', () => {});

    stubWorker(w, async (c) => {
      if (c.cmd === 'PULLB' && !pulled) {
        pulled = true;
        return {
          ok: true,
          jobs: [{ id: 'j-abort', queue: 'force-retry', data: {} }],
          tokens: ['t1'],
        };
      }
      if (c.cmd === 'PULLB') return { ok: true, jobs: [], tokens: [] };
      if (c.cmd === 'ACK') {
        ackCalls += 1;
        if (ackCalls === 1) ackStarted();
        throw new ConnectionClosedError('connection lost');
      }
      return { ok: true };
    });

    w.run();
    await w.waitUntilReady();
    await firstAckFailed;
    const t0 = performance.now();
    await w.close(true);
    expect(performance.now() - t0).toBeLessThan(150);
    expect(ackCalls).toBe(1);
  });
});
