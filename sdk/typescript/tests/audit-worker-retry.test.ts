/**
 * Focused RED -> GREEN regressions for TypeScript SDK audit bug #6:
 * Legacy Worker and AckBatcher bounded transient retry on ACK, ACKB, FAIL, and MoveToWait.
 */

import { describe, expect, test } from 'bun:test';
import { AckBatcher } from '../src/ack-batcher.js';
import { Connection } from '../src/connection.js';
import { ConnectionClosedError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import type { PulledJobsResponse } from '../src/responses.js';
import { Worker } from '../src/worker.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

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

describe('Audit #6: Transient retry on ACK, ACKB, FAIL, and MoveToWait', () => {
  test('Worker retries transient errors on ACK, FAIL, and MoveToWait; fails fast on permanent', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('retry-q');
    const q = new Queue<{ mode: string }>(queueName, { host: '127.0.0.1', port: brokerPort });

    let ackOkId = '';
    let failId = '';
    let ackPermId = '';
    let relId = '';
    let ackOkCalls = 0;
    let ackPermCalls = 0;
    let failCalls = 0;
    let moveCalls = 0;
    const completed: string[] = [];
    const failed: string[] = [];
    const firstBatch = createLatch(3);
    let moveResolved!: () => void;
    const moveDone = new Promise<void>((r) => (moveResolved = r));
    let w!: Worker<{ mode: string }, string>;

    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd, payload) => {
        if (cmd === 'ACK' && payload.id === ackOkId && ++ackOkCalls <= 2) {
          return { reply: { ok: false, error: 'PostgreSQL operation queue is saturated' } };
        }
        if (cmd === 'ACK' && payload.id === ackPermId) {
          ackPermCalls += 1;
          return { reply: { ok: false, error: 'Invalid lock token' } };
        }
        if (cmd === 'FAIL' && payload.id === failId && ++failCalls === 1) {
          return 'hold';
        }
        if (cmd === 'MoveToWait' && payload.id === relId) {
          if (++moveCalls === 1) return 'drop';
        }
        return 'forward';
      },
      onResponse: (payload) => {
        if (
          relId &&
          Array.isArray(payload.jobs) &&
          payload.jobs.some((j) => (j as Record<string, unknown>).id === relId)
        ) {
          w.pause();
        }
        if (moveCalls === 2 && payload.ok === true) {
          moveResolved();
        }
        return 'forward';
      },
    });

    w = new Worker<{ mode: string }, string>(
      queueName,
      async (j) => {
        if (j.data.mode === 'fail-transient') throw new Error('boom');
        if (j.data.mode === 'ack-perm') return 'perm';
        return 'ok';
      },
      {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        heartbeatIntervalS: 0,
        pollTimeoutMs: 50,
        commandTimeoutMs: 150,
        concurrency: 4,
      }
    );
    w.on('error', (err) => {
      if (err.message === 'Invalid lock token') firstBatch.tick();
    });
    w.on('completed', (j) => {
      completed.push(j.id);
      firstBatch.tick();
    });
    w.on('failed', (j) => {
      failed.push(j.id);
      firstBatch.tick();
    });

    try {
      const jAckOk = await q.add('ack-ok', { mode: 'ack-ok' });
      const jFail = await q.add('fail-transient', { mode: 'fail-transient' }, { attempts: 1 });
      const jAckPerm = await q.add('ack-perm', { mode: 'ack-perm' });
      ackOkId = jAckOk.id;
      failId = jFail.id;
      ackPermId = jAckPerm.id;

      w.run();
      await w.waitUntilReady();
      await firstBatch.done;

      const jRel = await q.add('rel-1', { mode: 'rel' });
      relId = jRel.id;
      await moveDone;
      await w.close();

      expect(completed).toEqual([ackOkId]);
      expect(failed).toEqual([failId]);
      expect(ackOkCalls).toBe(3);
      expect(ackPermCalls).toBe(1);
      expect(failCalls).toBe(2);
      expect(moveCalls).toBe(2);
      expect(await q.getJobState(ackOkId)).toBe('completed');
      expect(await q.getJobState(relId)).toBe('waiting');
    } finally {
      await w.close(true);
      q.close();
      await proxy.close();
    }
  });

  test('AckBatcher retries ACKB on transient broker error without falling back to single ACK', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('ackb-retry');
    const q = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    let ackbAttempts = 0;
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'ACKB' && ++ackbAttempts <= 2) {
          return { reply: { ok: false, error: 'Write lock acquisition timed out' } };
        }
        return 'forward';
      },
    });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });

    try {
      await q.add('a', { n: 1 });
      await q.add('b', { n: 2 });
      const pulled = await conn.call<PulledJobsResponse>({
        cmd: 'PULLB',
        queue: queueName,
        count: 2,
        owner: 'ackb-retry-owner',
        timeout: 1000,
      });
      const jobs = pulled.jobs ?? [];
      const tokens = pulled.tokens ?? [];
      expect(jobs).toHaveLength(2);

      const batcher = new AckBatcher(conn, 10, 50);
      const results: Array<[unknown, boolean | undefined]> = [];
      batcher.add({
        id: String(jobs[0].id),
        token: tokens[0],
        result: 1,
        onSettled: (e, ok) => results.push([e, ok]),
      });
      batcher.add({
        id: String(jobs[1].id),
        token: tokens[1],
        result: 2,
        onSettled: (e, ok) => results.push([e, ok]),
      });
      await batcher.flushAll();

      const ackCmds = proxy.commands
        .filter((c) => c.cmd === 'ACKB' || c.cmd === 'ACK')
        .map((c) => c.cmd);
      expect(ackCmds).toEqual(['ACKB', 'ACKB', 'ACKB']);
      expect(results).toEqual([
        [undefined, true],
        [undefined, true],
      ]);
      expect(await q.getJobState(String(jobs[0].id))).toBe('completed');
      expect(await q.getJobState(String(jobs[1].id))).toBe('completed');
    } finally {
      conn.close();
      q.close();
      await proxy.close();
    }
  });

  test('AckBatcher stops retrying immediately when stop() is called', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('ackb-stop');
    const q = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    let ackbCalls = 0;
    let firstFailed!: () => void;
    const firstFailSeen = new Promise<void>((r) => (firstFailed = r));

    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'ACKB') {
          ackbCalls += 1;
          return 'drop';
        }
        return 'forward';
      },
    });
    const conn = new Connection({
      host: '127.0.0.1',
      port: proxy.port,
      onTelemetry: (e) => {
        if (e.type === 'disconnect' && ackbCalls >= 1) firstFailed();
      },
    });

    try {
      await q.add('a', { n: 1 });
      const pulled = await conn.call<PulledJobsResponse>({
        cmd: 'PULLB',
        queue: queueName,
        count: 1,
        owner: 'ackb-stop-owner',
        timeout: 1000,
      });
      const id = String(pulled.jobs?.[0]?.id ?? '');
      const token = pulled.tokens?.[0] ?? '';

      const batcher = new AckBatcher(conn, 10, 50);
      const errors: unknown[] = [];
      batcher.add({ id, token, result: 1, onSettled: (e) => errors.push(e) });
      const t0 = performance.now();
      const flushing = batcher.flush();
      await firstFailSeen;
      batcher.stop();
      await flushing;

      expect(performance.now() - t0).toBeLessThan(250);
      expect(ackbCalls).toBe(1);
      expect(errors[0]).toBeInstanceOf(ConnectionClosedError);
    } finally {
      conn.close();
      q.close();
      await proxy.close();
    }
  });
});
