/** Real-broker & wire tests for job.stream(), queue.getJobStream(), and queue.streamJob(). */

import { describe, expect, test } from 'bun:test';
import { Bunqueue as CanonicalBunqueue, Queue as CanonicalQueue } from '../dist/index.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { Connection } from '../src/connection.js';
import { ConnectionPool } from '../src/connection-pool.js';
import { ConnectionClosedError } from '../src/errors.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { startServer } from './harness.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

async function drain<T>(iter: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const item of iter) out.push(item);
  return out;
}

async function waitUntil(fn: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!fn()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await new Promise((r) => setTimeout(r, 10));
  }
}

async function killProcess(proc: {
  exitCode: number | null;
  kill: (sig?: NodeJS.Signals) => boolean;
  once: (event: string, listener: () => void) => unknown;
}): Promise<void> {
  if (proc.exitCode !== null) return;
  await new Promise<void>((resolve) => {
    proc.once('exit', () => resolve());
    proc.kill('SIGTERM');
    setTimeout(() => {
      if (proc.exitCode === null) proc.kill('SIGKILL');
      resolve();
    }, 3000).unref();
  });
}

describe('legacy job.stream() & queue.getJobStream()', () => {
  test('job.stream() validates event/data before I/O and sends StreamChunk with optional token', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qName = uniqueQueue('stream-chunk');
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queue = new Queue(qName, { host: '127.0.0.1', port: brokerPort });

    try {
      await queue.addBulk([
        { name: 'j1', data: {} },
        { name: 'j2', data: {} },
      ]);
      const pulled = await conn.call<{ jobs: Array<Record<string, unknown>>; tokens: string[] }>({
        cmd: 'PULLB',
        queue: qName,
        count: 2,
        owner: 'stream-owner',
        timeout: 2000,
      });
      expect(pulled.jobs).toHaveLength(2);
      const job = new Job(pulled.jobs[0], conn, pulled.tokens[0]);
      const noTok = new Job(pulled.jobs[1], conn);

      const mark = proxy.commands.length;
      for (const bad of ['', '   ', 'x'.repeat(65), 'a\nb', 'a\rb', 'a\0b', 'done', ' done ', 42]) {
        await expect(job.stream('hi', { event: bad as never })).rejects.toThrow(/event/i);
      }
      for (const bad of [undefined, () => {}, BigInt(1), '€'.repeat(22_000)]) {
        await expect(job.stream(bad)).rejects.toThrow(/data/i);
      }
      expect(proxy.commands.slice(mark)).toHaveLength(0);

      const r1 = await job.stream('Hello', { event: ' token ' });
      const r2 = await noTok.stream(null);
      const r3 = await noTok.stream(false);
      expect(r1).toMatchObject({ seq: 1, event: 'token' });
      expect(typeof r1.timestamp).toBe('number');
      expect(r2).toMatchObject({ seq: 1, event: 'chunk' });
      expect(r3).toMatchObject({ seq: 2, event: 'chunk' });

      const sent = proxy.commands.slice(mark).map((c) => c.payload);
      expect(sent[0]).toMatchObject({
        cmd: 'StreamChunk',
        id: job.id,
        data: 'Hello',
        event: 'token',
        token: pulled.tokens[0],
      });
      expect(sent[1]).toMatchObject({
        cmd: 'StreamChunk',
        id: noTok.id,
        data: null,
        event: 'chunk',
      });
      expect(sent[2]).toMatchObject({
        cmd: 'StreamChunk',
        id: noTok.id,
        data: false,
        event: 'chunk',
      });
      expect('token' in sent[1]).toBe(false);
      expect('token' in sent[2]).toBe(false);

      await expect(new Job({ id: 'j-3', queue: qName, data: {} }).stream('ok')).rejects.toThrow(
        /not bound/i
      );

      await conn.call({ cmd: 'ACK', id: job.id, token: pulled.tokens[0] });
      await conn.call({ cmd: 'ACK', id: noTok.id, token: pulled.tokens[1] });
    } finally {
      queue.close();
      conn.close();
      await proxy.close();
    }
  });

  test('queue.getJobStream() validates afterSeq/limit before I/O and parses result', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qName = uniqueQueue('stream-get');
    const queue = new Queue(qName, { host: '127.0.0.1', port: proxy.port });
    const setupConn = new Connection({ host: '127.0.0.1', port: brokerPort });

    try {
      const added = await queue.add('gen', {});
      const pulled = await setupConn.call<{ job: Record<string, unknown> | null; token?: string }>({
        cmd: 'PULL',
        queue: qName,
        owner: 'stream-get-owner',
        timeout: 2000,
      });
      expect(pulled.job).not.toBeNull();
      const activeJob = new Job(pulled.job!, setupConn, pulled.token);
      await activeJob.stream('Hello', { event: 'token' });
      await activeJob.stream('world', { event: 'token' });
      await setupConn.call({
        cmd: 'ACK',
        id: added.id,
        token: pulled.token,
        result: 'Hello world',
      });

      const mark = proxy.commands.length;
      for (const bad of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, '1']) {
        await expect(queue.getJobStream(added.id, { afterSeq: bad as never })).rejects.toThrow(
          /afterSeq/i
        );
      }
      for (const bad of [0, -5, 1.2, Number.NaN, '5']) {
        await expect(queue.getJobStream(added.id, { limit: bad as never })).rejects.toThrow(
          /limit/i
        );
      }
      expect(proxy.commands.slice(mark)).toHaveLength(0);

      const partial = await queue.getJobStream(added.id, { afterSeq: 1, limit: 5000 });
      expect(partial.chunks).toHaveLength(1);
      expect(partial.chunks[0]).toMatchObject({ seq: 2, event: 'token', data: 'world' });
      expect(partial.closed).toBe(true);
      expect(partial.state).toBe('completed');
      expect(partial.result).toBe('Hello world');
      expect(partial.truncated).toBe(false);

      const full = await queue.getJobStream(added.id);
      expect(full.chunks.map((c) => c.data)).toEqual(['Hello', 'world']);

      const sent = proxy.commands.slice(mark).map((c) => c.payload);
      expect(sent[0]).toMatchObject({
        cmd: 'GetJobStream',
        id: added.id,
        afterSeq: 1,
        limit: 1024,
      });
      expect(sent[1]).toMatchObject({
        cmd: 'GetJobStream',
        id: added.id,
        afterSeq: 0,
      });
      expect('limit' in sent[1]).toBe(false);
    } finally {
      setupConn.close();
      queue.close();
      await proxy.close();
    }
  });
});

describe('legacy queue.streamJob(), Bunqueue delegation, and canonical surface', () => {
  test('replays and streams chunks on dedicated auth socket, yields done, and leaves pool untouched', async () => {
    const { port: authPort, proc } = await startServer({ AUTH_TOKENS: 's3cr3t' });
    const proxy = await startRealTcpProxy({ upstreamPort: authPort });
    const qName = uniqueQueue('stream-auth');
    const pool = new ConnectionPool(2, { host: '127.0.0.1', port: proxy.port, token: 's3cr3t' });
    const queue = new Queue(qName, { connection: pool });
    const producer = new Queue(qName, { host: '127.0.0.1', port: authPort, token: 's3cr3t' });

    let firstChunkSent!: () => void;
    const readyForSub = new Promise<void>((r) => (firstChunkSent = r));
    let releaseWorker!: () => void;
    const proceedWorker = new Promise<void>((r) => (releaseWorker = r));

    const worker = new Worker(
      qName,
      async (job) => {
        await job.stream('old', { event: 't' });
        firstChunkSent();
        await proceedWorker;
        await job.stream('A', { event: 't' });
        await job.stream('B', { event: 't' });
        return 'ok';
      },
      {
        host: '127.0.0.1',
        port: authPort,
        token: 's3cr3t',
        pollTimeoutMs: 50,
        heartbeatIntervalS: 0,
      }
    );

    try {
      await worker.waitUntilReady();
      const job = await producer.add('stream-me', {});
      await readyForSub;

      const streamPromise = drain(queue.streamJob(job.id, { afterSeq: 1 }));
      await waitUntil(() => proxy.commands.some((c) => c.cmd === 'SubscribeJobStream'));
      releaseWorker();

      const events = await streamPromise;
      expect(events).toHaveLength(3);
      expect(events[0]).toMatchObject({ type: 'chunk', seq: 2, event: 't', data: 'A' });
      expect(events[1]).toMatchObject({ type: 'chunk', seq: 3, event: 't', data: 'B' });
      expect(events[2]).toEqual({
        type: 'done',
        jobId: job.id,
        state: 'completed',
        result: 'ok',
      });
      expect(proxy.commands.map((m) => m.cmd)).toEqual(['Auth', 'SubscribeJobStream']);
      expect(pool.isConnected).toBe(false);
    } finally {
      releaseWorker();
      await worker.close(true);
      producer.close();
      queue.close();
      pool.close();
      await proxy.close();
      await killProcess(proc);
    }
  });

  test('cleans up on break/abort against real broker, skips I/O on pre-abort/bad afterSeq, fails on drop/malformed', async () => {
    const brokerPort = await getSharedBrokerPort();
    let faultMode: 'none' | 'drop' | 'malformed' = 'none';
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onResponse: (payload) => {
        if (payload.type === 'stream') {
          if (faultMode === 'drop') return 'drop';
          if (faultMode === 'malformed') return { reply: { type: 'stream', jobId: 123 } };
        }
        return 'forward';
      },
    });
    const qName = uniqueQueue('stream-cleanup');
    const producer = new Queue(qName, { host: '127.0.0.1', port: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queue = new Queue(qName, { connection: conn });

    let chunkReady!: () => void;
    const waitChunk = new Promise<void>((r) => (chunkReady = r));
    let releaseWorker!: () => void;
    const holdWorker = new Promise<void>((r) => (releaseWorker = r));

    const worker = new Worker(
      qName,
      async (job) => {
        await job.stream('first', { event: 't' });
        chunkReady();
        await holdWorker;
        return 'done';
      },
      {
        host: '127.0.0.1',
        port: brokerPort,
        pollTimeoutMs: 50,
        heartbeatIntervalS: 0,
      }
    );

    const unsubCount = (id: string) =>
      proxy.commands.filter((m) => m.cmd === 'UnsubscribeJobStream' && m.payload.id === id).length;

    try {
      await worker.waitUntilReady();

      // Pre-abort and invalid args must skip all I/O.
      const pre = new AbortController();
      pre.abort();
      expect(await drain(queue.streamJob('j-pre', { signal: pre.signal }))).toEqual([]);
      await expect(drain(queue.streamJob('', { afterSeq: 0 }))).rejects.toThrow(/job id/i);
      await expect(drain(queue.streamJob('j-bad', { afterSeq: -1 }))).rejects.toThrow(/afterSeq/i);
      expect(proxy.commands).toHaveLength(0);

      // Live job streaming directly from the real broker: break and abort both unsubscribe cleanly.
      const job = await producer.add('live-stream', {});
      await waitChunk;

      for await (const ev of queue.streamJob(job.id)) {
        expect(ev).toMatchObject({ type: 'chunk', seq: 1, data: 'first' });
        break;
      }
      await waitUntil(() => unsubCount(job.id) >= 1);

      const ac = new AbortController();
      for await (const ev of queue.streamJob(job.id, { signal: ac.signal })) {
        expect(ev).toMatchObject({ type: 'chunk', seq: 1, data: 'first' });
        ac.abort();
      }
      await waitUntil(() => unsubCount(job.id) >= 2);

      // Fault-injection via real TCP proxy ONLY for mid-stream drop and malformed frame handling.
      for (const nextMode of ['drop', 'malformed'] as const) {
        faultMode = nextMode;
        await expect(drain(queue.streamJob(job.id))).rejects.toThrow(ConnectionClosedError);
      }
      faultMode = 'none';

      releaseWorker();
      expect(await producer.waitForJob<string>(job.id, 3000)).toBe('done');
    } finally {
      releaseWorker();
      await worker.close(true);
      producer.close();
      queue.close();
      conn.close();
      await proxy.close();
    }
  });

  test('Bunqueue delegates getJobStream/streamJob and canonical dist exposes them', async () => {
    const app = new Bunqueue('simple-stream', { processor: async () => 'ok', autorun: false });
    try {
      expect(
        [
          app.getJobStream,
          app.streamJob,
          CanonicalQueue.prototype.getJobStream,
          CanonicalQueue.prototype.streamJob,
          CanonicalBunqueue.prototype.getJobStream,
          CanonicalBunqueue.prototype.streamJob,
        ].every((fn) => typeof fn === 'function')
      ).toBe(true);
    } finally {
      await app.close(true);
    }
  });
});
