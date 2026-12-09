/** Unit & wire tests for job.stream(), queue.getJobStream(), and queue.streamJob(). */

import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { Packr } from 'msgpackr';
import { Bunqueue as CanonicalBunqueue, Queue as CanonicalQueue } from '../dist/index.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { Connection } from '../src/connection.js';
import { ConnectionPool } from '../src/connection-pool.js';
import type { ConnectionLike, Response } from '../src/connection-types.js';
import { ConnectionClosedError } from '../src/errors.js';
import { decodeFrame, FrameParser, frame } from '../src/frame.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';

const packr = new Packr({ useRecords: false });
const pack = (msg: Record<string, unknown>) => frame(packr.pack(msg));
const chunkFrame = (jobId: string, seq: number, data: unknown, timestamp = 10) =>
  pack({ type: 'stream', jobId, chunk: { seq, event: 't', data, timestamp } });

function mockConn(responder: (cmd: Record<string, unknown>) => Response) {
  const sent: Array<Record<string, unknown>> = [];
  const conn: ConnectionLike = {
    isConnected: true,
    generation: 1,
    connect: async () => {},
    ping: async () => true,
    close: () => {},
    on: () => conn,
    call: async <R = Response>(cmd: Record<string, unknown> & { cmd: string }) => {
      sent.push(cmd);
      return responder(cmd) as R;
    },
  };
  return { conn, sent };
}

async function startMockBroker(onCommand: (msg: Record<string, unknown>, socket: Socket) => void) {
  const received: Array<Record<string, unknown>> = [];
  const sockets = new Set<Socket>();
  const state = { port: 0, received, opened: 0, closed: 0, close: async () => {} };
  const server = createServer((socket) => {
    sockets.add(socket);
    state.opened += 1;
    const parser = new FrameParser();
    socket.on('data', (chunk: Buffer) => {
      parser.forEachFrame(chunk, (payload) => {
        const msg = decodeFrame(payload) as Record<string, unknown>;
        received.push(msg);
        onCommand(msg, socket);
      });
    });
    socket.on('close', () => {
      sockets.delete(socket);
      state.closed += 1;
    });
  });
  state.close = () =>
    new Promise<void>((resolve) => {
      for (const s of sockets) s.destroy();
      server.close(() => resolve());
    });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const addr = server.address();
  state.port = typeof addr === 'object' && addr ? addr.port : 0;
  return state;
}

async function drain<T>(iter: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const item of iter) out.push(item);
  return out;
}

async function waitUntil(fn: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!fn()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await new Promise((r) => setTimeout(r, 10));
  }
}

describe('legacy job.stream() & queue.getJobStream()', () => {
  test('job.stream() validates event/data before I/O and sends StreamChunk with optional token', async () => {
    const { conn, sent } = mockConn((cmd) => ({
      ok: true,
      data: { seq: sent.length, event: String(cmd.event), timestamp: 1234 },
    }));
    const job = new Job({ id: 'j-1', queue: 'q', data: {} }, conn, 'tok-abc');
    const noTok = new Job({ id: 'j-2', queue: 'q', data: {} }, conn);

    for (const bad of ['', '   ', 'x'.repeat(65), 'a\nb', 'a\rb', 'a\0b', 'done', ' done ', 42]) {
      await expect(job.stream('hi', { event: bad as never })).rejects.toThrow(/event/i);
    }
    for (const bad of [undefined, () => {}, BigInt(1), '€'.repeat(22_000)]) {
      await expect(job.stream(bad)).rejects.toThrow(/data/i);
    }
    expect(sent).toHaveLength(0);

    expect(await job.stream('Hello', { event: ' token ' })).toEqual({
      seq: 1,
      event: 'token',
      timestamp: 1234,
    });
    expect(await noTok.stream(null)).toEqual({ seq: 2, event: 'chunk', timestamp: 1234 });
    expect(await noTok.stream(false)).toEqual({ seq: 3, event: 'chunk', timestamp: 1234 });
    expect(sent).toEqual([
      { cmd: 'StreamChunk', id: 'j-1', data: 'Hello', event: 'token', token: 'tok-abc' },
      { cmd: 'StreamChunk', id: 'j-2', data: null, event: 'chunk' },
      { cmd: 'StreamChunk', id: 'j-2', data: false, event: 'chunk' },
    ]);
    expect('token' in sent[1]).toBe(false);
    await expect(new Job({ id: 'j-3', queue: 'q', data: {} }).stream('ok')).rejects.toThrow(
      /not bound/i
    );
  });

  test('queue.getJobStream() validates afterSeq/limit before I/O and parses result', async () => {
    const sample = {
      chunks: [{ seq: 2, event: 'token', data: 'world', timestamp: 99 }],
      closed: true,
      state: 'completed',
      result: 'Hello world',
      truncated: false,
    };
    const { conn, sent } = mockConn(() => ({ ok: true, data: sample }));
    const queue = new Queue('q', { connection: conn });

    for (const bad of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, '1']) {
      await expect(queue.getJobStream('j-1', { afterSeq: bad as never })).rejects.toThrow(
        /afterSeq/i
      );
    }
    for (const bad of [0, -5, 1.2, Number.NaN, '5']) {
      await expect(queue.getJobStream('j-1', { limit: bad as never })).rejects.toThrow(/limit/i);
    }
    expect(sent).toHaveLength(0);

    expect(await queue.getJobStream('j-1', { afterSeq: 1, limit: 5000 })).toEqual(sample);
    await queue.getJobStream('j-1');
    expect(sent).toEqual([
      { cmd: 'GetJobStream', id: 'j-1', afterSeq: 1, limit: 1024 },
      { cmd: 'GetJobStream', id: 'j-1', afterSeq: 0 },
    ]);
    expect('limit' in sent[1]).toBe(false);
  });
});

describe('legacy queue.streamJob(), Bunqueue delegation, and canonical surface', () => {
  test('deduplicates chunks on dedicated auth socket, yields done, unsubscribes & closes', async () => {
    const broker = await startMockBroker((msg, socket) => {
      if (msg.cmd === 'Auth') socket.write(pack({ ok: msg.token === 's3cr3t', reqId: msg.reqId }));
      else if (msg.cmd === 'UnsubscribeJobStream')
        socket.write(pack({ ok: true, reqId: msg.reqId }));
      else if (msg.cmd === 'SubscribeJobStream') {
        for (const f of [
          pack({ ok: true, reqId: msg.reqId, data: { subscribed: true } }),
          chunkFrame('other', 1, 'x'),
          chunkFrame('j-9', 1, 'old'),
          chunkFrame('j-9', 2, 'A'),
          chunkFrame('j-9', 2, 'dup'),
          pack({ type: 'streamEnd', jobId: 'j-9', state: 'completed', result: 'ok' }),
        ])
          socket.write(f);
      }
    });
    const pool = new ConnectionPool(2, { host: '127.0.0.1', port: broker.port, token: 's3cr3t' });
    const queue = new Queue('q', { connection: pool });
    try {
      const events = await drain(queue.streamJob('j-9', { afterSeq: 1 }));
      await waitUntil(() => broker.closed >= 1);
      expect(events).toEqual([
        { type: 'chunk', seq: 2, event: 't', data: 'A', timestamp: 10 },
        { type: 'done', jobId: 'j-9', state: 'completed', result: 'ok' },
      ]);
      expect(broker.received.map((m) => m.cmd)).toEqual(['Auth', 'SubscribeJobStream']);
      expect(pool.isConnected).toBe(false);
    } finally {
      queue.close();
      pool.close();
      await broker.close();
    }
  });

  test('cleans up on break/abort, skips I/O on pre-abort/bad afterSeq, fails on drop/malformed', async () => {
    let mode: 'open' | 'drop' | 'malformed' = 'open';
    const broker = await startMockBroker((msg, socket) => {
      if (msg.cmd === 'UnsubscribeJobStream') socket.write(pack({ ok: true, reqId: msg.reqId }));
      else if (msg.cmd === 'SubscribeJobStream') {
        socket.write(pack({ ok: true, reqId: msg.reqId, data: { subscribed: true } }));
        if (mode === 'drop') return void setTimeout(() => socket.destroy(), 15);
        if (mode === 'malformed') return void socket.write(pack({ type: 'stream', jobId: 123 }));
        socket.write(chunkFrame(String(msg.id), 1, 'first'));
      }
    });
    const conn = new Connection({ host: '127.0.0.1', port: broker.port });
    const queue = new Queue('q', { connection: conn });
    const hasUnsub = (id: string) =>
      broker.received.some((m) => m.cmd === 'UnsubscribeJobStream' && m.id === id);
    try {
      const pre = new AbortController();
      pre.abort();
      expect(await drain(queue.streamJob('j-pre', { signal: pre.signal }))).toEqual([]);
      await expect(drain(queue.streamJob('', { afterSeq: 0 }))).rejects.toThrow(/job id/i);
      await expect(drain(queue.streamJob('j-bad', { afterSeq: -1 }))).rejects.toThrow(/afterSeq/i);
      expect(broker.opened).toBe(0);

      for await (const _ of queue.streamJob('j-break')) break;
      await waitUntil(() => broker.closed >= 1);
      expect(hasUnsub('j-break')).toBe(true);

      const ac = new AbortController();
      for await (const _ of queue.streamJob('j-abort', { signal: ac.signal })) ac.abort();
      await waitUntil(() => broker.closed >= 2);
      expect(hasUnsub('j-abort')).toBe(true);

      for (const nextMode of ['drop', 'malformed'] as const) {
        mode = nextMode;
        await expect(drain(queue.streamJob(`j-${nextMode}`))).rejects.toThrow(
          ConnectionClosedError
        );
      }
    } finally {
      queue.close();
      conn.close();
      await broker.close();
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
