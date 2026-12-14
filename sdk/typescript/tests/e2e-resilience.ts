/** E2E: resilience + throughput — backpressure, ACKB batching, connection pool. */

import { connect, createServer, type Server, type Socket } from 'node:net';
import { decodeFrame, FrameParser, frame } from '../dist/frame.js';
import { Connection, ConnectionPool, Queue, type TelemetryEvent, Worker } from '../dist/legacy.js';
import {
  assert,
  assertEq,
  getPort,
  makeWorker,
  namedQueue,
  qname,
  test,
  waitFor,
} from './harness.ts';

interface AckBatcherProbe {
  add(item: {
    id: string;
    token: string;
    result: unknown;
    onSettled: (err?: unknown, applied?: boolean) => void;
  }): void;
  flush(): Promise<void>;
}

async function makeAckBatcher(connection: Connection) {
  const { AckBatcher } = (await import('../dist/ack-batcher.js')) as {
    AckBatcher: new (conn: Connection, maxSize: number, maxDelayMs: number) => AckBatcherProbe;
  };
  return new AckBatcher(connection, 100, 1000);
}

/** Minimal runtime-neutral MessagePack encoder for fault-injection proxy replies. */
function encodeReplyValue(value: unknown, parts: Buffer[]): void {
  if (value === null || value === undefined) {
    parts.push(Buffer.from([0xc0]));
    return;
  }
  if (typeof value === 'boolean') {
    parts.push(Buffer.from([value ? 0xc3 : 0xc2]));
    return;
  }
  if (typeof value === 'number' && Number.isInteger(value) && value >= 0 && value <= 0x7f) {
    parts.push(Buffer.from([value]));
    return;
  }
  if (typeof value === 'string') {
    const bytes = Buffer.from(value, 'utf8');
    if (bytes.length < 32) {
      parts.push(Buffer.from([0xa0 | bytes.length]), bytes);
    } else if (bytes.length < 256) {
      parts.push(Buffer.from([0xd9, bytes.length]), bytes);
    } else {
      const hdr = Buffer.allocUnsafe(3);
      hdr[0] = 0xda;
      hdr.writeUInt16BE(bytes.length, 1);
      parts.push(hdr, bytes);
    }
    return;
  }
  if (Array.isArray(value)) {
    parts.push(Buffer.from([0x90 | value.length]));
    for (const item of value) encodeReplyValue(item, parts);
    return;
  }
  if (typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>);
    parts.push(Buffer.from([0x80 | entries.length]));
    for (const [k, v] of entries) {
      encodeReplyValue(k, parts);
      encodeReplyValue(v, parts);
    }
    return;
  }
  throw new Error(`Unsupported proxy reply value type: ${typeof value}`);
}

function encodeReply(obj: Record<string, unknown>): Buffer {
  const parts: Buffer[] = [];
  encodeReplyValue(obj, parts);
  return frame(Buffer.concat(parts));
}

/** Transparent loopback TCP proxy forwarding normal traffic to the real E2E broker. */
async function startE2eTcpProxy(
  upstreamPort: number,
  onRequest: (
    cmd: string,
    payload: Record<string, unknown>
  ) => 'forward' | { reply: Record<string, unknown> }
): Promise<{ port: number; close(): Promise<void> }> {
  const sockets = new Set<Socket>();
  let closed = false;
  const server: Server = createServer((client) => {
    sockets.add(client);
    const parser = new FrameParser();
    const pending: Buffer[] = [];
    let ready = false;
    let done = false;
    const upstream = connect({ host: '127.0.0.1', port: upstreamPort }, () => {
      if (done || closed) {
        upstream.destroy();
        return;
      }
      ready = true;
      for (const buf of pending) upstream.write(buf);
      pending.length = 0;
    });
    sockets.add(upstream);
    const teardown = () => {
      if (done) return;
      done = true;
      sockets.delete(client);
      sockets.delete(upstream);
      if (!client.destroyed) client.destroy();
      if (!upstream.destroyed) upstream.destroy();
    };
    client.on('data', (chunk: Buffer) => {
      if (done || closed) return;
      for (const body of parser.addData(chunk)) {
        const payload = decodeFrame(body) as Record<string, unknown>;
        const cmd = typeof payload.cmd === 'string' ? payload.cmd : '';
        const action = onRequest(cmd, payload);
        if (action === 'forward') {
          const framed = frame(body);
          if (ready) upstream.write(framed);
          else pending.push(framed);
        } else {
          const reply: Record<string, unknown> = { ...action.reply };
          if (payload.reqId !== undefined && reply.reqId === undefined) {
            reply.reqId = payload.reqId;
          }
          client.write(encodeReply(reply));
        }
      }
    });
    upstream.on('data', (chunk: Buffer) => {
      if (!done && !closed) client.write(chunk);
    });
    client.on('close', teardown);
    client.on('error', teardown);
    upstream.on('close', teardown);
    upstream.on('error', teardown);
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const port = (server.address() as { port: number }).port;
  return {
    port,
    async close() {
      closed = true;
      for (const s of [...sockets]) s.destroy();
      sockets.clear();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

test('resilience: maxInFlight applies backpressure and still delivers every command', async () => {
  const events: TelemetryEvent[] = [];
  const queue = new Queue(qname('bp'), {
    host: '127.0.0.1',
    port: getPort(),
    maxInFlight: 1,
    onTelemetry: (e) => events.push(e),
  });
  try {
    await queue.waitUntilReady();
    // Fire many concurrent adds; with a 1-command ceiling most must park.
    const jobs = await Promise.all(Array.from({ length: 12 }, (_, i) => queue.add('t', { i })));
    assertEq(jobs.length, 12, 'all concurrent adds resolved under backpressure');
    assert(
      events.some((e) => e.type === 'backpressure'),
      'a backpressure telemetry event fired'
    );
  } finally {
    await queue.obliterate();
    queue.close();
  }
});

test('resilience: worker ackBatch (ACKB) completes every job', async () => {
  const name = qname('ackb');
  const queue = namedQueue(name);
  const completed: string[] = [];
  const worker = makeWorker(name, async (job) => ({ echoed: (job.data as { i: number }).i }), {
    concurrency: 8,
    ackBatch: { enabled: true, maxSize: 5, maxDelayMs: 5 },
  });
  worker.on('completed', (job) => completed.push(job.id));
  try {
    const jobs = await Promise.all(Array.from({ length: 25 }, (_, i) => queue.add('t', { i })));
    await waitFor(() => completed.length === 25, 20_000);
    assertEq(completed.length, 25, 'every job completed via batched ACK');
    // and the server actually recorded the acks (state completed + result stored)
    const state = await queue.getJobState(jobs[0].id);
    assertEq(state, 'completed', 'server persisted the batched ack');
  } finally {
    await worker.close();
    queue.close();
  }
});

test('resilience: ConnectionPool fans producer commands across N sockets', async () => {
  const queue = new Queue(qname('pool'), { host: '127.0.0.1', port: getPort(), poolSize: 3 });
  try {
    assert(queue.connection instanceof ConnectionPool, 'queue uses a ConnectionPool');
    assertEq((queue.connection as ConnectionPool).size, 3, 'pool has 3 connections');
    const jobs = await Promise.all(Array.from({ length: 15 }, (_, i) => queue.add('t', { i })));
    assertEq(jobs.length, 15, 'all adds via the pool resolved');
    assert(queue.connection.isConnected, 'pool reports connected');
    await waitFor(async () => (await queue.getJobCounts()).waiting >= 15, 10_000);
  } finally {
    await queue.obliterate();
    queue.close();
  }
});

test('resilience: ackBatch failed ACKB settles every item exactly once and frees slots', async () => {
  // Real Connection + transparent TCP proxy injecting a connection-wide ACKB failure.
  // Every item's onSettled must fire exactly once with the error — a throwing callback
  // (unhandled 'error' emit) must not starve the remaining items.
  const proxy = await startE2eTcpProxy(getPort(), (cmd) =>
    cmd === 'ACKB' ? { reply: { ok: false, error: 'Not authenticated' } } : 'forward'
  );
  const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
  try {
    const batcher = await makeAckBatcher(conn);
    const settled: Record<string, number> = { a: 0, b: 0, c: 0 };
    const errs: unknown[] = [];
    batcher.add({
      id: 'a',
      token: 't',
      result: 1,
      onSettled: (e) => {
        settled.a++;
        errs.push(e);
      },
    });
    batcher.add({
      id: 'b',
      token: 't',
      result: 2,
      onSettled: (e) => {
        settled.b++;
        errs.push(e);
        throw new Error('listener boom'); // must not affect c
      },
    });
    batcher.add({
      id: 'c',
      token: 't',
      result: 3,
      onSettled: (e) => {
        settled.c++;
        errs.push(e);
      },
    });
    await batcher.flush();
    assertEq(settled.a, 1, 'a settled exactly once');
    assertEq(settled.b, 1, 'b settled exactly once (no double settle)');
    assertEq(settled.c, 1, 'c settled despite b throwing');
    assert(
      errs.every((e) => e instanceof Error),
      'every callback received the ACKB error'
    );
  } finally {
    conn.close();
    await proxy.close();
  }
});

test('resilience: ACKB ignoredIndices settle duplicate IDs by position', async () => {
  const proxy = await startE2eTcpProxy(getPort(), (cmd) =>
    cmd === 'ACKB'
      ? { reply: { ok: true, data: { ignoredIds: ['same'], ignoredIndices: [1] } } }
      : 'forward'
  );
  const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
  try {
    const batcher = await makeAckBatcher(conn);
    const outcomes: Array<{ error: unknown; applied: boolean | undefined }> = [];
    for (const id of ['same', 'same', 'other']) {
      batcher.add({
        id,
        token: `token-${outcomes.length}`,
        result: null,
        onSettled: (error, applied) => outcomes.push({ error, applied }),
      });
    }
    await batcher.flush();
    assertEq(outcomes.length, 3, 'every ACKB position settled');
    assert(
      outcomes.every(({ error }) => error === undefined),
      'ignored ACKs are not errors'
    );
    assertEq(
      JSON.stringify(outcomes.map(({ applied }) => applied)),
      JSON.stringify([true, false, true]),
      'ignoredIndices selects the second duplicate ID only'
    );
  } finally {
    conn.close();
    await proxy.close();
  }
});

test('resilience: ACKB never infers duplicate positions from ignoredIds alone', async () => {
  const proxy = await startE2eTcpProxy(getPort(), (cmd) =>
    cmd === 'ACKB' ? { reply: { ok: true, data: { ignoredIds: ['same'] } } } : 'forward'
  );
  const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
  try {
    const batcher = await makeAckBatcher(conn);
    const outcomes: Array<{ error: unknown; applied: boolean | undefined }> = [];
    for (const token of ['first', 'second']) {
      batcher.add({
        id: 'same',
        token,
        result: null,
        onSettled: (error, applied) => outcomes.push({ error, applied }),
      });
    }
    await batcher.flush();
    assertEq(outcomes.length, 2, 'every ambiguous ACKB position settled');
    assert(
      outcomes.every(({ error }) => error instanceof Error),
      'ambiguity is observable'
    );
    assert(
      outcomes.every(({ applied }) => applied === undefined),
      'no position was fabricated'
    );
  } finally {
    conn.close();
    await proxy.close();
  }
});

test('resilience: ackBatch with a throwing completed-listener keeps processing (no slot leak)', async () => {
  const name = qname('ackb-throw');
  const queue = namedQueue(name);
  const seen: string[] = [];
  const worker = makeWorker(name, async (job) => ({ i: (job.data as { i: number }).i }), {
    concurrency: 1, // a single leaked slot would wedge the worker entirely
    ackBatch: { enabled: true, maxSize: 1, maxDelayMs: 1 },
  });
  worker.on('error', () => {}); // observe errors; 'completed' below still throws
  worker.on('completed', (job) => {
    seen.push(job.id);
    throw new Error('completed listener boom');
  });
  try {
    await Promise.all([
      queue.add('t', { i: 1 }),
      queue.add('t', { i: 2 }),
      queue.add('t', { i: 3 }),
    ]);
    // If the slot leaked on the first throw, jobs 2 and 3 would never run.
    await waitFor(() => seen.length === 3, 20_000);
    assertEq(seen.length, 3, 'all three jobs completed despite the throwing listener');
  } finally {
    await worker.close();
    await queue.obliterate();
    queue.close();
  }
});

test('resilience: Worker rejects a pool (single-connection ownership) — pool is producer-side', async () => {
  // Documented contract: Worker keeps a single Connection. Constructing one
  // never yields a pool; this guards against a future regression wiring a pool
  // into the worker's pull/ack path.
  const worker = new Worker(qname('wpool'), async () => ({}), {
    host: '127.0.0.1',
    port: getPort(),
    autorun: false,
  });
  try {
    assert(!(worker.connection instanceof ConnectionPool), 'worker uses a single connection');
  } finally {
    await worker.close();
  }
});
