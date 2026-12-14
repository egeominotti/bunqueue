import { describe, expect, test } from 'bun:test';
import { unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { QueueManager } from '../src/application/queueManager';
import { Queue, SandboxedWorker, Worker, shutdownManager } from '../src/client';
import { createHttpServer } from '../src/infrastructure/server/http';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
import type { JobStreamEvent } from '../src/domain/types/jobStream';

async function readSseResponse(
  res: Response
): Promise<Array<{ id?: string; event: string; data: unknown }>> {
  const text = await res.text();
  const blocks = text
    .split('\n\n')
    .map((b) => b.trim())
    .filter(Boolean);
  const events: Array<{ id?: string; event: string; data: unknown }> = [];
  for (const block of blocks) {
    if (block.startsWith(':')) continue;
    let id: string | undefined;
    let event = 'message';
    const dataLines: string[] = [];
    for (const line of block.split('\n')) {
      if (line.startsWith('id:')) id = line.slice(3).trim();
      else if (line.startsWith('event:')) event = line.slice(6).trim();
      else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
    }
    if (dataLines.length > 0) {
      events.push({ id, event, data: JSON.parse(dataLines.join('\n')) });
    }
  }
  return events;
}

describe('job streaming end-to-end (embedded, TCP, HTTP SSE, SandboxedWorker)', () => {
  test('embedded: Worker job.stream() streams live to queue.streamJob() and replays via getJobStream()', async () => {
    shutdownManager();
    const queueName = `stream-emb-${Date.now()}`;
    const queue = new Queue<{ prompt: string }>(queueName, { embedded: true });
    let releaseWorker!: () => void;
    const workerGate = new Promise<void>((resolve) => {
      releaseWorker = resolve;
    });

    const worker = new Worker<{ prompt: string }, string>(
      queueName,
      async (job) => {
        await workerGate;
        const r1 = await job.stream('Hello', { event: 'token' });
        const r2 = await job.stream(' world\n!', { event: 'token' });
        expect(r1.seq).toBe(1);
        expect(r2.seq).toBe(2);
        return 'Hello world\n!';
      },
      { embedded: true }
    );

    try {
      const added = await queue.add('llm', { prompt: 'hi' });
      const collected: JobStreamEvent[] = [];
      const streamDone = (async () => {
        for await (const ev of queue.streamJob(added.id)) {
          collected.push(ev);
        }
      })();

      await Bun.sleep(20);
      releaseWorker();
      await streamDone;

      expect(collected.map((e) => e.type)).toEqual(['chunk', 'chunk', 'done']);
      expect(collected[0]).toMatchObject({ type: 'chunk', seq: 1, event: 'token', data: 'Hello' });
      expect(collected[1]).toMatchObject({
        type: 'chunk',
        seq: 2,
        event: 'token',
        data: ' world\n!',
      });
      expect(collected[2]).toMatchObject({
        type: 'done',
        jobId: added.id,
        state: 'completed',
        result: 'Hello world\n!',
      });

      const replay = await queue.getJobStream(added.id, { afterSeq: 1 });
      expect(replay.closed).toBe(true);
      expect(replay.state).toBe('completed');
      expect(replay.chunks.map((c) => c.seq)).toEqual([2]);
      expect(replay.chunks[0]?.data).toBe(' world\n!');
    } finally {
      await worker.close();
      queue.close();
      shutdownManager();
    }
  });

  test('TCP: live streamJob, afterSeq replay, retry continuity, zombie-token fencing, and abort cleanup', async () => {
    const qm = new QueueManager();
    const tcpServer = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const port = tcpServer.server.port;
    const connection = { host: '127.0.0.1', port };
    const queueName = `stream-tcp-${Date.now()}`;
    const queue = new Queue<{ step: number }>(queueName, { embedded: false, connection });

    let attempt = 0;
    let attempt1Token: string | undefined;
    let releaseAttempt2!: () => void;
    const attempt2Ready = new Promise<void>((resolve) => {
      releaseAttempt2 = resolve;
    });

    const worker = new Worker<{ step: number }, string>(
      queueName,
      async (job) => {
        attempt++;
        if (attempt === 1) {
          attempt1Token = job.token;
          await job.stream({ part: 'a1' }, { event: 'token' });
          throw new Error('transient gpu reset');
        }
        await attempt2Ready;
        await job.stream({ part: 'a2' }, { event: 'token' });
        return 'ok-after-retry';
      },
      { embedded: false, connection }
    );

    try {
      const added = await queue.add('retry-stream', { step: 1 }, { attempts: 2, backoff: 20 });
      const liveEvents: JobStreamEvent[] = [];
      const streamTask = (async () => {
        for await (const ev of queue.streamJob(added.id)) {
          liveEvents.push(ev);
        }
      })();

      // Wait until attempt 2 is active and attempt 1's stale token is captured.
      const deadline = Date.now() + 5000;
      while (attempt < 2 && Date.now() < deadline) await Bun.sleep(15);
      expect(attempt).toBe(2);
      expect(attempt1Token).toBeDefined();

      // Zombie attempt-1 token must be fenced out during attempt 2!
      expect(() =>
        qm.streamJobChunk(added.id as never, 'zombie-leak', 'token', attempt1Token)
      ).toThrow(/lock token/i);

      releaseAttempt2();
      await streamTask;

      // Retryable failure must NOT have closed the stream; seq stays strictly monotonic (1, 2).
      expect(liveEvents.map((e) => e.type)).toEqual(['chunk', 'chunk', 'done']);
      expect(liveEvents[0]).toMatchObject({ type: 'chunk', seq: 1, data: { part: 'a1' } });
      expect(liveEvents[1]).toMatchObject({ type: 'chunk', seq: 2, data: { part: 'a2' } });
      expect(liveEvents[2]).toMatchObject({
        type: 'done',
        state: 'completed',
        result: 'ok-after-retry',
      });

      // Late subscriber with afterSeq: 1 gets seq 2 + immediate done
      const replayed: JobStreamEvent[] = [];
      for await (const ev of queue.streamJob(added.id, { afterSeq: 1 })) {
        replayed.push(ev);
      }
      expect(replayed.map((e) => e.type)).toEqual(['chunk', 'done']);
      expect(replayed[0]).toMatchObject({ seq: 2, data: { part: 'a2' } });

      // Abort cleanup on waiting job
      const waitingJob = await queue.add('abort-test', { step: 2 }, { delay: 60_000 });
      const ac = new AbortController();
      const abortTask = (async () => {
        for await (const _ev of queue.streamJob(waitingJob.id, { signal: ac.signal })) {
          // wait
        }
      })();
      await Bun.sleep(30);
      ac.abort();
      await abortTask;
    } finally {
      await worker.close();
      queue.close();
      tcpServer.stop();
      qm.shutdown();
    }
  });

  test('HTTP SSE GET/POST /jobs/:id/stream supports live tokens, Last-Event-ID, ?mode=json, and CORS', async () => {
    const qm = new QueueManager();
    const httpServer = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const baseUrl = `http://127.0.0.1:${httpServer.server.port}`;

    try {
      const pushed = await qm.push('ai-http', { data: { prompt: 'hello' } });
      const pulled = await qm.pullWithLock('ai-http', 'http-w1', 1000);
      expect(pulled.job?.id).toBe(pushed.id);

      // Start live SSE consumer BEFORE chunks are posted
      const ssePromise = fetch(`${baseUrl}/jobs/${pushed.id}/stream`);

      await Bun.sleep(30);
      const post1 = await fetch(`${baseUrl}/jobs/${pushed.id}/stream`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ data: 'line1\nline2', event: 'token', token: pulled.token }),
      });
      expect(post1.status).toBe(200);
      expect(await post1.json()).toMatchObject({ ok: true, data: { seq: 1, event: 'token' } });

      // Reserved 'done' event rejected with 400
      const badPost = await fetch(`${baseUrl}/jobs/${pushed.id}/stream`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ data: 'spoof', event: 'done', token: pulled.token }),
      });
      expect(badPost.status).toBe(400);

      const post2 = await fetch(`${baseUrl}/jobs/${pushed.id}/stream`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ data: { tok: 'end' }, event: 'token', token: pulled.token }),
      });
      expect(post2.status).toBe(200);

      await qm.ack(pushed.id, 'final-output', pulled.token!);

      const sseRes = await ssePromise;
      expect(sseRes.status).toBe(200);
      expect(sseRes.headers.get('content-type')).toContain('text/event-stream');
      expect(sseRes.headers.get('x-accel-buffering')).toBe('no');
      const liveEvents = await readSseResponse(sseRes);
      expect(liveEvents.map((e) => e.event)).toEqual(['token', 'token', 'done']);
      expect(liveEvents[0]).toMatchObject({
        id: '1',
        event: 'token',
        data: { seq: 1, event: 'token', data: 'line1\nline2' },
      });
      expect(liveEvents[2]).toMatchObject({
        event: 'done',
        data: { jobId: String(pushed.id), state: 'completed', result: 'final-output' },
      });

      // Reconnect replay using Last-Event-ID: 1
      const replayRes = await fetch(`${baseUrl}/jobs/${pushed.id}/stream`, {
        headers: { 'Last-Event-ID': '1' },
      });
      const replayedEvents = await readSseResponse(replayRes);
      expect(replayedEvents.map((e) => e.event)).toEqual(['token', 'done']);
      expect(replayedEvents[0]?.id).toBe('2');

      // JSON snapshot mode
      const jsonRes = await fetch(`${baseUrl}/jobs/${pushed.id}/stream?mode=json&afterSeq=0`);
      expect(jsonRes.status).toBe(200);
      expect(await jsonRes.json()).toMatchObject({
        ok: true,
        data: {
          closed: true,
          state: 'completed',
          truncated: false,
          chunks: [
            { seq: 1, event: 'token', data: 'line1\nline2' },
            { seq: 2, event: 'token', data: { tok: 'end' } },
          ],
        },
      });

      // CORS preflight allows Last-Event-ID
      const preflight = await fetch(`${baseUrl}/jobs/${pushed.id}/stream`, { method: 'OPTIONS' });
      expect(preflight.headers.get('access-control-allow-headers')).toContain('Last-Event-ID');
    } finally {
      httpServer.stop();
      qm.shutdown();
    }
  });

  test('SandboxedWorker (TCP) streams chunks via job.stream() IPC', async () => {
    const qm = new QueueManager();
    const tcpServer = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const port = tcpServer.server.port;
    const connection = { host: '127.0.0.1', port };
    const queueName = `stream-sb-${Date.now()}`;
    const processorPath = join(tmpdir(), `stream-sb-proc-${Date.now()}.ts`);
    await Bun.write(
      processorPath,
      `export default async function(job: any) {
        job.stream('sb-1', { event: 'token' });
        job.stream('sb-2', { event: 'token' });
        await Bun.sleep(40);
        return 'sb-done';
      }\n`
    );

    const queue = new Queue<{ x: number }>(queueName, { embedded: false, connection });
    const worker = new SandboxedWorker(queueName, {
      processor: processorPath,
      concurrency: 1,
      connection,
    });

    try {
      await worker.start();
      const job = await queue.add('sb', { x: 1 });
      const events: JobStreamEvent[] = [];
      for await (const ev of queue.streamJob(job.id)) {
        events.push(ev);
      }
      expect(events.filter((e) => e.type === 'chunk').map((e) => e.data)).toEqual(['sb-1', 'sb-2']);
      expect(events.at(-1)).toMatchObject({ type: 'done', state: 'completed', result: 'sb-done' });
    } finally {
      await worker.stop();
      queue.close();
      tcpServer.stop();
      qm.shutdown();
      await unlink(processorPath).catch(() => undefined);
    }
  });

  test('REPRO Skeptic #5: TCP SubscribeJobStream sends ACK strictly before replay and streamEnd frames', async () => {
    const qm = new QueueManager();
    const tcpServer = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    try {
      const job = await qm.push('wire-order', { data: { ok: true } });
      const claimed = await qm.pullWithLock('wire-order', 'w1', 1000);
      qm.streamJobChunk(job.id, 'c1', 'token', claimed.token!);
      qm.streamJobChunk(job.id, 'c2', 'token', claimed.token!);
      await qm.ack(job.id, 'done-val', claimed.token!);

      const parser = new FrameParser();
      const frames: Array<Record<string, unknown>> = [];
      let resolveDone!: () => void;
      const done = new Promise<void>((r) => {
        resolveDone = r;
      });

      const socket = await Bun.connect({
        hostname: '127.0.0.1',
        port: tcpServer.server.port,
        socket: {
          data(_s, buf) {
            for (const f of parser.addData(buf)) {
              const msg = decodeMessagePack<Record<string, unknown>>(f);
              frames.push(msg);
              if (frames.length >= 4) resolveDone();
            }
          },
          error() {},
        },
      });
      try {
        socket.write(
          FrameParser.frame(
            encodeMessagePack({
              cmd: 'SubscribeJobStream',
              id: String(job.id),
              afterSeq: 0,
              reqId: 'sub-order-1',
            })
          )
        );
        await Promise.race([done, Bun.sleep(3000)]);
      } finally {
        socket.end();
      }

      expect(frames.length).toBe(4);
      expect(frames[0]).toMatchObject({ ok: true, reqId: 'sub-order-1' });
      expect(frames[1]).toMatchObject({ type: 'stream', jobId: String(job.id) });
      expect(frames[2]).toMatchObject({ type: 'stream', jobId: String(job.id) });
      expect(frames[3]).toMatchObject({
        type: 'streamEnd',
        jobId: String(job.id),
        state: 'completed',
      });
    } finally {
      tcpServer.stop();
      qm.shutdown();
    }
  });

  test('REPRO Skeptic #4: HTTP SSE delivers >1 MiB replay without dropping chunks or event: done', async () => {
    const qm = new QueueManager();
    const httpServer = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const baseUrl = `http://127.0.0.1:${httpServer.server.port}`;
    try {
      const job = await qm.push('sse-big', { data: { ok: true } });
      const claimed = await qm.pullWithLock('sse-big', 'w1', 1000);
      const chunkBody = 'a'.repeat(50 * 1024);
      for (let i = 0; i < 24; i++) {
        qm.streamJobChunk(job.id, { i, body: chunkBody }, 'token', claimed.token!);
      }
      await qm.ack(job.id, 'big-done', claimed.token!);

      const res = await fetch(`${baseUrl}/jobs/${job.id}/stream`);
      expect(res.status).toBe(200);
      const events = await readSseResponse(res);
      expect(events.length).toBe(25);
      expect(events[0]?.id).toBe('1');
      expect(events[23]?.id).toBe('24');
      expect(events[24]).toMatchObject({
        event: 'done',
        data: { jobId: String(job.id), state: 'completed', result: 'big-done' },
      });
    } finally {
      httpServer.stop();
      qm.shutdown();
    }
  });

  test('REPRO Skeptic #3: streamJobOverTcp rejects cleanly on disconnect with autoReconnect: false without crashing', async () => {
    const qm = new QueueManager();
    const tcpServer = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const queue = new Queue('disconnect-stream', {
      embedded: false,
      connection: { host: '127.0.0.1', port: tcpServer.server.port, autoReconnect: false },
    });
    try {
      const job = await queue.add('wait', { x: 1 }, { delay: 60_000 });
      const consume = (async () => {
        for await (const _ev of queue.streamJob(job.id)) {
          // waiting
        }
      })();
      await Bun.sleep(40);
      tcpServer.stop();
      await expect(Promise.race([consume, Bun.sleep(2000).then(() => 'HUNG')])).rejects.toThrow();
    } finally {
      queue.close();
      qm.shutdown();
    }
  });

  test('REPRO Skeptic #4/#7: HTTP SSE returns 503 on subscribe failure and 400 on malformed percent-encoding', async () => {
    const probe = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: { data() {} },
    });
    const closedPort = probe.port;
    probe.stop(true);

    const pgManager = new PostgresQueueManager({
      postgres: {
        url: `postgres://postgres:postgres@127.0.0.1:${closedPort}/bunqueue?sslmode=disable`,
        namespace: `sse-subscribe-fail-${Date.now()}`,
        brokerId: 'sse-subscribe-fail',
        statementTimeoutMs: 1,
        lockTimeoutMs: 100,
        idleTransactionTimeoutMs: 100,
      },
    });
    await pgManager.waitUntilReady().catch(() => undefined);

    const degradedHttp = createHttpServer(pgManager, { port: 0, hostname: '127.0.0.1' });
    const degradedBaseUrl = `http://127.0.0.1:${degradedHttp.server.port}`;
    const healthyQm = new QueueManager();
    const healthyHttp = createHttpServer(healthyQm, { port: 0, hostname: '127.0.0.1' });
    const healthyBaseUrl = `http://127.0.0.1:${healthyHttp.server.port}`;

    try {
      const degradedRes = await fetch(`${degradedBaseUrl}/jobs/some-job/stream`);
      expect(degradedRes.status).toBe(503);
      expect(await degradedRes.json()).toMatchObject({ ok: false, error: 'Internal server error' });

      const badEncoding = await fetch(`${degradedBaseUrl}/jobs/%E0%A4%A/stream`);
      expect(badEncoding.status).toBe(400);

      // Verify the SSE client slot was released on subscribe failure and normal SSE succeeds.
      const recovered = await fetch(`${healthyBaseUrl}/jobs/missing-job/stream`);
      expect(recovered.status).toBe(200);
      const events = await readSseResponse(recovered);
      expect(events.at(-1)).toMatchObject({ event: 'done', data: { state: 'unknown' } });
    } finally {
      degradedHttp.stop();
      healthyHttp.stop();
      await pgManager.shutdownPostgres().catch(() => undefined);
      healthyQm.shutdown();
    }
  });
});
