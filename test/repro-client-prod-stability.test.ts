import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
import { TcpClient } from '../src/client/tcpClient';
import { QueueEvents } from '../src/client/events';
import { Queue } from '../src/client/queue';
import { Worker } from '../src/client/worker';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { AddBatcher } from '../src/client/queue/addBatcher';
import { BatchAccumulator } from '../src/client/bunqueue/batch';
import { WorkerCircuitBreaker } from '../src/client/bunqueue/circuitBreaker';
import { ReadScheduler } from '../src/client/job-wait/readScheduler';
import { createWrapperScript, cleanupWrapperScript } from '../src/client/sandboxed/wrapper';
import { createConnection as createPortableConnection } from '../sdk/typescript/src/canonical-transport/transport';

interface FakeBroker {
  port: number;
  sockets: Set<Socket>;
  sendFrame(socket: Socket, payload: Record<string, unknown>): void;
  close(): Promise<void>;
}

async function startFakeBroker(
  onCommand: (cmd: Record<string, unknown>, socket: Socket, connIndex: number) => void
): Promise<FakeBroker> {
  const sockets = new Set<Socket>();
  let connCounter = 0;
  const server = createServer((socket) => {
    const connIndex = ++connCounter;
    sockets.add(socket);
    const parser = new FrameParser();
    socket.on('data', (chunk: Buffer) => {
      for (const frame of parser.addData(chunk)) {
        const cmd = decodeMessagePack<Record<string, unknown>>(frame);
        onCommand(cmd, socket, connIndex);
      }
    });
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  const port = typeof address === 'object' && address ? address.port : 0;
  return {
    port,
    sockets,
    sendFrame(socket, payload) {
      if (!socket.destroyed) socket.write(FrameParser.frame(encodeMessagePack(payload)));
    },
    async close() {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

async function unusedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const addr = server.address();
  const port = typeof addr === 'object' && addr ? addr.port : 0;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

describe('production stability regressions (canonical client + portable transport)', () => {
  test('T1: forceReconnect emits disconnected and QueueEvents re-subscribes after half-open recovery', async () => {
    let subscribeCount = 0;
    let dropPingsOnConn1 = true;
    const broker = await startFakeBroker((cmd, socket, connIndex) => {
      if (cmd.cmd === 'SubscribeEvents') {
        subscribeCount++;
        broker.sendFrame(socket, { ok: true, reqId: cmd.reqId });
        if (subscribeCount === 2) {
          broker.sendFrame(socket, {
            type: 'event',
            event: {
              eventType: 'completed',
              queue: 'q-resub',
              jobId: 'job-after-recovery',
              timestamp: Date.now(),
              data: { ok: true },
            },
          });
        }
        return;
      }
      if (cmd.cmd === 'Ping') {
        if (connIndex === 1 && dropPingsOnConn1) return; // simulate half-open blackhole
        broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { pong: true } });
        return;
      }
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId });
    });

    const events = new QueueEvents('q-resub', {
      embedded: false,
      connection: {
        host: '127.0.0.1',
        port: broker.port,
        pingInterval: 40,
        commandTimeout: 60,
        maxPingFailures: 1,
        maxCommandTimeouts: 1,
        reconnectDelay: 20,
        maxReconnectDelay: 50,
      },
    });
    events.on('error', () => {});

    const received: string[] = [];
    events.on('completed', ({ jobId }) => received.push(jobId));

    try {
      await events.waitUntilReady();
      expect(subscribeCount).toBe(1);

      const deadline = Date.now() + 2000;
      while (received.length === 0 && Date.now() < deadline) {
        await Bun.sleep(25);
      }
      expect(subscribeCount).toBeGreaterThanOrEqual(2);
      expect(received).toContain('job-after-recovery');
    } finally {
      dropPingsOnConn1 = false;
      events.close();
      await broker.close();
    }
  });

  test('T2: throwing queueEvent listener does not emit malformed_frame or tear down TcpClient', async () => {
    const broker = await startFakeBroker((cmd, socket) => {
      if (cmd.cmd === 'SubscribeEvents') {
        broker.sendFrame(socket, { ok: true, reqId: cmd.reqId });
        broker.sendFrame(socket, {
          type: 'event',
          event: {
            eventType: 'waiting',
            queue: 'q-iso',
            jobId: 'j1',
            timestamp: Date.now(),
          },
        });
        return;
      }
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { pong: true } });
    });

    const client = new TcpClient({
      host: '127.0.0.1',
      port: broker.port,
      pingInterval: 0,
      commandTimeout: 1000,
    });
    const warnings: Array<{ type: string }> = [];
    client.on('warning', (w) => warnings.push(w as { type: string }));
    client.on('queueEvent', () => {
      throw new Error('user listener boom');
    });

    try {
      await client.connect();
      await client.send({ cmd: 'SubscribeEvents', queue: 'q-iso' });
      await Bun.sleep(50);
      expect(client.isConnected()).toBe(true);
      expect(warnings.some((w) => w.type === 'malformed_frame')).toBe(false);
      const ping = await client.send({ cmd: 'Ping' });
      expect(ping.ok).toBe(true);
    } finally {
      client.close();
      await broker.close();
    }
  });

  test('T3: TcpClient.send with autoReconnect:false fails fast on connect refusal instead of hanging', async () => {
    const deadPort = await unusedPort();
    const client = new TcpClient({
      host: '127.0.0.1',
      port: deadPort,
      autoReconnect: false,
      commandTimeout: 5000,
      connectTimeout: 500,
      pingInterval: 0,
    });
    client.on('error', () => {});

    const start = Date.now();
    try {
      await expect(client.send({ cmd: 'Ping' })).rejects.toThrow();
      expect(Date.now() - start).toBeLessThan(1500);
    } finally {
      client.close();
    }
  });

  test('T4: throwing connected listener does not leave queued commands stuck', async () => {
    const broker = await startFakeBroker((cmd, socket) => {
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { pong: true } });
    });
    const client = new TcpClient({
      host: '127.0.0.1',
      port: broker.port,
      pingInterval: 0,
      commandTimeout: 500,
    });
    client.on('connected', () => {
      throw new Error('connected listener boom');
    });
    try {
      const reply = await client.send({ cmd: 'Ping' });
      expect(reply.ok).toBe(true);
    } finally {
      client.close();
      await broker.close();
    }
  });

  test('T5: TcpClient health totalCommands does not double-count successful commands', async () => {
    const broker = await startFakeBroker((cmd, socket) => {
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { pong: true } });
    });
    const client = new TcpClient({
      host: '127.0.0.1',
      port: broker.port,
      pingInterval: 0,
    });
    try {
      await client.connect();
      await client.send({ cmd: 'Ping' });
      await client.send({ cmd: 'Ping' });
      await client.send({ cmd: 'Ping' });
      expect(client.getHealth().totalCommands).toBe(3);
    } finally {
      client.close();
      await broker.close();
    }
  });

  test('T6: Worker TCP long-poll grants timeout headroom over short commandTimeout', async () => {
    let connCount = 0;
    let pollReplies = 0;
    const broker = await startFakeBroker((cmd, socket, connIndex) => {
      if (connIndex > connCount) connCount = connIndex;
      if (cmd.cmd === 'PULL' || cmd.cmd === 'PULLB') {
        const wait = typeof cmd.timeout === 'number' ? cmd.timeout : 0;
        setTimeout(() => {
          pollReplies++;
          broker.sendFrame(
            socket,
            cmd.cmd === 'PULL'
              ? { ok: true, reqId: cmd.reqId, job: null, token: null }
              : { ok: true, reqId: cmd.reqId, jobs: [], tokens: [] }
          );
        }, wait);
        return;
      }
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { ok: true } });
    });

    const errors: Error[] = [];
    const worker = new Worker('q-longpoll', async () => ({ ok: true }), {
      embedded: false,
      concurrency: 2,
      pollTimeout: 300,
      heartbeatInterval: 0,
      connection: {
        host: '127.0.0.1',
        port: broker.port,
        poolSize: 1,
        commandTimeout: 150,
        maxCommandTimeouts: 1,
        pingInterval: 0,
      },
    });
    worker.on('error', (err) => errors.push(err));

    try {
      await Bun.sleep(750);
      expect(pollReplies).toBeGreaterThanOrEqual(2);
      expect(errors.filter((e) => e.message.includes('Command timeout'))).toHaveLength(0);
      // 1 worker pool socket + 1 stalled subscription socket = at most 2 connections (no reconnect storm)
      expect(connCount).toBeLessThanOrEqual(2);
    } finally {
      await worker.close(true);
      await broker.close();
    }
  });

  test('T7: Worker caps buffered jobs when groupLimiter blocks a hot group', async () => {
    let pulledCount = 0;
    let nextId = 1;
    const broker = await startFakeBroker((cmd, socket) => {
      if (cmd.cmd === 'PULLB' || cmd.cmd === 'PULL') {
        const count = cmd.cmd === 'PULL' ? 1 : Number(cmd.count ?? 1);
        const jobs: Array<Record<string, unknown>> = [];
        const tokens: string[] = [];
        for (let i = 0; i < count && nextId <= 300; i++) {
          const id = String(nextId++);
          pulledCount++;
          jobs.push({
            id,
            name: 'hot-job',
            queue: 'q-group-cap',
            data: { tenant: 'hot' },
            priority: 0,
            createdAt: Date.now(),
            runAt: Date.now(),
            startedAt: Date.now(),
            attempts: 0,
            maxAttempts: 3,
            backoff: 1000,
            lifo: false,
          });
          tokens.push(`tok-${id}`);
        }
        if (cmd.cmd === 'PULL') {
          broker.sendFrame(socket, {
            ok: true,
            reqId: cmd.reqId,
            job: jobs[0] ?? null,
            token: tokens[0] ?? null,
          });
        } else {
          broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, jobs, tokens });
        }
        return;
      }
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { ok: true } });
    });

    let releaseFirst!: () => void;
    const firstBlocked = new Promise<void>((r) => (releaseFirst = r));
    const worker = new Worker(
      'q-group-cap',
      async () => {
        await firstBlocked;
        return { ok: true };
      },
      {
        embedded: false,
        concurrency: 10,
        batchSize: 10,
        heartbeatInterval: 0,
        limiter: { groupKey: 'tenant', max: 1, duration: 0 },
        connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
      }
    );
    worker.on('error', () => {});

    try {
      await Bun.sleep(350);
      // Without a cap this drains all 300 jobs in ~300ms; bounded pull-ahead must cap buffered jobs.
      expect(pulledCount).toBeLessThanOrEqual(80);
    } finally {
      releaseFirst();
      await worker.close(true);
      await broker.close();
    }
  });

  test('T8: Worker without error listener does not throw unhandled error on FAIL/RegisterWorker rejections', async () => {
    let sentJob = false;
    const broker = await startFakeBroker((cmd, socket) => {
      if (cmd.cmd === 'FAIL') {
        broker.sendFrame(socket, { ok: false, reqId: cmd.reqId, error: 'transient broker error' });
        return;
      }
      if ((cmd.cmd === 'PULL' || cmd.cmd === 'PULLB') && !sentJob) {
        sentJob = true;
        const job = {
          id: 'fail-err-1',
          name: 'boom',
          queue: 'q-no-err-listener',
          data: {},
          priority: 0,
          createdAt: Date.now(),
          runAt: Date.now(),
          startedAt: Date.now(),
          attempts: 0,
          maxAttempts: 3,
          backoff: 1000,
          lifo: false,
        };
        broker.sendFrame(
          socket,
          cmd.cmd === 'PULL'
            ? { ok: true, reqId: cmd.reqId, job, token: 'tok-1' }
            : { ok: true, reqId: cmd.reqId, jobs: [job], tokens: ['tok-1'] }
        );
        return;
      }
      if (cmd.cmd === 'PULL' || cmd.cmd === 'PULLB') {
        broker.sendFrame(socket, {
          ok: true,
          reqId: cmd.reqId,
          jobs: [],
          tokens: [],
          job: null,
          token: null,
        });
        return;
      }
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { ok: true } });
    });

    let uncaught: unknown = null;
    const onUncaught = (err: unknown) => {
      uncaught = err;
    };
    process.on('uncaughtException', onUncaught);

    const worker = new Worker(
      'q-no-err-listener',
      async () => {
        throw new Error('job failed');
      },
      {
        embedded: false,
        concurrency: 1,
        heartbeatInterval: 0,
        pollTimeout: 0,
        drainDelay: 100,
        connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
      }
    );

    try {
      await Bun.sleep(150);
      expect(uncaught).toBeNull();
    } finally {
      process.off('uncaughtException', onUncaught);
      await worker.close(true);
      await broker.close();
    }
  });

  test('T9: Worker retries RegisterWorker after initial registration failure and reconnect', async () => {
    let registerCalls = 0;
    const broker = await startFakeBroker((cmd, socket) => {
      if (cmd.cmd === 'RegisterWorker') {
        registerCalls++;
        if (registerCalls === 1) {
          // Drop connection before replying so RegisterWorker rejects and leaves registered=false
          socket.destroy();
          return;
        }
        broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { ok: true } });
        return;
      }
      if (cmd.cmd === 'PULL' || cmd.cmd === 'PULLB') {
        broker.sendFrame(socket, {
          ok: true,
          reqId: cmd.reqId,
          jobs: [],
          tokens: [],
          job: null,
          token: null,
        });
        return;
      }
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { ok: true } });
    });

    const worker = new Worker('q-reregister', async () => ({ ok: true }), {
      embedded: false,
      concurrency: 1,
      heartbeatInterval: 0,
      pollTimeout: 0,
      drainDelay: 50,
      connection: {
        host: '127.0.0.1',
        port: broker.port,
        pingInterval: 0,
        reconnectDelay: 20,
        maxReconnectDelay: 50,
      },
    });
    worker.on('error', () => {});

    try {
      const deadline = Date.now() + 800;
      while (registerCalls < 2 && Date.now() < deadline) {
        await Bun.sleep(25);
      }
      expect(registerCalls).toBeGreaterThanOrEqual(2);
    } finally {
      await worker.close(true);
      await broker.close();
    }
  });

  test('T10: AckBatcher.stop() rejects buffered pendingAcks instead of hanging forever', async () => {
    const batcher = new AckBatcher({ batchSize: 100, interval: 60_000, embedded: false });
    const pending = batcher.queue('job-1', { ok: true });
    batcher.stop();

    const settled = await Promise.race([
      pending.then(
        () => 'resolved',
        (err: Error) => `rejected:${err.message}`
      ),
      Bun.sleep(100).then(() => 'hung'),
    ]);
    expect(settled).toBe('rejected:AckBatcher stopped');
  });

  test('T11: throwing active listener does not deadlock BatchExecution or worker.close()', async () => {
    const queue = new Queue<{ n: number }>('q-batch-active-throw', { embedded: true });
    await queue.obliterateAsync();
    await queue.add('j1', { n: 1 });
    await queue.add('j2', { n: 2 });

    const errors: Error[] = [];
    let batchExecuted = 0;
    const worker = new Worker<{ n: number }, { sum: number }>(
      'q-batch-active-throw',
      async (job) => {
        batchExecuted++;
        const all = job.getBatch?.() ?? [];
        return { sum: all.reduce((s, j) => s + j.data.n, 0) };
      },
      {
        embedded: true,
        concurrency: 1,
        batch: { size: 2, minSize: 2, timeout: 100 },
        heartbeatInterval: 0,
      }
    );
    let first = true;
    worker.on('active', () => {
      if (first) {
        first = false;
        throw new Error('active listener boom');
      }
    });
    worker.on('error', (err) => errors.push(err));

    try {
      const deadline = Date.now() + 2000;
      while (batchExecuted === 0 && Date.now() < deadline) {
        await Bun.sleep(20);
      }
      expect(batchExecuted).toBe(1);
      expect(errors.length).toBeGreaterThanOrEqual(1);
      const closed = await Promise.race([
        worker.close().then(() => 'closed'),
        Bun.sleep(1000).then(() => 'deadlocked'),
      ]);
      expect(closed).toBe('closed');
    } finally {
      await worker.close(true);
      await queue.obliterateAsync();
      queue.close();
    }
  });

  test('T12: AddBatcher bounds concurrent flushes under stalled broker so maxPending protects memory', async () => {
    let activeFlushes = 0;
    let peakFlushes = 0;
    const resolvers: Array<() => void> = [];
    const batcher = new AddBatcher<{ i: number }>(
      { maxSize: 2, maxDelayMs: 5, maxPending: 10 },
      async (jobs) => {
        activeFlushes++;
        peakFlushes = Math.max(peakFlushes, activeFlushes);
        await new Promise<void>((r) => resolvers.push(r));
        activeFlushes--;
        return jobs.map((j, idx) => ({ id: `${idx}`, name: j.name, data: j.data }) as never);
      }
    );

    const promises: Array<Promise<unknown>> = [];
    for (let i = 0; i < 30; i++) {
      promises.push(batcher.enqueue('j', { i }).catch((e) => e));
    }
    await Bun.sleep(20);
    // Bounded concurrent flushes must NOT spawn 15 unbounded concurrent flushes.
    expect(peakFlushes).toBeLessThanOrEqual(4);
    batcher.stop();
    while (resolvers.length > 0) resolvers.shift()?.();
    await Promise.all(promises);
  });

  test('T13: SandboxedWorker createWrapperScript sanitizes colon and slash in queueName', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-wrapper-sanitize-'));
    const procPath = join(dir, 'proc.ts');
    writeFileSync(procPath, 'export default async (job: unknown) => job;\n');
    let wrapperPath: string | null = null;
    try {
      wrapperPath = await createWrapperScript('tenant:emails/v1', procPath);
      const base = basename(wrapperPath);
      expect(base).not.toContain(':');
      expect(base).not.toContain('/');
      expect(base).not.toContain('\\');
    } finally {
      await cleanupWrapperScript(wrapperPath);
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('T14: BatchAccumulator rejects post-destroy jobs and WorkerCircuitBreaker survives throwing onOpen', async () => {
    const acc = new BatchAccumulator<{ n: number }, number>({
      size: 10,
      timeout: 500,
      processor: async (jobs) => jobs.map((j) => j.data.n),
    });
    const proc = acc.buildProcessor();
    acc.destroy();
    const postDestroy = await Promise.race([
      Promise.resolve()
        .then(() => proc({ id: '1', name: 'x', data: { n: 1 } } as never))
        .then(
          () => 'resolved',
          (err: Error) => `rejected:${err.message}`
        ),
      Bun.sleep(100).then(() => 'hung'),
    ]);
    expect(postDestroy).toMatch(/^rejected:.*destroyed/i);

    let paused = false;
    let resumed = false;
    const fakeWorker = {
      pause() {
        paused = true;
      },
      resume() {
        resumed = true;
        paused = false;
      },
      isPaused() {
        return paused;
      },
    } as never;
    const cb = new WorkerCircuitBreaker(
      {
        threshold: 1,
        resetTimeout: 30,
        onOpen: () => {
          throw new Error('onOpen user hook threw');
        },
      },
      fakeWorker
    );
    try {
      expect(() => cb.onFailure()).not.toThrow();
      expect(cb.currentState).toBe('open');
      expect(paused).toBe(true);
      await Bun.sleep(60);
      expect(cb.currentState).toBe('half-open');
      expect(resumed).toBe(true);
    } finally {
      cb.destroy();
    }
  });

  test('T15: ReadScheduler.refill clamps backward clock jumps instead of driving tokens negative', () => {
    const origNow = Date.now;
    let fakeNow = 1_000_000;
    Date.now = () => fakeNow;
    try {
      const sched = new ReadScheduler(10);
      expect(sched.tryTake()).toBe(true);
      // NTP step backward by 60 seconds
      fakeNow -= 60_000;
      // Tokens must stay >= 0 (actually 9 remaining), NOT drop to -591
      expect(sched.tryTake()).toBe(true);
    } finally {
      Date.now = origNow;
    }
  });

  test('T16: TcpEventSubscription retries transient SubscribeEvents failure on an open connection', async () => {
    let attempts = 0;
    const broker = await startFakeBroker((cmd, socket) => {
      if (cmd.cmd === 'SubscribeEvents') {
        attempts++;
        if (attempts === 1) {
          broker.sendFrame(socket, { ok: false, reqId: cmd.reqId, error: 'Rate limit exceeded' });
          return;
        }
        broker.sendFrame(socket, { ok: true, reqId: cmd.reqId });
        broker.sendFrame(socket, {
          type: 'event',
          event: {
            eventType: 'completed',
            queue: 'q-sub-retry',
            jobId: 'j-recovered',
            timestamp: Date.now(),
            data: {},
          },
        });
        return;
      }
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId, data: { pong: true } });
    });

    const events = new QueueEvents('q-sub-retry', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0, reconnectDelay: 20 },
    });
    events.on('error', () => {});
    const received: string[] = [];
    events.on('completed', ({ jobId }) => received.push(jobId));

    try {
      const deadline = Date.now() + 2000;
      while (received.length === 0 && Date.now() < deadline) {
        await Bun.sleep(25);
      }
      expect(attempts).toBeGreaterThanOrEqual(2);
      expect(received).toContain('j-recovered');
    } finally {
      events.close();
      await broker.close();
    }
  });

  test('T17: portable transport destroys socket immediately on pending TLS/connect error (no socket leak)', async () => {
    let serverSocketClosed = false;
    const serverSockets = new Set<Socket>();
    const server = createServer((socket) => {
      serverSockets.add(socket);
      socket.resume();
      socket.on('close', () => {
        serverSocketClosed = true;
        serverSockets.delete(socket);
      });
      socket.write('NOT_TLS_DATA');
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const addr = server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 0;

    try {
      await expect(
        createPortableConnection(
          { host: '127.0.0.1', port, tls: { rejectUnauthorized: false } },
          1000,
          {
            onData: () => {},
            onError: () => {},
            onClose: () => {},
          }
        )
      ).rejects.toThrow();
      const deadline = Date.now() + 500;
      while (!serverSocketClosed && Date.now() < deadline) {
        await Bun.sleep(10);
      }
      expect(serverSocketClosed).toBe(true);
    } finally {
      for (const s of serverSockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  test('T18: mutating returned job.opts does not corrupt Queue defaultJobOptions or reused caller opts', async () => {
    const broker = await startFakeBroker((cmd, socket) => {
      if (cmd.cmd === 'PUSH') {
        broker.sendFrame(socket, { ok: true, id: `j-${cmd.reqId}`, reqId: cmd.reqId });
      } else if (cmd.cmd === 'PUSHB') {
        const jobs = (cmd.jobs as unknown[]) ?? [];
        broker.sendFrame(socket, {
          ok: true,
          ids: jobs.map((_, i) => `jb-${cmd.reqId}-${i}`),
          reqId: cmd.reqId,
        });
      }
    });
    const defaults = { attempts: 3 };
    const queue = new Queue('q-opts-isolation', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0, poolSize: 1 },
      defaultJobOptions: defaults,
      autoBatch: { enabled: false },
    });
    const queueNoDefaults = new Queue('q-opts-caller', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0, poolSize: 1 },
      autoBatch: { enabled: false },
    });
    try {
      const j1 = await queue.add('a', { v: 1 });
      j1.opts.attempts = 99;
      expect(defaults.attempts).toBe(3);
      const j2 = await queue.add('b', { v: 2 });
      expect(j2.opts.attempts).toBe(3);

      const callerOpts = { priority: 1 };
      const c1 = await queueNoDefaults.add('a', { v: 1 }, callerOpts);
      callerOpts.priority = 7;
      const c2 = await queueNoDefaults.add('b', { v: 2 }, callerOpts);
      expect(c1.opts.priority).toBe(1);
      expect(c2.opts.priority).toBe(7);
    } finally {
      await queue.disconnect();
      await queueNoDefaults.disconnect();
      await broker.close();
    }
  });

  test('T19: concurrent TcpClient.connect() calls both resolve when a connected listener throws', async () => {
    const broker = await startFakeBroker((cmd, socket) => {
      broker.sendFrame(socket, { ok: true, reqId: cmd.reqId });
    });
    const client = new TcpClient({
      host: '127.0.0.1',
      port: broker.port,
      pingInterval: 0,
      connectTimeout: 2000,
    });
    let siblingFired = false;
    client.on('connected', () => {
      throw new Error('connected listener boom');
    });
    client.on('connected', () => {
      siblingFired = true;
    });
    const bounded = <T>(p: Promise<T>, ms: number): Promise<T | 'TIMEOUT'> =>
      Promise.race([p, Bun.sleep(ms).then(() => 'TIMEOUT' as const)]);
    try {
      const [r1, r2] = await Promise.all([
        bounded(
          client.connect().then(() => 'OK'),
          500
        ),
        bounded(
          client.connect().then(() => 'OK'),
          500
        ),
      ]);
      expect(r1).toBe('OK');
      expect(r2).toBe('OK');
      expect(siblingFired).toBe(true);
    } finally {
      client.close();
      await broker.close();
    }
  });

  test('T20: throwing disconnected and health listeners do not halt reconnect or double-count ping failures', async () => {
    let accepted = 0;
    const broker = await startFakeBroker((cmd, socket, connIndex) => {
      accepted = Math.max(accepted, connIndex);
      if (cmd.cmd === 'Ping' && connIndex >= 2) {
        broker.sendFrame(socket, { ok: true, data: { pong: true }, reqId: cmd.reqId });
      }
    });
    const client = new TcpClient({
      host: '127.0.0.1',
      port: broker.port,
      pingInterval: 0,
      commandTimeout: 60,
      maxPingFailures: 2,
      maxCommandTimeouts: 10,
      reconnectDelay: 25,
      maxReconnectDelay: 50,
    });
    client.on('disconnected', () => {
      throw new Error('disconnected listener boom');
    });
    client.on('health', () => {
      throw new Error('health listener boom');
    });
    try {
      await client.connect();
      // First ping failure must increment consecutivePingFailures exactly once (not twice!)
      const firstOk = await client.ping();
      expect(firstOk).toBe(false);
      expect(accepted).toBe(1);
      expect(client.getHealth().consecutivePingFailures).toBe(1);
      // Second ping failure triggers forceReconnect even though health + disconnected listeners throw
      const secondOk = await client.ping();
      expect(secondOk).toBe(false);
      const deadline = Date.now() + 1500;
      while (!client.isConnected() && Date.now() < deadline) {
        await Bun.sleep(20);
      }
      expect(client.isConnected()).toBe(true);
      expect(await client.ping()).toBe(true);
      expect(accepted).toBeGreaterThanOrEqual(2);
    } finally {
      client.close();
      await broker.close();
    }
  });

  test('T21: FrameParser.forEachFrame commits buffer state when onFrame throws mid-chunk', () => {
    const f1 = FrameParser.frame(new Uint8Array([1, 2]));
    const f2 = FrameParser.frame(new Uint8Array([3, 4]));
    const f3 = FrameParser.frame(new Uint8Array([5, 6]));
    const combined = new Uint8Array(f1.length + f2.length);
    combined.set(f1, 0);
    combined.set(f2, f1.length);

    // direct === true: throw on frame 1 must preserve frame 2 in buffer (not drop it)
    const pDirect = new FrameParser();
    const seenDirect: number[][] = [];
    expect(() =>
      pDirect.forEachFrame(combined, (frame) => {
        seenDirect.push([...frame]);
        throw new Error('boom on frame 1');
      })
    ).toThrow('boom on frame 1');
    pDirect.forEachFrame(f3, (frame) => {
      seenDirect.push([...frame]);
    });
    expect(seenDirect).toEqual([
      [1, 2],
      [3, 4],
      [5, 6],
    ]);

    // direct === false (partial buffered header first): throw on frame 1 must advance start past frame 1
    const pBuffered = new FrameParser();
    const seenBuffered: number[][] = [];
    pBuffered.forEachFrame(combined.subarray(0, 2), (frame) => {
      seenBuffered.push([...frame]);
    });
    expect(() =>
      pBuffered.forEachFrame(combined.subarray(2), (frame) => {
        seenBuffered.push([...frame]);
        throw new Error('boom on buffered frame 1');
      })
    ).toThrow('boom on buffered frame 1');
    pBuffered.forEachFrame(f3, (frame) => {
      seenBuffered.push([...frame]);
    });
    expect(seenBuffered).toEqual([
      [1, 2],
      [3, 4],
      [5, 6],
    ]);
  });
});
