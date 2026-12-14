import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { FrameParser } from '../src/infrastructure/server/protocol';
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
import { RealTcpFaultProxy, type RealTcpFaultProxyOptions } from './support/real-tcp-fault-proxy';

function startRealBroker(options?: Omit<RealTcpFaultProxyOptions, 'upstreamPort'>) {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
  const proxy = options
    ? new RealTcpFaultProxy({ upstreamPort: server.server.port, ...options })
    : null;
  return {
    qm,
    server,
    proxy,
    port: proxy ? proxy.port : server.server.port,
    close() {
      proxy?.stop();
      server.stop();
      qm.shutdown();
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
    let dropPings = true;
    let pendingSubReqId: unknown = null;
    let resubscribeAcked = false;
    const broker = startRealBroker({
      onRequest: (cmd, payload) => {
        if (cmd === 'SubscribeEvents') {
          subscribeCount++;
          if (subscribeCount >= 2) {
            dropPings = false;
            pendingSubReqId = payload.reqId;
          }
          return 'forward';
        }
        if (cmd === 'Ping' && dropPings) return 'hold'; // simulate half-open blackhole
        return 'forward';
      },
      onResponse: (payload) => {
        if (pendingSubReqId !== null && payload.reqId === pendingSubReqId && payload.ok === true) {
          resubscribeAcked = true;
          pendingSubReqId = null;
        }
        return 'forward';
      },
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

      const resubDeadline = Date.now() + 2000;
      while (!resubscribeAcked && Date.now() < resubDeadline) {
        await Bun.sleep(20);
      }
      expect(subscribeCount).toBeGreaterThanOrEqual(2);
      expect(resubscribeAcked).toBe(true);

      const job = await broker.qm.push('q-resub', { data: { ok: true } });
      const pulled = await broker.qm.pull('q-resub');
      expect(pulled).not.toBeNull();
      await broker.qm.ack(pulled!.id, { ok: true });

      const deadline = Date.now() + 2000;
      while (received.length === 0 && Date.now() < deadline) {
        await Bun.sleep(25);
      }
      expect(received).toContain(String(job.id));
    } finally {
      dropPings = false;
      events.close();
      broker.close();
    }
  });

  test('T2: throwing queueEvent listener does not emit malformed_frame or tear down TcpClient', async () => {
    const broker = startRealBroker();
    const client = new TcpClient({
      host: '127.0.0.1',
      port: broker.port,
      pingInterval: 0,
      commandTimeout: 1000,
    });
    const warnings: Array<{ type: string }> = [];
    let listenerRan = false;
    client.on('warning', (w) => warnings.push(w as { type: string }));
    client.on('queueEvent', () => {
      listenerRan = true;
      throw new Error('user listener boom');
    });

    try {
      await client.connect();
      await client.send({ cmd: 'SubscribeEvents', queue: 'q-iso' });
      await broker.qm.push('q-iso', { data: { name: 'j1' } });
      const deadline = Date.now() + 1000;
      while (!listenerRan && Date.now() < deadline) {
        await Bun.sleep(10);
      }
      expect(listenerRan).toBe(true);
      expect(client.isConnected()).toBe(true);
      expect(warnings.some((w) => w.type === 'malformed_frame')).toBe(false);
      const ping = await client.send({ cmd: 'Ping' });
      expect(ping.ok).toBe(true);
    } finally {
      client.close();
      broker.close();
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
    const broker = startRealBroker();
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
      broker.close();
    }
  });

  test('T5: TcpClient health totalCommands does not double-count successful commands', async () => {
    const broker = startRealBroker();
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
      broker.close();
    }
  });

  test('T6: Worker TCP long-poll grants timeout headroom over short commandTimeout', async () => {
    let pollReplies = 0;
    const broker = startRealBroker({
      onResponse: (payload) => {
        if ('jobs' in payload || 'job' in payload) pollReplies++;
        return 'forward';
      },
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
      expect(broker.server.getConnectionCount()).toBeLessThanOrEqual(2);
      const health = worker.getHealth();
      expect(health).not.toBeNull();
      expect(health!.totalErrors).toBe(0);
      expect(health!.clients[0]?.consecutiveCommandTimeouts).toBe(0);
    } finally {
      await worker.close(true);
      broker.close();
    }
  });

  test('T7: Worker caps buffered jobs when groupLimiter blocks a hot group', async () => {
    const broker = startRealBroker();
    for (let i = 0; i < 300; i++) {
      await broker.qm.push('q-group-cap', { data: { name: 'hot-job', tenant: 'hot' } });
    }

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
      const pulledCount = broker.qm.getQueueJobCounts('q-group-cap').active;
      expect(pulledCount).toBeGreaterThan(0);
      // Without a cap this drains all 300 jobs in ~300ms; bounded pull-ahead must cap buffered jobs.
      expect(pulledCount).toBeLessThanOrEqual(80);
    } finally {
      releaseFirst();
      await worker.close(true);
      broker.close();
    }
  });

  test('T8: Worker without error listener does not throw unhandled error on FAIL/RegisterWorker rejections', async () => {
    const broker = startRealBroker({
      onRequest: (cmd) =>
        cmd === 'FAIL' ? { reply: { ok: false, error: 'transient broker error' } } : 'forward',
    });
    await broker.qm.push('q-no-err-listener', { data: { name: 'boom' } });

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
      const deadline = Date.now() + 2000;
      while (!broker.proxy!.commands.some((c) => c.cmd === 'FAIL') && Date.now() < deadline) {
        await Bun.sleep(15);
      }
      await Bun.sleep(150);
      expect(broker.proxy!.commands.some((c) => c.cmd === 'FAIL')).toBe(true);
      expect(uncaught).toBeNull();
    } finally {
      process.off('uncaughtException', onUncaught);
      await worker.close(true);
      broker.close();
    }
  });

  test('T9: Worker retries RegisterWorker after initial registration failure and reconnect', async () => {
    let registerCalls = 0;
    const broker = startRealBroker({
      onRequest: (cmd) => {
        if (cmd === 'RegisterWorker') {
          registerCalls++;
          if (registerCalls === 1) {
            // Drop connection before replying so RegisterWorker rejects and leaves registered=false
            return 'drop';
          }
        }
        return 'forward';
      },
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
      const deadline = Date.now() + 1500;
      while (registerCalls < 2 && Date.now() < deadline) {
        await Bun.sleep(25);
      }
      expect(registerCalls).toBeGreaterThanOrEqual(2);
    } finally {
      await worker.close(true);
      broker.close();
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
    const broker = startRealBroker({
      onRequest: (cmd) => (cmd === 'PUSHB' ? 'hold' : 'forward'),
    });
    const queue = new Queue<{ i: number }>('q-add-batcher-bound', {
      embedded: false,
      autoBatch: { enabled: false },
      connection: {
        host: '127.0.0.1',
        port: broker.port,
        poolSize: 1,
        pingInterval: 0,
        commandTimeout: 2000,
      },
    });
    const batcher = new AddBatcher<{ i: number }>(
      { maxSize: 2, maxDelayMs: 5, maxPending: 10 },
      (jobs) => queue.addBulk(jobs)
    );

    const promises: Array<Promise<unknown>> = [];
    try {
      for (let i = 0; i < 30; i++) {
        promises.push(batcher.enqueue('j', { i }).catch((e) => e));
      }
      await Bun.sleep(40);
      const inFlightPushb = broker.proxy!.commands.filter((c) => c.cmd === 'PUSHB').length;
      // Bounded concurrent flushes must NOT spawn 15 unbounded concurrent PUSHB flushes.
      expect(inFlightPushb).toBeGreaterThanOrEqual(1);
      expect(inFlightPushb).toBeLessThanOrEqual(4);
    } finally {
      batcher.stop();
      queue.close();
      broker.close();
      await Promise.all(promises);
    }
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
    const broker = startRealBroker();
    const queue = new Queue<{ n: number }>('q-t14-batch', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, poolSize: 1, pingInterval: 0 },
    });
    const worker = new Worker('q-t14-cb', async () => 'ok', {
      embedded: false,
      heartbeatInterval: 0,
      skipStalledCheck: true,
      connection: { host: '127.0.0.1', port: broker.port, poolSize: 1, pingInterval: 0 },
    });
    worker.on('error', () => {});

    const cb = new WorkerCircuitBreaker(
      {
        threshold: 1,
        resetTimeout: 30,
        onOpen: () => {
          throw new Error('onOpen user hook threw');
        },
      },
      worker
    );

    try {
      const realJob = await queue.add('x', { n: 1 }, { durable: true });
      const acc = new BatchAccumulator<{ n: number }, number>({
        size: 10,
        timeout: 500,
        processor: async (jobs) => jobs.map((j) => j.data.n),
      });
      const proc = acc.buildProcessor();
      acc.destroy();
      const postDestroy = await Promise.race([
        Promise.resolve()
          .then(() => proc(realJob))
          .then(
            () => 'resolved',
            (err: Error) => `rejected:${err.message}`
          ),
        Bun.sleep(100).then(() => 'hung'),
      ]);
      expect(postDestroy).toMatch(/^rejected:.*destroyed/i);

      expect(worker.isPaused()).toBe(false);
      expect(() => cb.onFailure()).not.toThrow();
      expect(cb.currentState).toBe('open');
      expect(worker.isPaused()).toBe(true);
      await Bun.sleep(60);
      expect(cb.currentState).toBe('half-open');
      expect(worker.isPaused()).toBe(false);
    } finally {
      cb.destroy();
      await worker.close(true);
      queue.close();
      broker.close();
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
    let secondReqId: unknown = null;
    let subAcked = false;
    const broker = startRealBroker({
      onRequest: (cmd, payload) => {
        if (cmd === 'SubscribeEvents') {
          attempts++;
          if (attempts === 1) {
            return { reply: { ok: false, error: 'Rate limit exceeded' } };
          }
          secondReqId = payload.reqId;
        }
        return 'forward';
      },
      onResponse: (payload) => {
        if (secondReqId !== null && payload.reqId === secondReqId && payload.ok === true) {
          subAcked = true;
          secondReqId = null;
        }
        return 'forward';
      },
    });

    const events = new QueueEvents('q-sub-retry', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0, reconnectDelay: 20 },
    });
    events.on('error', () => {});
    const received: string[] = [];
    events.on('completed', ({ jobId }) => received.push(jobId));

    try {
      const ackDeadline = Date.now() + 2000;
      while (!subAcked && Date.now() < ackDeadline) {
        await Bun.sleep(20);
      }
      expect(attempts).toBeGreaterThanOrEqual(2);
      expect(subAcked).toBe(true);

      const job = await broker.qm.push('q-sub-retry', { data: {} });
      const pulled = await broker.qm.pull('q-sub-retry');
      expect(pulled).not.toBeNull();
      await broker.qm.ack(pulled!.id, {});

      const deadline = Date.now() + 2000;
      while (received.length === 0 && Date.now() < deadline) {
        await Bun.sleep(25);
      }
      expect(received).toContain(String(job.id));
    } finally {
      events.close();
      broker.close();
    }
  });

  test('T17: portable transport destroys socket immediately on pending TLS/connect error (no socket leak)', async () => {
    let peerSocketClosed = false;
    const peerSockets = new Set<Socket>();
    const nonTlsPeer = createServer((socket) => {
      peerSockets.add(socket);
      socket.resume();
      socket.on('close', () => {
        peerSocketClosed = true;
        peerSockets.delete(socket);
      });
      socket.write('NOT_TLS_DATA');
    });
    await new Promise<void>((resolve) => nonTlsPeer.listen(0, '127.0.0.1', resolve));
    const addr = nonTlsPeer.address();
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
      while (!peerSocketClosed && Date.now() < deadline) {
        await Bun.sleep(10);
      }
      expect(peerSocketClosed).toBe(true);
    } finally {
      for (const s of peerSockets) s.destroy();
      await new Promise<void>((resolve) => nonTlsPeer.close(() => resolve()));
    }
  });

  test('T18: mutating returned job.opts does not corrupt Queue defaultJobOptions or reused caller opts', async () => {
    const broker = startRealBroker();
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
      broker.close();
    }
  });

  test('T19: concurrent TcpClient.connect() calls both resolve when a connected listener throws', async () => {
    const broker = startRealBroker();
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
      broker.close();
    }
  });

  test('T20: throwing disconnected and health listeners do not halt reconnect or double-count ping failures', async () => {
    let pingCount = 0;
    const broker = startRealBroker({
      onRequest: (cmd) => {
        if (cmd === 'Ping') {
          pingCount++;
          if (pingCount <= 2) return 'hold';
        }
        return 'forward';
      },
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
    let connectCount = 0;
    client.on('connected', () => {
      connectCount++;
    });
    client.on('disconnected', () => {
      throw new Error('disconnected listener boom');
    });
    client.on('health', () => {
      throw new Error('health listener boom');
    });
    try {
      await client.connect();
      expect(connectCount).toBe(1);
      // First ping failure must increment consecutivePingFailures exactly once (not twice!)
      const firstOk = await client.ping();
      expect(firstOk).toBe(false);
      expect(connectCount).toBe(1);
      expect(client.getHealth().consecutivePingFailures).toBe(1);
      // Second ping failure triggers forceReconnect even though health + disconnected listeners throw
      const secondOk = await client.ping();
      expect(secondOk).toBe(false);
      const deadline = Date.now() + 1500;
      while ((!client.isConnected() || connectCount < 2) && Date.now() < deadline) {
        await Bun.sleep(20);
      }
      expect(client.isConnected()).toBe(true);
      expect(await client.ping()).toBe(true);
      expect(connectCount).toBeGreaterThanOrEqual(2);
    } finally {
      client.close();
      broker.close();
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
