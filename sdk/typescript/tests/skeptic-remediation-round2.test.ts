/**
 * Reproduce-first regressions for Pre-Commit Skeptic Round 2 findings.
 */

import { describe, expect, test } from 'bun:test';
import { AckBatcher } from '../src/ack-batcher.js';
import { BrokerAdmin } from '../src/admin.js';
import { Backpressure } from '../src/backpressure.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { TtlChecker } from '../src/bunqueue/ttl.js';
import { Connection } from '../src/connection.js';
import { ConnectionClosedError, SerializationError } from '../src/errors.js';
import { FrameParser, frame } from '../src/frame.js';
import { Queue } from '../src/queue.js';
import { serializeCommand } from '../src/serialization.js';
import { startServer } from './harness.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitUntil(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await sleep(15);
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

describe('Skeptic Round 2 regressions', () => {
  test('2. [MEDIUM] serializeCommand preserves cycle/budget state across re-entrant Date/Proxy traps', () => {
    const badDate = new Date(1_700_000_000_000);
    Object.defineProperty(badDate, 'getTime', {
      value: () => {
        serializeCommand({ cmd: 'Ping' }, 'inner');
        return 1_700_000_000_000;
      },
    });
    const cyclicDate: Record<string, unknown> = { d: badDate };
    cyclicDate.self = cyclicDate;
    expect(() => serializeCommand({ cmd: 'PUSH', data: cyclicDate }, 'outer')).toThrow(
      /cyclic structures are unsupported/
    );

    const proxyTarget: Record<string, unknown> = { a: 1 };
    const cyclicProxy: Record<string, unknown> = {};
    const reentrantProxy = new Proxy(proxyTarget, {
      ownKeys(target) {
        serializeCommand({ cmd: 'Ping' }, 'proxy-inner');
        return Reflect.ownKeys(target);
      },
    });
    cyclicProxy.p = reentrantProxy;
    cyclicProxy.self = cyclicProxy;
    expect(() => serializeCommand({ cmd: 'PUSH', data: cyclicProxy }, 'proxy-outer')).toThrow(
      /cyclic structures are unsupported/
    );
  });

  test('3a. [MEDIUM] Backpressure.enqueue rejects immediately when onWait triggers clear()', async () => {
    const bp = new Backpressure(1, () => {
      bp.clear(new ConnectionClosedError('closed inside onWait'));
    });
    expect(bp.acquire()).toBeUndefined();
    const pending = bp.acquire(undefined, 2000, 'PUSH');
    await expect(pending).rejects.toBeInstanceOf(ConnectionClosedError);
  });

  test('3b. [MEDIUM] ConnectionBase.doConnect does not mark connected if onTelemetry(auth) closes connection', async () => {
    const { port, proc } = await startServer({ AUTH_TOKENS: 'secret-token' });
    let conn!: Connection;
    conn = new Connection({
      host: '127.0.0.1',
      port,
      token: 'secret-token',
      onTelemetry: (ev) => {
        if (ev.type === 'auth' && ev.ok) conn.close();
      },
    });
    try {
      await expect(conn.connect()).rejects.toBeInstanceOf(ConnectionClosedError);
      expect(conn.isConnected).toBe(false);
      expect(conn.isClosed).toBe(true);
    } finally {
      conn.close();
      await killProcess(proc);
    }
  });

  test('4. [MEDIUM] Simple Mode routes and TtlChecker ignore Object.prototype keys like toString', async () => {
    const ttl = new TtlChecker({ defaultTtl: 1, perName: { other: 5000 } });
    expect(ttl.getTtl('toString')).toBe(1);
    expect(ttl.isExpired('toString', 0)).toBe(true);

    const brokerPort = await getSharedBrokerPort();
    const app = new Bunqueue(uniqueQueue('proto-routes'), {
      routes: { work: () => 'ok' },
      connection: { host: '127.0.0.1', port: brokerPort },
      pollTimeout: 50,
      heartbeatInterval: 0,
    });
    let failedErr: Error | undefined;
    app.on('failed', (_job, err) => {
      failedErr = err;
    });
    try {
      await app.worker.waitUntilReady();
      const protoJob = await app.add('toString', {}, { attempts: 1 });
      await waitUntil(() => failedErr !== undefined);
      expect(failedErr?.message).toMatch(/No route for job "toString"/);
      expect(await app.queue.getJobState(protoJob.id)).toBe('failed');

      const goodJob = await app.add('work', {});
      expect(await app.queue.waitForJob<string>(goodJob.id, 3000)).toBe('ok');
    } finally {
      await app.close(true);
    }
  });

  test('5. [MEDIUM] AckBatcher falls back to individual ACKs on SerializationError without poisoning siblings', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qName = uniqueQueue('ackb-ser');
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queue = new Queue(qName, { host: '127.0.0.1', port: brokerPort });

    try {
      await queue.addBulk([
        { name: 'j1', data: {} },
        { name: 'j2', data: {} },
        { name: 'j3', data: {} },
      ]);
      const pulled = await conn.call<{ jobs: Array<{ id: string }>; tokens: string[] }>({
        cmd: 'PULLB',
        queue: qName,
        count: 3,
        owner: 'ser-owner',
        timeout: 2000,
      });
      const [id1, id2, id3] = pulled.jobs.map((j) => String(j.id));
      const [t1, t2, t3] = pulled.tokens;

      const mark = proxy.commands.length;
      const batcher = new AckBatcher(conn, 10, 1000);
      const settled = new Map<string, { err?: unknown; applied?: boolean }>();
      const add = (id: string, token: string, result: unknown) =>
        batcher.add({
          id,
          token,
          result,
          onSettled: (err, applied) => {
            settled.set(id, { err, applied });
          },
        });
      add(id1, t1, { ok: true });
      add(id2, t2, { bad: BigInt(1) });
      add(id3, t3, { ok: 3 });
      await batcher.flushAll();

      expect(settled.get(id1)).toEqual({ err: undefined, applied: true });
      expect(settled.get(id2)?.err).toBeInstanceOf(SerializationError);
      expect(settled.get(id3)).toEqual({ err: undefined, applied: true });
      expect(
        proxy.commands
          .slice(mark)
          .map((c) => ({ cmd: c.cmd, id: c.payload.id as string | undefined }))
      ).toEqual([
        { cmd: 'ACK', id: id1 },
        { cmd: 'ACK', id: id3 },
      ]);
      expect(await queue.getResult<{ ok: boolean }>(id1)).toEqual({ ok: true });
      expect(await queue.getResult<{ ok: number }>(id3)).toEqual({ ok: 3 });

      await conn.call({ cmd: 'ACK', id: id2, token: t2 });
    } finally {
      queue.close();
      conn.close();
      await proxy.close();
    }
  });

  test('8 & 9. [MINOR] BrokerAdmin keeps cmd last and FrameParser shrinks oversized slab with trailing tail', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const admin = new BrokerAdmin(conn);
    const qName = uniqueQueue('admin-cmd-last');
    const cronName = `c-last-${Date.now().toString(36)}`;

    try {
      await admin.addCron({
        name: cronName,
        queue: qName,
        schedule: '0 * * * *',
        cmd: 'Evil',
      } as unknown as Parameters<BrokerAdmin['addCron']>[0]);
      const createdHook = await admin.addWebhook({
        url: 'https://example.com/r2-cmd-last',
        events: ['job.completed'],
        cmd: 'Evil',
      } as unknown as Parameters<BrokerAdmin['addWebhook']>[0]);
      await admin.getDashboardQueue(qName, { cmd: 'Evil' } as unknown as Parameters<
        BrokerAdmin['getDashboardQueue']
      >[1]);
      expect(proxy.commands.map((c) => c.cmd)).toEqual(['Cron', 'AddWebhook', 'DashboardQueue']);

      await admin.deleteCron(cronName);
      await admin.removeWebhook(String(createdHook.webhookId));
    } finally {
      admin.disconnect();
      conn.close();
      await proxy.close();
    }

    const parser = new FrameParser();
    const bigPayload = Buffer.alloc(100 * 1024, 0x41);
    const bigFrame = frame(bigPayload);
    const smallFrame = frame(Buffer.from('tiny'));
    const frames: number[] = [];
    parser.forEachFrame(bigFrame.subarray(0, 100 * 1024), (p) => frames.push(p.length));
    parser.forEachFrame(
      Buffer.concat([bigFrame.subarray(100 * 1024), smallFrame.subarray(0, 2)]),
      (p) => frames.push(p.length)
    );
    expect(frames).toEqual([100 * 1024]);
    const internalBuf = (parser as unknown as { buf: Buffer }).buf;
    expect(internalBuf.length).toBeLessThanOrEqual(64 * 1024);
  });
});
