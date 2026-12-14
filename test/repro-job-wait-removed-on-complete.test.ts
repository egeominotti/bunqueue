/**
 * Repro: a TCP wait without QueueEvents rejected with `Job <id> not found` for a job
 * that completed while it waited, when the job was removed on completion.
 *
 * Verified against a REAL QueueManager + REAL createTcpServer + REAL TcpConnectionPool,
 * using RealTcpFaultProxy solely to observe wire commands or hold long WaitJob polls /
 * inject a transient Rate limit refusal while normal state reads and 0ms lookups hit the
 * real broker.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { closeAllSharedPools } from '../src/client';
import { waitJobUntilFinished } from '../src/client/jobWait';
import { brokerReader } from '../src/client/job-wait/readers';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

interface Fixture {
  qm: QueueManager;
  server: TcpServer;
  proxy: RealTcpFaultProxy;
  pool: TcpConnectionPool;
  close(): void;
}

const fixtures: Fixture[] = [];

function startFixture(
  onRequest?: (cmd: string, payload: Record<string, unknown>) => ProxyAction
): Fixture {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: onRequest ? (cmd, payload) => onRequest(cmd, payload) : undefined,
  });
  const pool = new TcpConnectionPool({
    host: '127.0.0.1',
    port: proxy.port,
    poolSize: 1,
    pingInterval: 0,
  });
  const fixture: Fixture = {
    qm,
    server,
    proxy,
    pool,
    close() {
      pool.close();
      proxy.stop();
      server.stop();
      qm.shutdown();
    },
  };
  fixtures.push(fixture);
  return fixture;
}

afterEach(() => {
  while (fixtures.length > 0) {
    fixtures.pop()!.close();
  }
  closeAllSharedPools();
});

describe('a job removed on completion while a TCP wait reads it', () => {
  test('the reader returns the retained result for a job it saw before', async () => {
    const { qm, pool } = startFixture();
    const job = await qm.push('wait-roc-q', { data: { n: 1 }, removeOnComplete: true });
    await qm.pull('wait-roc-q');
    const reader = brokerReader(pool, String(job.id));

    expect(await reader.read()).toBeNull();
    await qm.ack(job.id, 77);

    expect(await reader.read()).toEqual({ value: 77 });
  });

  test('a wait without QueueEvents settles on the result, not on "not found"', async () => {
    // Hold long WaitJob polls on the wire so only the scheduled GetState + WaitJob(0) reads settle.
    const { qm, pool } = startFixture((cmd, payload) =>
      cmd === 'WaitJob' && payload.timeout !== 0 ? 'hold' : 'forward'
    );
    const job = await qm.push('wait-roc-q', { data: { n: 2 }, removeOnComplete: true });
    await qm.pull('wait-roc-q');

    const wait = waitJobUntilFinished({ tcp: pool }, String(job.id), null, 15_000);
    await Bun.sleep(20);
    // Completed and removed on completion while the WaitJob hold stays pending.
    await qm.ack(job.id, 77);

    // The scheduled read (about 1 s in) decides using the real broker's retained result.
    expect(await wait).toBe(77);
  });

  test('a job removed without a retained completion still settles as missing', async () => {
    const { qm, pool } = startFixture();
    const job = await qm.push('wait-roc-q', { data: { n: 3 } });
    const id = String(job.id);
    const reader = brokerReader(pool, id);

    expect(await reader.read()).toBeNull();
    await qm.cancel(job.id);
    const outcome = await reader.read();

    expect(outcome).toMatchObject({ missing: true });
    expect((outcome as { error: Error }).error.message).toBe(`Job ${id} not found`);
  });

  test('a first read served after the completion settles on the retained result', async () => {
    const { qm, proxy, pool } = startFixture();
    const job = await qm.push('wait-roc-q', { data: { n: 4 }, removeOnComplete: true });
    await qm.pull('wait-roc-q');
    await qm.ack(job.id, 77);

    proxy.commands.length = 0;
    expect(await waitJobUntilFinished({ tcp: pool }, String(job.id), null, 15_000)).toBe(77);
    expect(proxy.commands.map((c) => `${c.cmd}:${String(c.payload.timeout ?? '')}`)).toEqual([
      'GetState:',
      'WaitJob:0',
    ]);
  });

  test('a job gone without a retained completion still settles as missing at once', async () => {
    const { proxy, pool } = startFixture();

    await expect(waitJobUntilFinished({ tcp: pool }, 'job-6', null, 15_000)).rejects.toThrow(
      'Job job-6 not found'
    );
    expect(proxy.commands.map((c) => `${c.cmd}:${String(c.payload.timeout ?? '')}`)).toEqual([
      'GetState:',
      'WaitJob:0',
    ]);
  });

  test('a transient refusal of the lookup is retried, not reported as missing', async () => {
    let refuseWaitJob = false;
    const { qm, pool } = startFixture((cmd) =>
      cmd === 'WaitJob' && refuseWaitJob
        ? { reply: { ok: false, error: 'Rate limit exceeded' } }
        : 'forward'
    );
    const job = await qm.push('wait-roc-q', { data: { n: 5 }, removeOnComplete: true });
    await qm.pull('wait-roc-q');
    const reader = brokerReader(pool, String(job.id));

    expect(await reader.read()).toBeNull();
    await qm.ack(job.id, 77);
    refuseWaitJob = true;

    await expect(reader.read()).rejects.toThrow('Rate limit exceeded');
  });
});
