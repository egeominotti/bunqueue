/**
 * Mixed versions: a client of this release removing jobs on a 2.9.13 broker.
 *
 * Runs against a REAL QueueManager + REAL createTcpServer + REAL TcpConnectionPool,
 * using RealTcpFaultProxy solely to emulate the 2.9.13 wire-level Cancel refusal
 * (`Job not found or cannot be cancelled`) for non-pending jobs and malformed GetState
 * replies while every other command executes on the real broker.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { closeAllSharedPools } from '../src/client';
import { createFlowJobObject } from '../src/client/flowJobFactory';
import { removeAsync } from '../src/client/queue/operations/management';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { createRemoveHandler } from '../src/client/worker/handlers/mutations';
import { CANCEL_JOB_NOT_FOUND_ERROR } from '../src/domain/job/cancellation';
import { jobId } from '../src/domain/types/job';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

/** The 2.9.13 Cancel refusal, verbatim (`git show 8ef483e5:...handlers/management.ts`). */
const LEGACY_REFUSAL = 'Job not found or cannot be cancelled';

interface BrokerFixture {
  qm: QueueManager;
  server: TcpServer;
  proxy: RealTcpFaultProxy;
  pool: TcpConnectionPool;
  close(): void;
}

const fixtures: BrokerFixture[] = [];

function startBrokerFixture(
  opts: {
    authTokens?: string[];
    onRequest?: (cmd: string, payload: Record<string, unknown>) => ProxyAction;
  } = {}
): BrokerFixture {
  const qm = new QueueManager();
  const server = createTcpServer(qm, {
    hostname: '127.0.0.1',
    port: 0,
    ...(opts.authTokens ? { authTokens: opts.authTokens } : {}),
  });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: opts.onRequest ? (cmd, payload) => opts.onRequest!(cmd, payload) : undefined,
  });
  const pool = new TcpConnectionPool({
    host: '127.0.0.1',
    port: proxy.port,
    poolSize: 1,
    pingInterval: 0,
  });
  const fixture: BrokerFixture = {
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

async function jobsInEveryState(qm: QueueManager) {
  const completed = await qm.push('mixed', { data: {} });
  await qm.pull('mixed');
  await qm.ack(completed.id, { done: true });

  const failed = await qm.push('mixed', { data: {}, maxAttempts: 1 });
  await qm.pull('mixed');
  await qm.fail(failed.id, 'boom');

  const active = await qm.push('mixed', { data: {} });
  await qm.pull('mixed');

  const waiting = await qm.push('mixed', { data: {} });

  return {
    completed: String(completed.id),
    failed: String(failed.id),
    active: String(active.id),
    waiting: String(waiting.id),
  };
}

type Remover = (pool: TcpConnectionPool, id: string) => Promise<void>;

/** Every awaited remove that goes through the shared removal rule over real TCP. */
const REMOVERS: Record<string, Remover> = {
  'FlowProducer job.remove()': (pool, id) =>
    createFlowJobObject(id, 'node', {}, 'mixed', {
      callbacks: { tcp: pool },
    }).remove(),
  'processor job.remove()': (pool, id) => createRemoveHandler(false, pool)(id),
  'queue.removeAsync()': (pool, id) =>
    removeAsync({ name: 'mixed', embedded: false, tcp: pool }, id),
};

afterEach(() => {
  while (fixtures.length > 0) {
    fixtures.pop()!.close();
  }
  closeAllSharedPools();
});

test('the fixture is the reply this broker still sends for a missing job', () => {
  expect(LEGACY_REFUSAL).toBe(CANCEL_JOB_NOT_FOUND_ERROR);
});

for (const [label, remove] of Object.entries(REMOVERS)) {
  describe(`${label} against a 2.9.13 broker`, () => {
    for (const state of ['active', 'failed', 'completed'] as const) {
      test(`a job in state ${state} is refused naming it and stays`, async () => {
        let nonPendingIds = new Set<string>();
        const { qm, proxy, pool } = startBrokerFixture({
          onRequest: (cmd, payload) =>
            cmd === 'Cancel' && nonPendingIds.has(String(payload.id))
              ? { reply: { ok: false, error: LEGACY_REFUSAL } }
              : 'forward',
        });
        const ids = await jobsInEveryState(qm);
        nonPendingIds = new Set([ids.active, ids.failed, ids.completed]);
        const targetId = ids[state];
        proxy.commands.length = 0;

        await expect(remove(pool, targetId)).rejects.toThrow(
          `Job ${targetId} cannot be removed (current state: ${state})`
        );
        expect(proxy.commands.map((c) => c.cmd)).toEqual(['Cancel', 'GetState']);
        expect(await qm.getJobState(jobId(targetId))).toBe(state);
      });
    }

    test('a missing job resolves after the state read', async () => {
      const { proxy, pool } = startBrokerFixture();

      await expect(remove(pool, 'gone')).resolves.toBeUndefined();
      expect(proxy.commands.map((c) => c.cmd)).toEqual(['Cancel', 'GetState']);
    });

    test('a waiting job is removed without a state read', async () => {
      const { qm, proxy, pool } = startBrokerFixture();
      const ids = await jobsInEveryState(qm);
      proxy.commands.length = 0;

      await expect(remove(pool, ids.waiting)).resolves.toBeUndefined();
      expect(proxy.commands.map((c) => c.cmd)).toEqual(['Cancel']);
      expect(await qm.getJobState(jobId(ids.waiting))).toBe('unknown');
    });
  });

  describe(`${label} against this broker`, () => {
    test('active and failed reject with the reply, completed and missing resolve', async () => {
      const { qm, proxy, pool } = startBrokerFixture();
      const ids = await jobsInEveryState(qm);

      for (const state of ['active', 'failed'] as const) {
        proxy.commands.length = 0;
        await expect(remove(pool, ids[state])).rejects.toThrow(
          `Job cannot be cancelled: not in queue (current state: ${state})`
        );
        expect(proxy.commands.map((c) => c.cmd)).toEqual(['Cancel']);
        expect(await qm.getJobState(jobId(ids[state]))).toBe(state);
      }

      proxy.commands.length = 0;
      await expect(remove(pool, ids.completed)).resolves.toBeUndefined();
      expect(proxy.commands.map((c) => c.cmd)).toEqual(['Cancel']);
      expect(await qm.getJobState(jobId(ids.completed))).toBe('unknown');

      proxy.commands.length = 0;
      await expect(remove(pool, 'no-such-job')).resolves.toBeUndefined();
      expect(proxy.commands.map((c) => c.cmd)).toEqual(['Cancel', 'GetState']);
    });
  });
}

describe('a state read that does not settle the legacy reply', () => {
  test('a refused GetState rejects with its error', async () => {
    // Real auth-enforcing server refuses unauthenticated GetState with 'Not authenticated'
    // after proxy emulates a legacy Cancel refusal.
    const { pool } = startBrokerFixture({
      authTokens: ['secret-token'],
      onRequest: (cmd) =>
        cmd === 'Cancel' ? { reply: { ok: false, error: LEGACY_REFUSAL } } : 'forward',
    });
    await expect(REMOVERS['queue.removeAsync()'](pool, 'j')).rejects.toThrow('Not authenticated');
  });

  test('a GetState without a state rejects with the legacy refusal, as 2.9.13 did', async () => {
    const { pool } = startBrokerFixture({
      onRequest: (cmd) => {
        if (cmd === 'Cancel') return { reply: { ok: false, error: LEGACY_REFUSAL } };
        if (cmd === 'GetState') return { reply: { ok: true, id: 'j' } };
        return 'forward';
      },
    });
    await expect(REMOVERS['FlowProducer job.remove()'](pool, 'j')).rejects.toThrow(LEGACY_REFUSAL);
  });

  test('any other "not found" refusal still resolves without a state read', async () => {
    const { proxy, pool } = startBrokerFixture({
      onRequest: (cmd) =>
        cmd === 'Cancel' ? { reply: { ok: false, error: 'Job not found' } } : 'forward',
    });
    await expect(REMOVERS['processor job.remove()'](pool, 'j')).resolves.toBeUndefined();
    expect(proxy.commands.map((c) => c.cmd)).toEqual(['Cancel']);
  });
});
