import { describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { PostgresEventCommitGc } from '../src/infrastructure/persistence/postgres/eventCommitGc';
import { PostgresEventStream } from '../src/infrastructure/persistence/postgres/events';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { PostgresStorageHealthTracker } from '../src/infrastructure/persistence/postgres/storageHealth';
import { createHttpServer } from '../src/infrastructure/server/http';
import { getRateLimiter } from '../src/infrastructure/server/rateLimiter';
import { WsHandler } from '../src/infrastructure/server/wsHandler';

describe('Wave B: K8s drain /ready, PostgresEventStream close & sticky-503, EventCommitGc backoff, HTTP/WS settlement rate-limit', () => {
  test('HTTP server /ready handler returns 503 with draining:true once http.beginDrain() starts', async () => {
    const qm = new QueueManager();
    const http = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const port = http.server.port;
    try {
      const before = await fetch(`http://127.0.0.1:${port}/ready`);
      expect(before.status).toBe(200);
      expect(await before.json()).toMatchObject({ ok: true, ready: true });

      http.beginDrain();
      // Invoke the live HTTP server fetch handler (exact path for an already-accepted keep-alive request)
      const drainingResp = await http.server.fetch(new Request(`http://127.0.0.1:${port}/ready`));
      expect(drainingResp.status).toBe(503);
      expect(await drainingResp.json()).toMatchObject({
        ok: false,
        ready: false,
        draining: true,
      });
    } finally {
      http.stop();
      qm.shutdown();
    }
  });

  test('PostgresEventStream clears sticky event-stream 503 error on healthy idle drain even while retentionRetryTimer is armed', async () => {
    const fakeConfig = {
      namespace: 'ns',
      brokerId: 'b1',
      pollIntervalMs: 5000,
      maxQueueEvents: 100,
      leaseDurationMs: 30_000,
      statementTimeoutMs: 30_000,
    } as unknown as PostgresContext['config'];
    const health = new PostgresStorageHealthTracker(fakeConfig);
    health.record('event-stream', new Error('transient failover blip'));
    expect(health.snapshot().ok).toBe(false);

    const fakeSql = Object.assign(async () => [], {
      begin: async (fn: (tx: unknown) => Promise<unknown>) => await fn(async () => []),
    }) as unknown as PostgresContext['sql'];
    const fakeCtx = {
      sql: fakeSql,
      health,
      config: fakeConfig,
    } as unknown as PostgresContext;
    const stream = new PostgresEventStream(fakeCtx);
    stream.subscribeDrainStatus((err) => {
      if (err) health.record('event-stream', err);
      else health.clear('event-stream');
    });
    const dummyTimer = setTimeout(() => undefined, 60_000);
    try {
      (
        stream as unknown as {
          retentionRetryTimer: ReturnType<typeof setTimeout> | null;
          drain: () => Promise<void>;
        }
      ).retentionRetryTimer = dummyTimer;

      await (stream as unknown as { drain: () => Promise<void> }).drain();
      expect(health.snapshot().ok).toBe(true);
    } finally {
      clearTimeout(dummyTimer);
      await stream.close();
    }
  });

  test('PostgresEventStream.close() resolves pending waiters even when subscription.unlisten() rejects', async () => {
    const fakeCtx = {
      sql: {},
      config: {
        namespace: 'ns',
        brokerId: 'b1',
        pollIntervalMs: 5000,
        maxQueueEvents: 100,
      },
    } as unknown as PostgresContext;
    const stream = new PostgresEventStream(fakeCtx);
    (stream as unknown as { subscription: { unlisten: () => Promise<void> } }).subscription = {
      async unlisten() {
        throw new Error('connection terminated during PG failover');
      },
    };

    let waiterResolved = false;
    const waitPromise = stream.wait('hot-q', 30_000).then(() => {
      waiterResolved = true;
    });

    let closeError: unknown = null;
    try {
      await stream.close();
    } catch (err) {
      closeError = err;
    }

    expect(closeError).toBeInstanceOf(Error);
    await Promise.race([
      waitPromise,
      Bun.sleep(200).then(() => {
        throw new Error('wait() leaked and never resolved after failed unlisten()');
      }),
    ]);
    expect(waiterResolved).toBe(true);
    expect((stream as unknown as { waiters: Map<string, unknown> }).waiters.size).toBe(0);
  });

  test('PostgresEventCommitGc applies exponential backoff on consecutive errors instead of spinning at 40 qps', async () => {
    let attempts = 0;
    const gc = new PostgresEventCommitGc(
      async () => {
        attempts++;
        throw new Error('PG failover in progress');
      },
      () => undefined,
      { batchSize: 100, maxBatches: 2, idleDelayMs: 60_000, backlogDelayMs: 25 }
    );
    // Trigger initial run immediately via internal runOnce without waiting 60s
    await (gc as unknown as { runOnce: () => Promise<void> }).runOnce();
    await Bun.sleep(320);
    gc.close();
    await gc.drain();

    // Without backoff (25ms loop), ~12+ calls fire in 320ms; with >=250ms exponential backoff, <= 3 fire!
    expect(attempts).toBeLessThanOrEqual(3);
  });

  test('authenticated HTTP settlement routes (ACK/heartbeat) bypass ProtocolRateLimiter under K8s SNAT exhaustion', async () => {
    const qm = new QueueManager();
    const token = 'wave-b-secret-token';
    const http = createHttpServer(qm, {
      port: 0,
      hostname: '127.0.0.1',
      authTokens: [token],
    });
    const limiter = getRateLimiter();
    const port = http.server.port;

    try {
      const job = await qm.push('settle-http-q', { data: { ok: 1 } });
      const { job: pulled, token: lockToken } = await qm.pullWithLock('settle-http-q', 'w1');
      expect(pulled?.id).toBe(job.id);

      // Exhaust the rate limiter bucket for 127.0.0.1 (simulating K8s kube-proxy SNAT shared IP)
      const origIsAllowed = limiter.isAllowed.bind(limiter);
      limiter.isAllowed = () => false;
      try {
        // Non-settlement route MUST still be rate-limited (429)
        const nonSettlement = await fetch(`http://127.0.0.1:${port}/queues/settle-http-q/counts`, {
          headers: { Authorization: `Bearer ${token}` },
        });
        expect(nonSettlement.status).toBe(429);

        // Unauthenticated settlement route MUST NOT bypass rate limit (401 or 429)
        const unauthAck = await fetch(`http://127.0.0.1:${port}/jobs/${String(job.id)}/ack`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ token: lockToken }),
        });
        expect(unauthAck.status === 401 || unauthAck.status === 429).toBe(true);

        // Authenticated heartbeat & ACK MUST bypass rate limiter so active leases never expire!
        const hb = await fetch(`http://127.0.0.1:${port}/jobs/${String(job.id)}/heartbeat`, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({ token: lockToken }),
        });
        expect(hb.status).toBe(200);

        const ack = await fetch(`http://127.0.0.1:${port}/jobs/${String(job.id)}/ack`, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({ token: lockToken, result: { settled: true } }),
        });
        expect(ack.status).toBe(200);
      } finally {
        limiter.isAllowed = origIsAllowed;
      }
    } finally {
      http.stop();
      qm.shutdown();
    }
  });

  test('authenticated WebSocket settlement commands bypass ProtocolRateLimiter', async () => {
    const qm = new QueueManager();
    const limiter = getRateLimiter();
    const wsHandler = new WsHandler(true);
    const replies: string[] = [];
    const fakeWs = {
      data: { id: 'ws-settle-client', authenticated: true, queueFilter: null, subscriptions: null },
      send(msg: string) {
        replies.push(msg);
      },
    } as unknown as Parameters<WsHandler['onMessage']>[0];

    try {
      const job = await qm.push('settle-ws-q', { data: { ok: 1 } });
      const { token: lockToken } = await qm.pullWithLock('settle-ws-q', 'w1');
      const origIsAllowed = limiter.isAllowed.bind(limiter);
      limiter.isAllowed = () => false;
      try {
        await wsHandler.onMessage(
          fakeWs,
          JSON.stringify({ cmd: 'ACK', id: String(job.id), token: lockToken, reqId: 'r1' }),
          {
            queueManager: qm,
            authTokens: new Set(['tok']),
            authenticated: true,
            clientId: 'ws-settle-client',
          }
        );
        expect(replies).toHaveLength(1);
        const parsed = JSON.parse(replies[0]) as { ok: boolean; error?: string };
        expect(parsed.ok).toBe(true);

        // Non-object JSON frames ("null", "[]", "123") MUST still be rate-limited!
        for (const payload of ['null', '[]', '123', '"hello"']) {
          replies.length = 0;
          await wsHandler.onMessage(fakeWs, payload, {
            queueManager: qm,
            authTokens: new Set(['tok']),
            authenticated: true,
            clientId: 'ws-settle-client',
          });
          expect(replies).toHaveLength(1);
          expect(JSON.parse(replies[0])).toMatchObject({ ok: false, error: 'Rate limit exceeded' });
        }

        // Unauthenticated clients MUST be rate-limited before parsing even for settlement commands!
        const unauthWs = {
          data: {
            id: 'ws-unauth-client',
            authenticated: false,
            queueFilter: null,
            subscriptions: null,
          },
          send(msg: string) {
            replies.push(msg);
          },
        } as unknown as Parameters<WsHandler['onMessage']>[0];
        replies.length = 0;
        await wsHandler.onMessage(
          unauthWs,
          JSON.stringify({ cmd: 'ACK', id: String(job.id), token: lockToken }),
          {
            queueManager: qm,
            authTokens: new Set(['tok']),
            authenticated: false,
            clientId: 'ws-unauth-client',
          }
        );
        expect(replies).toHaveLength(1);
        expect(JSON.parse(replies[0])).toMatchObject({ ok: false, error: 'Rate limit exceeded' });
      } finally {
        limiter.isAllowed = origIsAllowed;
      }
    } finally {
      qm.shutdown();
    }
  });
});
