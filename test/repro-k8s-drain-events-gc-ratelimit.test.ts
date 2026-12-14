import { describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { PostgresEventCommitGc } from '../src/infrastructure/persistence/postgres/eventCommitGc';
import { createHttpServer } from '../src/infrastructure/server/http';
import { getRateLimiter, stopRateLimiter } from '../src/infrastructure/server/rateLimiter';

class WsTestClient {
  private readonly ws: WebSocket;
  private readonly inbox: string[] = [];
  private readonly waiters: Array<{
    resolve: (msg: string) => void;
    reject: (err: Error) => void;
  }> = [];

  private constructor(ws: WebSocket) {
    this.ws = ws;
    ws.addEventListener('message', (event) => {
      const msg = typeof event.data === 'string' ? event.data : String(event.data);
      const waiter = this.waiters.shift();
      if (waiter) waiter.resolve(msg);
      else this.inbox.push(msg);
    });
    ws.addEventListener('close', () => {
      const err = new Error('WebSocket closed before response');
      while (this.waiters.length > 0) this.waiters.shift()!.reject(err);
    });
  }

  static connect(url: string, headers?: Record<string, string>): Promise<WsTestClient> {
    return new Promise((resolve, reject) => {
      const ws = headers
        ? new WebSocket(url, { headers } as unknown as string[])
        : new WebSocket(url);
      const client = new WsTestClient(ws);
      ws.addEventListener('open', () => resolve(client), { once: true });
      ws.addEventListener('error', () => reject(new Error('WebSocket connection failed')), {
        once: true,
      });
    });
  }

  async sendRaw(payload: string): Promise<Record<string, unknown>> {
    this.ws.send(payload);
    while (true) {
      const parsed = JSON.parse(await this.nextMessage()) as Record<string, unknown>;
      // Real HTTP/WS server broadcasts job events to connected clients alongside command replies.
      if ('ok' in parsed) return parsed;
    }
  }

  sendJson(payload: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.sendRaw(JSON.stringify(payload));
  }

  private nextMessage(): Promise<string> {
    if (this.inbox.length > 0) return Promise.resolve(this.inbox.shift()!);
    return new Promise((resolve, reject) => {
      this.waiters.push({ resolve, reject });
    });
  }

  close(): void {
    this.ws.close();
  }
}

describe('Wave B: K8s drain /ready, EventCommitGc backoff, HTTP/WS settlement rate-limit', () => {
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
    stopRateLimiter();
    getRateLimiter({ windowMs: 60_000, maxRequests: 1, cleanupIntervalMs: 0 });
    const http = createHttpServer(qm, {
      port: 0,
      hostname: '127.0.0.1',
      authTokens: [token],
    });
    const port = http.server.port;

    try {
      const job = await qm.push('settle-http-q', { data: { ok: 1 } });
      const { job: pulled, token: lockToken } = await qm.pullWithLock('settle-http-q', 'w1');
      expect(pulled?.id).toBe(job.id);

      // Exhaust the real ProtocolRateLimiter bucket for 127.0.0.1 with 1 normal request
      const firstCount = await fetch(`http://127.0.0.1:${port}/queues/settle-http-q/counts`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      expect(firstCount.status).toBe(200);

      // Non-settlement route MUST now be rate-limited (429)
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
      expect(await qm.getJobState(job.id)).toBe('completed');
    } finally {
      http.stop();
      stopRateLimiter();
      qm.shutdown();
    }
  });

  test('authenticated WebSocket settlement commands bypass ProtocolRateLimiter over real WebSocket connections', async () => {
    const qm = new QueueManager();
    const token = 'wave-b-ws-secret';
    stopRateLimiter();
    getRateLimiter({ windowMs: 60_000, maxRequests: 2, cleanupIntervalMs: 0 });
    const http = createHttpServer(qm, {
      port: 0,
      hostname: '127.0.0.1',
      authTokens: [token],
    });
    const port = http.server.port;
    const wsUrl = `ws://127.0.0.1:${port}/ws`;
    const authHeaders = { Authorization: `Bearer ${token}` };

    let authedClient: WsTestClient | null = null;
    let unauthClient: WsTestClient | null = null;

    try {
      const job1 = await qm.push('settle-ws-q', { data: { ok: 1 } });
      const { token: lockToken1 } = await qm.pullWithLock('settle-ws-q', 'w1');
      const job2 = await qm.push('settle-ws-q', { data: { ok: 2 } });
      const { token: lockToken2 } = await qm.pullWithLock('settle-ws-q', 'w2');

      // Connect two real WebSocket clients while 127.0.0.1 has budget 2
      authedClient = await WsTestClient.connect(wsUrl, authHeaders);
      const client1Id = [...http.wsClients.keys()][0]!;
      unauthClient = await WsTestClient.connect(wsUrl, authHeaders);
      const client2Id = [...http.wsClients.keys()].find((id) => id !== client1Id)!;

      // Exhaust authenticated client's real per-client rate limiter bucket (maxRequests = 2)
      expect(await authedClient.sendJson({ cmd: 'Ping', reqId: 'p1' })).toMatchObject({ ok: true });
      expect(await authedClient.sendJson({ cmd: 'Ping', reqId: 'p2' })).toMatchObject({ ok: true });
      expect(await authedClient.sendJson({ cmd: 'Ping', reqId: 'p3' })).toMatchObject({
        ok: false,
        error: 'Rate limit exceeded',
      });

      // Authenticated ACK MUST bypass the exhausted rate limiter and complete the job
      const ackReply = await authedClient.sendJson({
        cmd: 'ACK',
        id: String(job1.id),
        token: lockToken1,
        reqId: 'r1',
      });
      expect(ackReply).toMatchObject({ ok: true, reqId: 'r1' });
      expect(await qm.getJobState(job1.id)).toBe('completed');

      // Non-object JSON frames ("null", "[]", "123", '"hello"') MUST still be rate-limited!
      for (const payload of ['null', '[]', '123', '"hello"']) {
        const reply = await authedClient.sendRaw(payload);
        expect(reply).toMatchObject({ ok: false, error: 'Rate limit exceeded' });
      }

      // Unauthenticated WS upgrade is denied on HTTP
      const unauthUpgrade = await fetch(`http://127.0.0.1:${port}/ws`);
      expect(unauthUpgrade.status === 401 || unauthUpgrade.status === 429).toBe(true);

      // Unauthenticated WebSocket sessions MUST be rate-limited before parsing even for ACK
      const serverWs2 = http.wsClients.get(client2Id)!;
      serverWs2.data.authenticated = false;
      expect(await unauthClient.sendJson({ cmd: 'Ping' })).toMatchObject({
        ok: false,
        error: 'Not authenticated',
      });
      expect(await unauthClient.sendJson({ cmd: 'Ping' })).toMatchObject({
        ok: false,
        error: 'Not authenticated',
      });
      const unauthAckReply = await unauthClient.sendJson({
        cmd: 'ACK',
        id: String(job2.id),
        token: lockToken2,
      });
      expect(unauthAckReply).toMatchObject({ ok: false, error: 'Rate limit exceeded' });
      expect(await qm.getJobState(job2.id)).toBe('active');
    } finally {
      authedClient?.close();
      unauthClient?.close();
      http.stop();
      stopRateLimiter();
      qm.shutdown();
    }
  });
});
