/**
 * Reproduction for K8s Bug 2 (default SQLite broker + concurrency: 200):
 * 1. TcpConnectionPool.getNextClient() never warms connections 1..poolSize-1 on lazy pools,
 *    funneling 100% of Worker traffic over 1 socket and hitting per-connection rate limits 8x early.
 * 2. Server TCP rate limiter rejects authenticated ACK/ACKB/JobHeartbeatB commands with
 *    "Rate limit exceeded", causing AckBatcher to drop ACKs, stall ~50s, and duplicate-run jobs.
 * 3. AckBatcher drops ACKs after 700 ms (4 attempts) during transient broker/PostgreSQL restarts
 *    instead of retrying across multi-second failovers, while wasting retries on permanent errors.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { Queue } from '../src/client/queue/queue';
import { Worker } from '../src/client/worker/worker';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { getRateLimiter, stopRateLimiter } from '../src/infrastructure/server/rateLimiter';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

let manager: QueueManager | null = null;
let server: TcpServer | null = null;

afterEach(() => {
  server?.stop();
  manager?.shutdown();
  stopRateLimiter();
  server = null;
  manager = null;
});

describe('K8s Bug 2: pool warming, settlement rate-limit exemption, and AckBatcher resilience', () => {
  test('2A: lazy TcpConnectionPool warms all poolSize connections once traffic flows', async () => {
    manager = new QueueManager();
    server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: server.server.port,
      poolSize: 4,
      pingInterval: 0,
    });
    try {
      // Lazy construction opens zero sockets before first send.
      expect(server.getConnectionCount()).toBe(0);

      for (let i = 0; i < 20; i++) {
        const res = await pool.send({ cmd: 'Ping' });
        expect(res.ok).toBe(true);
      }
      // Give background pool warming a brief tick to finish local TCP handshakes.
      const deadline = Date.now() + 1_000;
      while (pool.getConnectedCount() < 4 && Date.now() < deadline) await Bun.sleep(10);

      expect(pool.getConnectedCount()).toBe(4);
      expect(server.getConnectionCount()).toBe(4);
    } finally {
      pool.close();
    }
  });

  test('2B: authenticated ACKB and JobHeartbeatB are not rejected by protocol rate limit', async () => {
    stopRateLimiter();
    // Tight limit: 3 commands per 60s per connection.
    getRateLimiter({ maxRequests: 3, windowMs: 60_000, cleanupIntervalMs: 0 });
    manager = new QueueManager();
    server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: server.server.port,
      poolSize: 1,
      pingInterval: 0,
    });
    try {
      // 1: PUSH, 2: PULL, 3: Ping -> exhausts the 3-request window on this connection.
      const pushed = await pool.send({ cmd: 'PUSH', queue: 'rl-ack', data: { v: 1 } });
      expect(pushed.ok).toBe(true);
      const pulled = await pool.send({ cmd: 'PULL', queue: 'rl-ack', owner: 'w1' });
      expect(pulled.ok).toBe(true);
      const job = pulled.job as { id: string };
      const token = pulled.token as string;
      const pingOk = await pool.send({ cmd: 'Ping' });
      expect(pingOk.ok).toBe(true);

      // Ordinary Ping is STILL rate-limited as expected.
      const pingLimited = await pool.send({ cmd: 'Ping' });
      expect(pingLimited.ok).toBe(false);
      expect(pingLimited.error).toBe('Rate limit exceeded');

      // Lease heartbeat and completion ACKB for already-owned work MUST succeed!
      const hb = await pool.send({ cmd: 'JobHeartbeatB', ids: [job.id], tokens: [token] });
      expect(hb.ok).toBe(true);
      const ackb = await pool.send({
        cmd: 'ACKB',
        ids: [job.id],
        results: [{ done: true }],
        tokens: [token],
      });
      expect(ackb.ok).toBe(true);
    } finally {
      pool.close();
    }

    // Security check: unauthenticated connections on a token-protected server are NOT exempt.
    server.stop();
    stopRateLimiter();
    getRateLimiter({ maxRequests: 1, windowMs: 60_000, cleanupIntervalMs: 0 });
    server = createTcpServer(manager, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret-token'],
    });
    const unauthPool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: server.server.port,
      poolSize: 1,
      pingInterval: 0,
    });
    try {
      const first = await unauthPool.send({ cmd: 'ACKB', ids: ['fake'] });
      expect(first.ok).toBe(false);
      expect(first.error).toBe('Not authenticated');
      const second = await unauthPool.send({ cmd: 'ACKB', ids: ['fake'] });
      expect(second.ok).toBe(false);
      expect(second.error).toBe('Rate limit exceeded');
    } finally {
      unauthPool.close();
    }
  });

  test('2C: high-concurrency Worker completes burst without lost ACKs or duplicate runs under tight rate limit', async () => {
    stopRateLimiter();
    // Scaled-down exact analog of cap.ts (60k jobs vs 10k limit): 1,500 jobs vs 120 req/min limit.
    // With 8 pooled connections + exempt settlement commands, 150 PULLBs spread across 8 sockets
    // (~19 PULLBs/socket) stay well below 120/socket and never lose an ACK or duplicate-run a job.
    getRateLimiter({ maxRequests: 120, windowMs: 60_000, cleanupIntervalMs: 0 });
    manager = new QueueManager();
    server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: server.server.port, pingInterval: 0 };
    const queue = new Queue('burst-rl', { embedded: false, connection: conn });
    const runs = new Map<number, number>();
    const errors: string[] = [];
    const total = 1_500;
    let done = 0;

    const worker = new Worker(
      'burst-rl',
      async (job) => {
        const i = (job.data as { i: number }).i;
        runs.set(i, (runs.get(i) ?? 0) + 1);
        return { i };
      },
      { embedded: false, connection: conn, concurrency: 64 }
    );
    worker.on('completed', () => done++);
    worker.on('error', (err) => errors.push(err.message));

    try {
      await queue.addBulk(Array.from({ length: total }, (_, i) => ({ name: 't', data: { i } })));
      const deadline = Date.now() + 10_000;
      while (done < total && Date.now() < deadline) await Bun.sleep(25);

      expect(done).toBe(total);
      expect(runs.size).toBe(total);
      const duplicates = [...runs.values()].filter((count) => count > 1).length;
      expect(duplicates).toBe(0);
      expect(errors.filter((m) => m.includes('Rate limit exceeded'))).toEqual([]);
    } finally {
      await worker.close();
      await queue.disconnect();
    }
  }, 15_000);

  test('2D: AckBatcher retries transient outages beyond 4 attempts and fails fast on permanent errors', async () => {
    manager = new QueueManager();
    server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    let transientAttempts = 0;
    let permanentAttempts = 0;
    let injectTransient = true;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest(cmd) {
        if (cmd === 'ACKB') {
          if (injectTransient) {
            transientAttempts++;
            if (transientAttempts <= 5) {
              return { reply: { ok: false, error: 'Internal server error' } };
            }
          } else {
            permanentAttempts++;
          }
        }
        return 'forward';
      },
    });
    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 1,
      pingInterval: 0,
    });

    try {
      await pool.connect();

      // Transient outage lasting 5 attempts (simulating K8s PostgreSQL/broker failover) succeeds with defaults.
      await manager.push('k8s-2d', { data: { ok: true } });
      const pulled = await manager.pullWithLock('k8s-2d', 'w-2d', 0, 30_000);
      const transientBatcher = new AckBatcher({
        batchSize: 1,
        interval: 10,
        embedded: false,
        retryDelayMs: 5,
      });
      transientBatcher.setTcp(pool);
      try {
        expect(
          await transientBatcher.queue(String(pulled.job!.id), { ok: true }, pulled.token!)
        ).toBe(true);
        expect(transientAttempts).toBe(6);
        expect(await manager.getJobState(pulled.job!.id)).toBe('completed');
      } finally {
        transientBatcher.stop();
      }

      // Permanent ownership/not-found error from real broker fails immediately without wasting retries.
      injectTransient = false;
      const permBatcher = new AckBatcher({
        batchSize: 1,
        interval: 10,
        embedded: false,
        retryDelayMs: 50,
      });
      permBatcher.setTcp(pool);
      try {
        await expect(permBatcher.queue('j-perm-missing', { ok: true }, 'tok')).rejects.toThrow(
          'Job not found'
        );
        expect(permanentAttempts).toBe(1);
      } finally {
        permBatcher.stop();
      }
    } finally {
      pool.close();
      proxy.stop();
    }
  });

  test('2E: AckBatcher isolates a single expired lock token in a batch without poisoning valid siblings', async () => {
    manager = new QueueManager();
    server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: server.server.port,
      poolSize: 1,
      pingInterval: 0,
    });
    const batcher = new AckBatcher({
      batchSize: 5,
      interval: 50,
      embedded: false,
      retryDelayMs: 5,
    });
    batcher.setTcp(pool);

    try {
      for (let i = 0; i < 5; i++) {
        const res = await pool.send({ cmd: 'PUSH', queue: 'sibling-ack', data: { i } });
        expect(res.ok).toBe(true);
      }
      const pulled = await pool.send({
        cmd: 'PULLB',
        queue: 'sibling-ack',
        count: 5,
        owner: 'w-sibling',
      });
      expect(pulled.ok).toBe(true);
      const jobs = pulled.jobs as Array<{ id: string }>;
      const tokens = pulled.tokens as string[];
      expect(jobs).toHaveLength(5);

      // Queue all 5 in one batch: item #2 has a stale/wrong token, items #0,1,3,4 are 100% valid.
      const settled = await Promise.allSettled([
        batcher.queue(jobs[0].id, { i: 0 }, tokens[0]),
        batcher.queue(jobs[1].id, { i: 1 }, tokens[1]),
        batcher.queue(jobs[2].id, { i: 2 }, 'stale-expired-token'),
        batcher.queue(jobs[3].id, { i: 3 }, tokens[3]),
        batcher.queue(jobs[4].id, { i: 4 }, tokens[4]),
      ]);

      // All 4 innocent siblings MUST resolve true; ONLY #2 may reject!
      expect(settled[0]).toEqual({ status: 'fulfilled', value: true });
      expect(settled[1]).toEqual({ status: 'fulfilled', value: true });
      expect(settled[2].status).toBe('rejected');
      expect(settled[3]).toEqual({ status: 'fulfilled', value: true });
      expect(settled[4]).toEqual({ status: 'fulfilled', value: true });

      // Confirm on the server that the 4 valid jobs completed and only #2 remained active.
      const counts = manager.getQueueJobCounts('sibling-ack');
      expect(counts.completed).toBe(4);
      expect(counts.active).toBe(1);
    } finally {
      batcher.stop();
      pool.close();
    }

    // Connection-level auth error from a real token-protected broker must NOT split into N single-ACK retries.
    const authServer = createTcpServer(manager, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret-token'],
    });
    const sentCommands: string[] = [];
    const authProxy = new RealTcpFaultProxy({
      upstreamPort: authServer.server.port,
      onRequest(cmd) {
        sentCommands.push(cmd);
        return 'forward';
      },
    });
    const unauthPool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: authProxy.port,
      poolSize: 1,
      pingInterval: 0,
    });
    const authBatcher = new AckBatcher({
      batchSize: 3,
      interval: 50,
      embedded: false,
      retryDelayMs: 5,
    });
    authBatcher.setTcp(unauthPool);
    try {
      const results = await Promise.allSettled([
        authBatcher.queue('a1', null, 't1'),
        authBatcher.queue('a2', null, 't2'),
        authBatcher.queue('a3', null, 't3'),
      ]);
      expect(results.every((r) => r.status === 'rejected')).toBe(true);
      expect(sentCommands).toEqual(['ACKB']);
    } finally {
      authBatcher.stop();
      unauthPool.close();
      authProxy.stop();
      authServer.stop();
    }
  });
});
