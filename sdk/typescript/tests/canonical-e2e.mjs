/**
 * Cross-runtime canonical E2E suite for the default `bunqueue-client` entry (`dist/index.js`).
 * Runs unchanged on Bun, Node.js 20+, Node.js 22+, and Deno 2+.
 * Covers: AUTH_TOKENS, v2.9.24 lease fencing (ExtendLock/JobHeartbeat/stale ACK),
 * BrokerAdmin ops, QueueEvents + waitJobUntilFinished, Simple Mode (Bunqueue),
 * and graceful disconnect() flushing autoBatch.
 */

import assert from 'node:assert/strict';
import {
  BrokerAdmin,
  Bunqueue,
  Queue,
  QueueEvents,
  TcpConnectionPool,
  Worker,
} from '../dist/index.js';
import { waitFor, withBroker } from './canonical-harness.mjs';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// 1. Auth + BrokerAdmin + QueueEvents + autoBatch disconnect + Simple Mode
const token = 'canonical-e2e-secret';
await withBroker(
  async (baseConn) => {
    const conn = { ...baseConn, token };
    const admin = new BrokerAdmin({ host: baseConn.host, port: baseConn.port, token });
    const unauthQueue = new Queue('auth-reject', {
      embedded: false,
      connection: { host: baseConn.host, port: baseConn.port, token: 'wrong-token', poolSize: 1 },
    });
    const queue = new Queue('canonical-e2e', { embedded: false, connection: conn });
    const events = new QueueEvents('canonical-e2e', { embedded: false, connection: conn });

    try {
      await assert.rejects(() => unauthQueue.add('nope', { x: 1 }), /auth/i);

      // BrokerAdmin v2.9.24 broker-wide operations
      assert.equal(await admin.ping(), true);
      const hello = await admin.hello();
      assert.ok(hello && typeof hello === 'object');
      const stats = await admin.getStats();
      assert.ok(stats && typeof stats === 'object');
      const storage = await admin.getStorageStatus();
      assert.ok(storage && typeof storage === 'object');
      const prom = await admin.getPrometheusMetrics();
      assert.ok(typeof prom === 'string' && prom.length > 0);
      const overview = await admin.getDashboardOverview();
      assert.ok(overview && typeof overview === 'object');
      const queuesDash = await admin.getDashboardQueues();
      assert.ok(queuesDash && typeof queuesDash === 'object');
      await admin.compactMemory();

      // QueueEvents + waitJobUntilFinished + BrokerAdmin getJobByCustomId/getProgress
      await events.waitUntilReady();
      const added = await queue.add('compute', { n: 21 }, { jobId: 'custom-e2e-21' });
      const byCustom = await admin.getJobByCustomId('custom-e2e-21');
      assert.equal(byCustom?.id, added.id);
      const worker = new Worker(
        'canonical-e2e',
        async (job) => {
          await job.updateProgress(60);
          const prog = await admin.getProgress(job.id);
          assert.equal(prog.progress, 60);
          return { doubled: job.data.n * 2 };
        },
        { embedded: false, connection: conn, concurrency: 2 }
      );
      worker.on('error', () => {});
      try {
        const result = await queue.waitJobUntilFinished(added.id, events, 15_000);
        assert.equal(result?.doubled, 42);
      } finally {
        await worker.close();
      }

      // autoBatch flushed by disconnect()
      const batchQueue = new Queue('canonical-batch-flush', {
        embedded: false,
        connection: conn,
        autoBatch: { enabled: true, maxSize: 100, maxDelayMs: 5_000 },
      });
      const pending = [
        batchQueue.add('b', { i: 1 }),
        batchQueue.add('b', { i: 2 }),
        batchQueue.add('b', { i: 3 }),
      ];
      await batchQueue.disconnect();
      const batchJobs = await Promise.all(pending);
      assert.equal(batchJobs.length, 3);
      const verifyBatch = new Queue('canonical-batch-flush', { embedded: false, connection: conn });
      try {
        assert.equal(await verifyBatch.countAsync(), 3);
      } finally {
        await verifyBatch.disconnect();
      }

      // Simple Mode (Bunqueue) with middleware + routes
      const mwSeen = [];
      const done = [];
      const app = new Bunqueue('canonical-simple', {
        embedded: false,
        connection: conn,
        routes: {
          greet: async (job) => {
            done.push(job.data.who);
            return { hi: job.data.who };
          },
        },
      });
      app.on('error', () => {});
      app.use(async (job, next) => {
        mwSeen.push(job.name);
        return next();
      });
      try {
        await app.add('greet', { who: 'bunqueue' });
        await waitFor(() => done.length >= 1, 10_000);
        assert.equal(done[0], 'bunqueue');
        assert.equal(mwSeen[0], 'greet');
      } finally {
        await app.close();
      }

      console.log(
        'PASS canonical E2E: auth, BrokerAdmin, QueueEvents, autoBatch disconnect, Simple Mode'
      );
    } finally {
      events.close();
      await queue.disconnect();
      await unauthQueue.disconnect();
      admin.close();
    }
  },
  { env: { AUTH_TOKENS: token } }
);

// 2. v2.9.24 lease fencing & lock-token enforcement over real TCP
await withBroker(async (conn) => {
  const queue = new Queue('canonical-fencing', { embedded: false, connection: conn });
  const wire = new TcpConnectionPool(conn);
  try {
    await queue.setStallConfigAsync({ stallInterval: 200, maxStalls: 3, gracePeriod: 50 });
    const added = await queue.add('fenced', { v: 1 });

    // Pull delivery 1 with short lockTtl (300 ms)
    const pull1 = await wire.send({
      cmd: 'PULL',
      queue: 'canonical-fencing',
      owner: 'fencing-w1',
      timeout: 500,
      lockTtl: 300,
    });
    assert.ok(pull1.ok && pull1.job && pull1.token, 'delivery 1 must receive a lock token');
    const token1 = String(pull1.token);

    // v2.9.24: ExtendLock rejects missing/empty/wrong tokens; succeeds with valid token
    const emptyExtend = await wire.send({
      cmd: 'ExtendLock',
      id: added.id,
      token: '',
      duration: 1_000,
    });
    assert.equal(emptyExtend.ok, false, 'empty token ExtendLock must fail');
    const wrongExtend = await wire.send({
      cmd: 'ExtendLock',
      id: added.id,
      token: 'wrong-tok',
      duration: 1_000,
    });
    assert.equal(wrongExtend.ok, false, 'wrong token ExtendLock must fail');
    const validExtend = await wire.send({
      cmd: 'ExtendLock',
      id: added.id,
      token: token1,
      duration: 300,
    });
    assert.equal(validExtend.ok, true, 'valid token ExtendLock must succeed');

    // v2.9.24: duration-bearing JobHeartbeat requires non-empty token
    const badHb = await wire.send({ cmd: 'JobHeartbeat', id: added.id, duration: 300 });
    assert.equal(badHb.ok, false, 'duration-bearing JobHeartbeat without token must fail');
    const goodHb = await wire.send({
      cmd: 'JobHeartbeat',
      id: added.id,
      token: token1,
      duration: 200,
    });
    assert.equal(goodHb.ok, true, 'duration-bearing JobHeartbeat with valid token must succeed');

    // Let delivery 1 expire and get reclaimed for delivery 2
    let pull2 = null;
    const deadline = Date.now() + 8_000;
    while (Date.now() < deadline) {
      const res = await wire.send({
        cmd: 'PULL',
        queue: 'canonical-fencing',
        owner: 'fencing-w2',
        timeout: 200,
        lockTtl: 10_000,
      });
      if (res.ok && res.job && res.token) {
        pull2 = res;
        break;
      }
      await sleep(100);
    }
    assert.ok(
      pull2 && pull2.token && pull2.token !== token1,
      'delivery 2 must acquire a new generation token'
    );
    const token2 = String(pull2.token);

    // Stale token1 ACK and ExtendLock must be fenced while token2 owns the lease
    const staleAck = await wire.send({
      cmd: 'ACK',
      id: added.id,
      token: token1,
      result: { from: 'stale' },
    });
    assert.equal(staleAck.ok, false, 'stale token1 ACK must be fenced');
    const staleExtend = await wire.send({
      cmd: 'ExtendLock',
      id: added.id,
      token: token1,
      duration: 5_000,
    });
    assert.equal(staleExtend.ok, false, 'stale token1 ExtendLock must be fenced');

    // Live token2 ACK completes cleanly with authoritative result
    const liveAck = await wire.send({
      cmd: 'ACK',
      id: added.id,
      token: token2,
      result: { from: 'live' },
    });
    assert.equal(liveAck.ok, true, 'live token2 ACK must succeed');
    const finished = await queue.getJob(added.id);
    assert.equal(finished?.returnvalue?.from, 'live');

    console.log(
      'PASS canonical E2E: v2.9.24 lease fencing, ExtendLock & JobHeartbeat token enforcement'
    );
  } finally {
    await queue.disconnect();
    wire.close();
  }
});
