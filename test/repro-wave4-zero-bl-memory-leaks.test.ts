import { afterEach, describe, expect, setSystemTime, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { getDlqConfig, setDlqConfig } from '../src/client/queue/dlq';
import { obliterate } from '../src/client/queue/operations/control';
import { getStallConfig, setStallConfig } from '../src/client/queue/stall';
import { TcpConnectionPool, closeAllSharedPools } from '../src/client/tcpPool';
import { Worker } from '../src/client/worker/worker';
import { WaiterManager } from '../src/domain/queue/waiterManager';
import { jobId, type JobId } from '../src/domain/types/job';
import { EventType } from '../src/domain/types/queue';
import {
  collectBacklogVelocity,
  collectQueueThroughput,
} from '../src/infrastructure/cloud/snapshot/analytics';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { SqliteTelemetryStore } from '../src/infrastructure/persistence/sqlite/telemetryStore';
import { CronScheduler } from '../src/infrastructure/scheduler/cronScheduler';
import { SocketWriteQueue } from '../src/infrastructure/server/socketWriteQueue';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { encodeFramedMessagePack as packFramedWithByteViews } from '../src/shared/msgpack';
import { shardIndex } from '../src/shared/hash';

const tempDirs: string[] = [];
const managers: QueueManager[] = [];
const schedulers: CronScheduler[] = [];
const dbs: Database[] = [];
const storages: SqliteStorage[] = [];

function createTempDbPath(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-wave4-mem-leaks-'));
  tempDirs.push(dir);
  return join(dir, 'bunqueue.db');
}

function trackManager(qm: QueueManager): QueueManager {
  managers.push(qm);
  return qm;
}

afterEach(() => {
  while (managers.length > 0) managers.pop()?.shutdown();
  while (schedulers.length > 0) schedulers.pop()?.stop();
  while (storages.length > 0) storages.pop()?.close();
  while (dbs.length > 0) dbs.pop()?.close();
  while (tempDirs.length > 0) rmSync(tempDirs.pop()!, { recursive: true, force: true });
  closeAllSharedPools();
});

describe('Wave 4 zero-business-logic memory leak and pinning hardening', () => {
  test('1. WaiterManager compacts cancelled entries under overlapping idle long-polls and clears dead refs', async () => {
    const wm = new WaiterManager();
    const keepController = new AbortController();
    const longWait = wm.waitForJob('idle-q', 60_000, keepController.signal);

    // 2,500 overlapping aborted polls while 1 persistent waiter keeps active >= 1 and head === 0.
    for (let i = 0; i < 2_500; i++) {
      const ac = new AbortController();
      const p = wm.waitForJob('idle-q', 60_000, ac.signal);
      ac.abort();
      await p;
    }

    const queues = Reflect.get(wm, 'queues') as Map<
      string,
      { entries: Array<Record<string, unknown>>; head: number; active: number }
    >;
    const state = queues.get('idle-q');
    expect(state).toBeDefined();
    expect(state!.active).toBe(1);
    expect(state!.entries.length).toBeLessThan(64);

    // Existing live waiter still wakes immediately on notify().
    wm.notify('idle-q');
    await longWait;
    expect(wm.length).toBe(0);
    expect(queues.size).toBe(0);
  });

  test('2. Read-only queries, empty pulls, and unregistered controls do not allocate phantom shard structures', async () => {
    const qm = trackManager(new QueueManager());
    for (let i = 0; i < 60; i++) {
      const name = `phantom-q-${i}`;
      expect(await qm.pull(name, 0)).toBeNull();
      expect(await qm.pullBatch(name, 5, 0)).toEqual([]);
      expect(qm.getJobs(name, { state: 'waiting', start: 0, end: 10 })).toEqual([]);
      expect(qm.getQueueLimits(name)).toEqual({ rateLimit: null, concurrencyLimit: null });
      qm.resume(name);
    }

    let totalQueues = 0;
    let totalStates = 0;
    let totalWaiters = 0;
    for (const shard of qm.getShards()) {
      totalQueues += shard.queues.size;
      const limiterManager = Reflect.get(shard, 'limiterManager') as {
        queueState: Map<string, unknown>;
      };
      totalStates += limiterManager.queueState.size;
      const waiterManager = Reflect.get(shard, 'waiterManager') as {
        queues: Map<string, unknown>;
      };
      totalWaiters += waiterManager.queues.size;
    }

    expect(totalQueues).toBe(0);
    expect(totalStates).toBe(0);
    expect(totalWaiters).toBe(0);
  });

  test('3. SocketWriteQueue detaches oversized msgpackr backing ArrayBuffers under real loopback backpressure and clears flushed slots', async () => {
    // Grow msgpackr's shared target buffer with one large 4 MiB frame.
    const bigFrame = packFramedWithByteViews({ cmd: 'PUSH', blob: 'X'.repeat(4 * 1024 * 1024) });
    expect(bigFrame.byteLength).toBeGreaterThan(4 * 1024 * 1024);

    const peerHolder: { socket: net.Socket | null } = { socket: null };
    let resolvePeer!: () => void;
    const peerReady = new Promise<void>((resolve) => {
      resolvePeer = resolve;
    });
    const server = net.createServer((sock) => {
      peerHolder.socket = sock;
      sock.pause();
      sock.on('error', () => {});
      resolvePeer();
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const port = (server.address() as net.AddressInfo).port;
    const client = await Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: { data() {}, drain() {} },
    });

    try {
      await peerReady;
      const queue = new SocketWriteQueue(64 * 1024 * 1024);
      // Fill the real loopback TCP kernel send buffer until a real short write triggers backpressure.
      const fillChunk = new Uint8Array(4 * 1024 * 1024);
      for (let i = 0; i < 32 && !queue.hasPending; i++) {
        expect(queue.write(client, fillChunk)).toBe(true);
      }
      expect(queue.hasPending).toBe(true);

      const pending = Reflect.get(queue, 'pending') as Uint8Array[];
      const backpressureStartIdx = pending.length;

      // Enqueue 25 tiny frames while the real socket is backpressured.
      for (let i = 0; i < 25; i++) {
        const tiny = packFramedWithByteViews({ ok: true, id: i });
        expect(queue.write(client, tiny)).toBe(true);
      }

      const tinyChunks = pending.slice(backpressureStartIdx);
      expect(tinyChunks.length).toBe(25);
      const uniqueBuffers = new Set<ArrayBufferLike>();
      let tinyLogicalBytes = 0;
      let totalBackingBytes = 0;
      for (const chunk of tinyChunks) {
        tinyLogicalBytes += chunk.byteLength;
        if (!uniqueBuffers.has(chunk.buffer)) {
          uniqueBuffers.add(chunk.buffer);
          totalBackingBytes += chunk.buffer.byteLength;
        }
      }

      // 25 tiny frames (~325 logical bytes) must NOT pin multi-megabyte msgpackr slab buffers.
      expect(tinyLogicalBytes).toBeLessThan(2_048);
      expect(totalBackingBytes).toBeLessThan(256 * 1024);

      // Resume real peer so kernel drains and flush() clears every buffered slot.
      peerHolder.socket!.resume();
      peerHolder.socket!.on('data', () => {});
      const deadline = Date.now() + 5_000;
      while (queue.hasPending && Date.now() < deadline) {
        expect(queue.flush(client)).toBe(true);
        if (queue.hasPending) await Bun.sleep(10);
      }
      expect(queue.hasPending).toBe(false);
      expect(queue.bytesQueued).toBe(0);
      expect((Reflect.get(queue, 'pending') as Uint8Array[]).length).toBe(0);
    } finally {
      client.end();
      peerHolder.socket?.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  test('4. GroupScheduler secondary heaps compact stale tombstones during shard maintenance', async () => {
    const qm = trackManager(new QueueManager());
    const q = 'q-group-compact';
    // Hold a live grouped job in group g1 so GroupQueueState stays active, plus an anchor in g2.
    await qm.push(q, { data: 'anchor-g1', groupId: 'g1', priority: 100 });
    await qm.push(q, { data: 'anchor-g2', groupId: 'g2', priority: 100 });
    await qm.push(q, { data: 'anchor-plain', priority: 100 });

    // Push and cancel 400 lower-priority jobs across g2 lane and plain secondary heap.
    for (let i = 0; i < 400; i++) {
      const gJob = await qm.push(q, { data: i, groupId: 'g2', priority: 1 });
      await qm.cancel(gJob.id);
      const pJob = await qm.push(q, { data: i, priority: 1 });
      await qm.cancel(pJob.id);
    }

    const shard = qm.getShards()[shardIndex(q)];
    const gs = Reflect.get(shard, 'groupScheduler') as {
      queues: Map<
        string,
        {
          plain: { needsCompaction: (t: number) => boolean; getStaleRatio: () => number };
          lanes: Map<
            string,
            { jobs: { needsCompaction: (t: number) => boolean; getStaleRatio: () => number } }
          >;
        }
      >;
    };

    // Invoke cleanup maintenance pass (same path background cleanup runs).
    const contextFactory = Reflect.get(qm, 'contextFactory') as {
      getBackgroundContext: () => Parameters<
        typeof import('../src/application/cleanupTasks').cleanup
      >[0];
    };
    const { cleanup } = await import('../src/application/cleanupTasks');
    await cleanup(contextFactory.getBackgroundContext());

    const gState = gs.queues.get(q)!;
    expect(gState).toBeDefined();
    expect(gState.plain.getStaleRatio()).toBeLessThan(0.2);
    expect(gState.lanes.get('g2')!.jobs.getStaleRatio()).toBeLessThan(0.2);
  });

  test('5. CronScheduler compacts stale cronHeap entries and clears lastFiredAt on maxLimit expiry', async () => {
    const scheduler = new CronScheduler();
    schedulers.push(scheduler);
    scheduler.setPushCallback(async () => undefined);

    // Keep one live earlier cron at the root of cronHeap while overwriting/removing 400 others.
    scheduler.add({ name: 'anchor', queue: 'q-cron', data: {}, repeatEvery: 60_000 });
    for (let i = 0; i < 400; i++) {
      scheduler.add({
        name: `churn-${i}`,
        queue: 'q-cron',
        data: { blob: 'C'.repeat(256) },
        repeatEvery: 3_600_000,
      });
      scheduler.remove(`churn-${i}`);
    }

    const heap = Reflect.get(scheduler, 'cronHeap') as { size: number };
    expect(heap.size).toBeLessThan(32);

    // Exhaust a maxLimit=1 cron and verify lastFiredAt is cleaned up.
    scheduler.add({
      name: 'one-shot',
      queue: 'q-cron',
      data: { once: true },
      repeatEvery: 10,
      maxLimit: 1,
      immediately: true,
    });
    await (scheduler as unknown as { tick: () => Promise<void> }).tick();
    expect(scheduler.get('one-shot')).toBeUndefined();
    const lastFiredAt = Reflect.get(scheduler, 'lastFiredAt') as Map<string, number>;
    expect(lastFiredAt.has('one-shot')).toBe(false);
  });

  test('6. Client TCP DLQ and stall config caches are LRU-bounded and cleared on obliterate', () => {
    const qm = trackManager(new QueueManager());
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const realTcp = new TcpConnectionPool({
      host: '127.0.0.1',
      port: server.server.port,
      poolSize: 1,
      pingInterval: 0,
    });
    const makeCtx = (name: string) => ({
      name,
      embedded: false,
      tcp: realTcp,
      onBackgroundError: () => true,
    });

    try {
      const prefix = `w4-tcp-cache-${Date.now()}`;
      const total = 10_200;
      for (let i = 0; i < total; i++) {
        const ctx = makeCtx(`${prefix}-${i}`);
        setDlqConfig(ctx, { maxAge: 1000 + i });
        setStallConfig(ctx, { stallInterval: 2000 + i });
      }

      // Oldest entry (index 0) must be evicted by LRU cap (<= 10_000).
      expect(getDlqConfig(makeCtx(`${prefix}-0`))).toEqual({});
      expect(getStallConfig(makeCtx(`${prefix}-0`)).stallInterval).toBe(30_000);

      // Recent active entry remains cached with exact config.
      const liveIdx = total - 2;
      expect(getDlqConfig(makeCtx(`${prefix}-${liveIdx}`)).maxAge).toBe(1000 + liveIdx);
      expect(getStallConfig(makeCtx(`${prefix}-${liveIdx}`)).stallInterval).toBe(2000 + liveIdx);

      // Obliterating a queue clears its cached DLQ and stall config immediately.
      const obIdx = total - 1;
      const obName = `${prefix}-${obIdx}`;
      obliterate(makeCtx(obName));
      expect(getDlqConfig(makeCtx(obName))).toEqual({});
      expect(getStallConfig(makeCtx(obName)).stallInterval).toBe(30_000);
    } finally {
      realTcp.close();
      server.stop();
    }
  });

  test('7. Cloud snapshot analytics prunes disappeared queues from previousQueueTotals and previousQueueWaiting', () => {
    let fakeNow = 1_700_000_000_000;
    setSystemTime(new Date(fakeNow));
    try {
      const ephemeral = `cloud-ephem-${Math.random()}`;
      const live = `cloud-live-${Math.random()}`;

      // Snapshot 1: both ephemeral (high counts/waiting) and live exist.
      collectQueueThroughput([
        { name: ephemeral, totalCompleted: 100, totalFailed: 0 },
        { name: live, totalCompleted: 10, totalFailed: 0 },
      ]);
      collectBacklogVelocity([
        { name: ephemeral, waiting: 100 },
        { name: live, waiting: 10 },
      ]);

      // Snapshot 2 (+10s): ephemeral disappeared; live continues growing.
      fakeNow += 10_000;
      setSystemTime(new Date(fakeNow));
      const tp2 = collectQueueThroughput([{ name: live, totalCompleted: 30, totalFailed: 0 }]);
      const vel2 = collectBacklogVelocity([{ name: live, waiting: 20 }]);
      expect(tp2[live]?.completePerSec).toBe(2);
      expect(vel2[live]?.deltaWaiting).toBe(10);

      // Snapshot 3 (+10s): ephemeral recreated fresh with low counts.
      // Because it was pruned on Snapshot 2, Snapshot 3 must treat it as new (no stale negative delta).
      fakeNow += 10_000;
      setSystemTime(new Date(fakeNow));
      const tp3 = collectQueueThroughput([
        { name: ephemeral, totalCompleted: 1, totalFailed: 0 },
        { name: live, totalCompleted: 50, totalFailed: 0 },
      ]);
      const vel3 = collectBacklogVelocity([
        { name: ephemeral, waiting: 1 },
        { name: live, waiting: 25 },
      ]);
      expect(tp3[ephemeral]).toBeUndefined();
      expect(vel3[ephemeral]).toBeUndefined();
      expect(tp3[live]?.completePerSec).toBe(2);
      expect(vel3[live]?.deltaWaiting).toBe(5);
    } finally {
      setSystemTime();
    }
  });

  test('8. SqliteTelemetryStore bounds eventCounts RAM map with LRU and preserves exact SQLite counts on cache miss', () => {
    const dbPath = createTempDbPath();
    const storage = new SqliteStorage({ path: dbPath });
    storages.push(storage);
    const db = Reflect.get(storage, 'db') as Database;

    const store = new (
      SqliteTelemetryStore as unknown as new (
        db: Database,
        maxTrackedQueues?: number
      ) => SqliteTelemetryStore
    )(db, 5);
    const eventCounts = Reflect.get(store, 'eventCounts') as { size: number };

    for (let i = 0; i < 20; i++) {
      store.writeQueueEvents(
        [
          {
            eventType: EventType.Completed,
            queue: `sql-ephem-${i}`,
            jobId: jobId(`j-${i}`),
            timestamp: 1_700_000_000_000 + i,
          },
        ],
        10,
        60
      );
    }

    expect(eventCounts.size).toBeLessThanOrEqual(5);

    // Writing again to an evicted queue ('sql-ephem-0') lazily reloads its exact count from SQLite.
    for (let k = 0; k < 3; k++) {
      store.writeQueueEvents(
        [
          {
            eventType: EventType.Completed,
            queue: 'sql-ephem-0',
            jobId: jobId(`j-0-extra-${k}`),
            timestamp: 1_700_000_001_000 + k,
          },
        ],
        2,
        60
      );
    }
    expect(store.countQueueEvents('sql-ephem-0')).toBe(2);
    expect(store.getMetricMeta('sql-ephem-0', 'completed')?.total_count).toBe(4);
  });

  test('10. WorkerBuffer clears consumed delivery slots and resets pendingJobs array when drained', () => {
    const worker = new Worker('q-buf-test', async () => 'ok', { embedded: true, autorun: false });
    try {
      const buf = worker as unknown as {
        pendingJobs: Array<unknown>;
        pendingJobsHead: number;
        bufferPulledJobs: (
          deliveries: Array<{ job: { id: JobId; data: unknown }; token?: string }>
        ) => void;
        getBufferedJob: () => unknown;
      };
      const deliveries = Array.from({ length: 10 }, (_, i) => ({
        job: { id: jobId(`b-${i}`), data: { payload: 'B'.repeat(1024) } },
      }));
      buf.bufferPulledJobs(deliveries);

      // Consume first item: slot 0 must be cleared immediately.
      expect(buf.getBufferedJob()).toBeDefined();
      expect(buf.pendingJobs[0]).toBeUndefined();

      // Consume remaining 9 items: array must reset to empty immediately when drained (not stay length 10 pinning payloads).
      for (let i = 1; i < 10; i++) expect(buf.getBufferedJob()).toBeDefined();
      expect(buf.pendingJobs.length).toBe(0);
      expect(buf.pendingJobsHead).toBe(0);
    } finally {
      void worker.close(true);
    }
  });

  test('11. QueueManager.shutdown() clears shard runtime maps, live waiter timers, and perQueueMetrics', async () => {
    const qm = trackManager(new QueueManager());
    const j1 = await qm.push('q-shut', { data: 1 });
    const pulled = await qm.pull('q-shut');
    expect(pulled?.id).toBe(j1.id);
    await qm.ack(j1.id);
    await qm.push('q-shut', { data: 2 });

    // Start a long-lived embedded pull waiter on an empty queue.
    const pendingPull = qm.pull('q-shut-empty', 60_000);
    await Bun.sleep(10);
    const waiterShard = qm.getShards()[shardIndex('q-shut-empty')];
    const waiterManager = Reflect.get(waiterShard, 'waiterManager') as {
      queues: Map<string, unknown>;
      length: number;
    };
    expect(waiterManager.length).toBe(1);

    qm.shutdown();
    // Pending waiter settles promptly instead of keeping a 60s timer ref alive.
    const outcome = await Promise.race([
      pendingPull.then(() => 'settled'),
      Bun.sleep(200).then(() => 'hung'),
    ]);
    expect(outcome).toBe('settled');
    expect(waiterManager.length).toBe(0);
    expect(waiterManager.queues.size).toBe(0);

    const perQueueMetrics = Reflect.get(qm, 'perQueueMetrics') as { size: number };
    expect(perQueueMetrics.size).toBe(0);

    const dataShard = qm.getShards()[shardIndex('q-shut')];
    expect(dataShard.queues.size).toBe(0);
  });
});
