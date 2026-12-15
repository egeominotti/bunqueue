import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue, shutdownManager, Worker, type ConcurrencyOptions } from '../src/client';
import { TcpClient } from '../src/client/tcp/client';
import { Shard } from '../src/domain/queue/shard';
import { createJob, generateJobId } from '../src/domain/types/job';
import {
  MIGRATION_TABLE,
  PRAGMA_SETTINGS,
  SCHEMA,
  SCHEMA_VERSION,
} from '../src/infrastructure/persistence/schema';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

interface TcpHarness {
  manager: QueueManager;
  server: TcpServer;
  port: number;
  queues: Queue<unknown>[];
  workers: Worker<unknown, unknown>[];
  clients: TcpClient[];
}

let tcpHarness: TcpHarness | null = null;
const extraManagers: QueueManager[] = [];
const extraQueues: Queue<unknown>[] = [];
const extraWorkers: Worker<unknown, unknown>[] = [];
const tempDirs: string[] = [];

function startTcp(): TcpHarness {
  const manager = new QueueManager();
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  tcpHarness = { manager, server, port: server.server.port, queues: [], workers: [], clients: [] };
  return tcpHarness;
}

function tcpConn(h: TcpHarness) {
  return { host: '127.0.0.1', port: h.port, pingInterval: 0, poolSize: 1 };
}

function tcpQueue<T>(h: TcpHarness, name: string): Queue<T> {
  const q = new Queue<T>(name, {
    autoBatch: { enabled: false },
    connection: tcpConn(h),
    embedded: false,
  });
  h.queues.push(q as Queue<unknown>);
  return q;
}

function embeddedQueue<T>(name: string, dataPath?: string): Queue<T> {
  const q = new Queue<T>(name, {
    autoBatch: { enabled: false },
    embedded: true,
    ...(dataPath && { dataPath }),
  });
  extraQueues.push(q as Queue<unknown>);
  return q;
}

function tempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 3_000,
  label = 'condition'
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await Bun.sleep(15);
  }
  throw new Error(`Timed out waiting for ${label} after ${timeoutMs}ms`);
}

afterEach(async () => {
  await Promise.allSettled(extraWorkers.splice(0).map((w) => w.close()));
  for (const q of extraQueues.splice(0)) q.close();
  for (const m of extraManagers.splice(0)) m.shutdown();
  if (tcpHarness) {
    await Promise.allSettled(tcpHarness.workers.map((w) => w.close()));
    for (const q of tcpHarness.queues) q.close();
    for (const c of tcpHarness.clients) c.close();
    tcpHarness.server.stop();
    tcpHarness.manager.shutdown();
    tcpHarness = null;
  }
  shutdownManager();
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { force: true, recursive: true });
  }
});

describe('v7 ConcurrencyOptions.ttlSeconds (Embedded)', () => {
  test('setGroupConcurrency with ttlSeconds caps concurrency, wakes waiting pull on expiry, and clears', async () => {
    const manager = new QueueManager();
    extraManagers.push(manager);
    const q = `v7-group-ttl-wake-${Bun.randomUUIDv7()}`;

    const startedAt = performance.now();
    await manager.setGroupConcurrency(q, 'g1', 1, { ttlSeconds: 0.25 });
    expect(await manager.getGroupConcurrency(q, 'g1')).toBe(1);

    await manager.push(q, { data: { n: 1 }, groupId: 'g1' });
    await manager.push(q, { data: { n: 2 }, groupId: 'g1' });

    const first = await manager.pull(q, 0, undefined, { concurrency: 4 });
    expect((first?.data as { n: number })?.n).toBe(1);
    expect(await manager.pull(q, 0, undefined, { concurrency: 4 })).toBeNull();

    // Long-polling pull MUST wake up when the 250ms TTL expires while job 1 is still active.
    const second = await manager.pull(q, 3_000, undefined, { concurrency: 4 });
    const elapsedMs = performance.now() - startedAt;

    expect((second?.data as { n: number })?.n).toBe(2);
    expect(elapsedMs).toBeGreaterThanOrEqual(180);
    expect(elapsedMs).toBeLessThan(1_200);
    expect(await manager.getGroupConcurrency(q, 'g1')).toBeNull();
    expect(await manager.removeGroupConcurrency(q, 'g1')).toBe(0);
  });

  test('setGroupConcurrency resets expiry when re-called with ttlSeconds and clears expiry when called without ttlSeconds', async () => {
    const qName = `v7-group-ttl-reset-${Bun.randomUUIDv7()}`;
    const q = embeddedQueue(qName);

    await q.setGroupConcurrency('g1', 1, { ttlSeconds: 0.15 });
    expect(await q.getGroupConcurrency('g1')).toBe(1);

    await Bun.sleep(80);
    // Reset to a longer TTL before the first expires
    await q.setGroupConcurrency('g1', 1, { ttlSeconds: 0.35 });
    await Bun.sleep(120);
    // Past original 150ms deadline, still active because reset gave 350ms from t=80ms
    expect(await q.getGroupConcurrency('g1')).toBe(1);

    // Calling without ttlSeconds makes it permanent
    await q.setGroupConcurrency('g1', 2);
    await Bun.sleep(300);
    expect(await q.getGroupConcurrency('g1')).toBe(2);

    // Numeric groupId works end-to-end
    await q.setGroupConcurrency(42, 3, { ttlSeconds: 0.2 });
    expect(await q.getGroupConcurrency(42)).toBe(3);
    await waitUntil(
      async () => (await q.getGroupConcurrency(42)) === null,
      2_000,
      'numeric group concurrency TTL expiry'
    );
    expect(await q.getGroupConcurrency(42)).toBeNull();
  });

  test('setGlobalConcurrencyAsync with ttlSeconds caps concurrency, wakes waiting worker on expiry, and un-maxes', async () => {
    const qName = `v7-global-ttl-emb-${Bun.randomUUIDv7()}`;
    const q = embeddedQueue<{ n: number }>(qName);

    await q.setGlobalConcurrencyAsync(1, { ttlSeconds: 0.2 });
    expect(await q.getGlobalConcurrency()).toBe(1);

    await q.add('job', { n: 1 });
    await q.add('job', { n: 2 });

    const job1Started = Promise.withResolvers<void>();
    const releaseJob1 = Promise.withResolvers<void>();
    const job2Started = Promise.withResolvers<number>();

    const worker = new Worker<{ n: number }, number>(
      qName,
      async (job) => {
        if (job.data.n === 1) {
          job1Started.resolve();
          await releaseJob1.promise;
          return 1;
        }
        job2Started.resolve(performance.now());
        return 2;
      },
      { concurrency: 2, embedded: true }
    );
    extraWorkers.push(worker as Worker<unknown, unknown>);

    try {
      await job1Started.promise;
      const t0 = performance.now();
      expect(await q.isMaxed()).toBe(true);

      // Job 2 must start once TTL expires EVEN THOUGH Job 1 is still active!
      const t2 = await Promise.race([
        job2Started.promise,
        Bun.sleep(2_500).then(() => {
          throw new Error('Job 2 stayed wedged after global concurrency TTL expired');
        }),
      ]);

      expect(t2 - t0).toBeLessThan(1_200);
      expect(await q.getGlobalConcurrency()).toBeNull();
      expect(await q.isMaxed()).toBe(false);
    } finally {
      releaseJob1.resolve();
    }
    await waitUntil(async () => (await q.getCompletedCount()) === 2, 2_000, 'both jobs complete');
  });

  test('setGlobalConcurrency (sync) resets TTL and converts to permanent when called without opts', async () => {
    const qName = `v7-global-sync-ttl-${Bun.randomUUIDv7()}`;
    const q = embeddedQueue(qName);

    q.setGlobalConcurrency(1, { ttlSeconds: 0.15 });
    expect(await q.getGlobalConcurrency()).toBe(1);

    await Bun.sleep(80);
    q.setGlobalConcurrency(1, { ttlSeconds: 0.35 });
    await Bun.sleep(120);
    expect(await q.getGlobalConcurrency()).toBe(1);

    q.setGlobalConcurrency(3);
    await Bun.sleep(300);
    expect(await q.getGlobalConcurrency()).toBe(3);

    q.setGlobalConcurrency(2, { ttlSeconds: 0.2 });
    expect(await q.getGlobalConcurrency()).toBe(2);
    await waitUntil(
      async () => (await q.getGlobalConcurrency()) === null,
      2_000,
      'sync global concurrency TTL expiry'
    );
    expect(await q.getGlobalConcurrency()).toBeNull();
  });

  test('updating an active permanent global concurrency to a TTL wakes an already-sleeping pull', async () => {
    const manager = new QueueManager();
    extraManagers.push(manager);
    const q = `v7-global-wake-sleeping-${Bun.randomUUIDv7()}`;

    manager.setConcurrency(q, 1);
    await manager.push(q, { data: { n: 1 } });
    await manager.push(q, { data: { n: 2 } });

    const first = await manager.pull(q, 0);
    expect((first?.data as { n: number })?.n).toBe(1);

    // Start long-poll BEFORE a TTL is attached
    const waitingPull = manager.pull(q, 3_000);
    await Bun.sleep(40);
    const startedAt = performance.now();
    manager.setConcurrency(q, 1, { ttlSeconds: 0.15 });

    const second = await waitingPull;
    const elapsedMs = performance.now() - startedAt;
    expect((second?.data as { n: number })?.n).toBe(2);
    expect(elapsedMs).toBeGreaterThanOrEqual(110);
    expect(elapsedMs).toBeLessThan(1_000);
    expect(manager.getQueueLimitStatus(q).concurrencyLimit).toBeNull();
    expect(manager.getQueueLimitStatus(q).maxed).toBe(false);
  });

  test('validates ttlSeconds strictly on sync and async methods', async () => {
    const q = embeddedQueue(`v7-validate-emb-${Bun.randomUUIDv7()}`);
    await q.setGroupConcurrency('g1', 2);
    await q.setGlobalConcurrencyAsync(2);

    const invalidInputs: unknown[] = [
      { ttlSeconds: 0 },
      { ttlSeconds: -1 },
      { ttlSeconds: -0.001 },
      { ttlSeconds: Number.NaN },
      { ttlSeconds: Number.POSITIVE_INFINITY },
      { ttlSeconds: Number.NEGATIVE_INFINITY },
      { ttlSeconds: '1' },
      { ttlSeconds: null },
      'bad',
      [],
    ];

    for (const bad of invalidInputs) {
      expect(() => q.setGlobalConcurrency(1, bad as ConcurrencyOptions)).toThrow(
        /ttlSeconds|concurrency options/i
      );
      await expect(q.setGlobalConcurrencyAsync(1, bad as ConcurrencyOptions)).rejects.toThrow(
        /ttlSeconds|concurrency options/i
      );
      await expect(q.setGroupConcurrency('g1', 1, bad as ConcurrencyOptions)).rejects.toThrow(
        /ttlSeconds|concurrency options/i
      );
    }

    // Existing limits remain intact after rejected calls
    expect(await q.getGroupConcurrency('g1')).toBe(2);
    expect(await q.getGlobalConcurrency()).toBe(2);
  });

  test('lazy read expiring a concurrency TTL does not suppress timer wakeup and empty-queue expiry leaks zero WaiterManager state', async () => {
    const shard = new Shard();
    try {
      const waiterQueues = (shard as unknown as { waiterManager: { queues: Map<string, unknown> } })
        .waiterManager.queues;

      // 1. Empty queues must NOT allocate idle WaiterManager state on expiry
      shard.setConcurrency('empty-global', 1, undefined, 50);
      shard.setGroupConcurrency('empty-group', 'g1', 1, Date.now() + 50);
      await Bun.sleep(90);
      expect(shard.getConcurrency('empty-global')).toBeNull();
      expect(shard.getGroupConcurrency('empty-group', 'g1')).toBeNull();
      expect(waiterQueues.has('empty-global')).toBe(false);
      expect(waiterQueues.has('empty-group')).toBe(false);

      // 2. Global concurrency: lazy read expiring limit before timer still wakes parked waiter
      const qGlobal = 'lazy-global-wake';
      shard.getQueue(qGlobal).push(createJob(generateJobId(), qGlobal, { data: { n: 1 } }));
      shard.setConcurrency(qGlobal, 1, undefined, 80);
      const parkedGlobal = shard.waitForJob(qGlobal, 3_000);
      // Force lazy expiry before the 80ms timer fires
      expect(shard.getConcurrency(qGlobal, Date.now() + 1_000)).toBeNull();
      const tGlobal = performance.now();
      await parkedGlobal;
      expect(performance.now() - tGlobal).toBeLessThan(600);

      // 3. Group concurrency: lazy read expiring limit before timer still wakes parked waiter
      const qGroup = 'lazy-group-wake';
      shard
        .getQueue(qGroup)
        .push(createJob(generateJobId(), qGroup, { data: { n: 1 }, groupId: 'g1' }));
      shard.setGroupConcurrency(qGroup, 'g1', 1, Date.now() + 80);
      const parkedGroup = shard.waitForJob(qGroup, 3_000);
      // Force lazy expiry before the 80ms timer fires
      expect(shard.getGroupConcurrency(qGroup, 'g1', Date.now() + 1_000)).toBeNull();
      const tGroup = performance.now();
      await parkedGroup;
      expect(performance.now() - tGroup).toBeLessThan(600);
    } finally {
      shard.clear();
    }
  });
});

describe('v7 ConcurrencyOptions.ttlSeconds (TCP)', () => {
  test('setGroupConcurrency with ttlSeconds caps over TCP, wakes waiting worker on expiry, and resets/clears', async () => {
    const h = startTcp();
    const qName = `v7-group-ttl-tcp-${Bun.randomUUIDv7()}`;
    const q = tcpQueue<{ n: number }>(h, qName);

    await q.setGroupConcurrency('g1', 1, { ttlSeconds: 0.25 });
    expect(await q.getGroupConcurrency('g1')).toBe(1);

    await q.add('job', { n: 1 }, { group: { id: 'g1' } });
    await q.add('job', { n: 2 }, { group: { id: 'g1' } });

    const job1Started = Promise.withResolvers<void>();
    const releaseJob1 = Promise.withResolvers<void>();
    const job2Started = Promise.withResolvers<number>();

    const worker = new Worker<{ n: number }, number>(
      qName,
      async (job) => {
        if (job.data.n === 1) {
          job1Started.resolve();
          await releaseJob1.promise;
          return 1;
        }
        job2Started.resolve(performance.now());
        return 2;
      },
      {
        concurrency: 2,
        batchSize: 1,
        connection: tcpConn(h),
        embedded: false,
        group: { concurrency: 4 },
      }
    );
    h.workers.push(worker as Worker<unknown, unknown>);
    await worker.waitUntilReady();

    try {
      await job1Started.promise;
      const t0 = performance.now();

      const t2 = await Promise.race([
        job2Started.promise,
        Bun.sleep(2_500).then(() => {
          throw new Error('Grouped TCP job 2 stayed wedged after TTL expired');
        }),
      ]);

      expect(t2 - t0).toBeLessThan(1_500);
      expect(await q.getGroupConcurrency('g1')).toBeNull();
    } finally {
      releaseJob1.resolve();
    }
    await waitUntil(async () => (await q.getCompletedCount()) === 2, 2_000, 'TCP group jobs done');

    // Reset & permanent over TCP
    await q.setGroupConcurrency(99, 1, { ttlSeconds: 0.15 });
    await q.setGroupConcurrency(99, 2);
    await Bun.sleep(200);
    expect(await q.getGroupConcurrency(99)).toBe(2);
  });

  test('setGlobalConcurrencyAsync with ttlSeconds caps over TCP and wakes waiting pull on expiry', async () => {
    const h = startTcp();
    const qName = `v7-global-ttl-tcp-${Bun.randomUUIDv7()}`;
    const q = tcpQueue<{ n: number }>(h, qName);

    await q.setGlobalConcurrencyAsync(1, { ttlSeconds: 0.25 });
    expect(await q.getGlobalConcurrency()).toBe(1);

    await q.add('job', { n: 1 });
    await q.add('job', { n: 2 });

    const job1Started = Promise.withResolvers<void>();
    const releaseJob1 = Promise.withResolvers<void>();
    const job2Started = Promise.withResolvers<number>();

    const worker = new Worker<{ n: number }, number>(
      qName,
      async (job) => {
        if (job.data.n === 1) {
          job1Started.resolve();
          await releaseJob1.promise;
          return 1;
        }
        job2Started.resolve(performance.now());
        return 2;
      },
      {
        concurrency: 2,
        batchSize: 1,
        connection: tcpConn(h),
        embedded: false,
      }
    );
    h.workers.push(worker as Worker<unknown, unknown>);
    await worker.waitUntilReady();

    try {
      await job1Started.promise;
      const t0 = performance.now();
      expect(await q.isMaxed()).toBe(true);

      const t2 = await Promise.race([
        job2Started.promise,
        Bun.sleep(2_500).then(() => {
          throw new Error('Global TCP job 2 stayed wedged after TTL expired');
        }),
      ]);

      expect(t2 - t0).toBeLessThan(1_500);
      expect(await q.getGlobalConcurrency()).toBeNull();
      expect(await q.isMaxed()).toBe(false);
    } finally {
      releaseJob1.resolve();
    }
    await waitUntil(async () => (await q.getCompletedCount()) === 2, 2_000, 'TCP global jobs done');
  });

  test('TCP server handlers reject invalid ttlSeconds on raw SetGroupConcurrency and SetConcurrency commands', async () => {
    const h = startTcp();
    const qName = `v7-tcp-raw-val-${Bun.randomUUIDv7()}`;
    const q = tcpQueue(h, qName);
    await q.setGroupConcurrency('g1', 2);
    await q.setGlobalConcurrencyAsync(2);

    const client = new TcpClient({
      autoReconnect: false,
      commandTimeout: 5_000,
      host: '127.0.0.1',
      pingInterval: 0,
      port: h.port,
    });
    h.clients.push(client);
    await client.connect();

    for (const badTtl of [0, -1, null, '5']) {
      const groupResp = await client.send({
        cmd: 'SetGroupConcurrency',
        queue: qName,
        groupId: 'g1',
        concurrency: 1,
        ttlSeconds: badTtl,
      });
      expect(groupResp.ok).toBe(false);
      expect(String(groupResp.error)).toMatch(/ttlSeconds/i);

      const globalResp = await client.send({
        cmd: 'SetConcurrency',
        queue: qName,
        limit: 1,
        ttlSeconds: badTtl,
      });
      expect(globalResp.ok).toBe(false);
      expect(String(globalResp.error)).toMatch(/ttlSeconds/i);
    }

    expect(await q.getGroupConcurrency('g1')).toBe(2);
    expect(await q.getGlobalConcurrency()).toBe(2);
  });
});

describe('SQLite v40 persistence & v39 -> v40 migration', () => {
  test('restart preserves unexpired global and group concurrency TTLs and drops expired ones', async () => {
    const dir = tempDir('bunqueue-v40-ttl-restart-');
    const dataPath = join(dir, 'queue.db');
    const qLong = 'v40-ttl-long';
    const qShort = 'v40-ttl-short';

    const before = new QueueManager({ dataPath });
    extraManagers.push(before);
    before.setConcurrency(qLong, 2, { ttlSeconds: 1.2 });
    before.setConcurrency(qShort, 1, { ttlSeconds: 0.15 });
    await before.setGroupConcurrency(qLong, 'g-long', 2, { ttlSeconds: 1.2 });
    await before.setGroupConcurrency(qShort, 'g-short', 1, { ttlSeconds: 0.15 });
    before.shutdown();
    extraManagers.pop();

    // Sleep past short TTL (150ms) while comfortably within long TTL (1,200ms)
    await Bun.sleep(200);

    const after = new QueueManager({ dataPath });
    extraManagers.push(after);
    expect(after.getQueueLimitStatus(qShort).concurrencyLimit).toBeNull();
    expect(await after.getGroupConcurrency(qShort, 'g-short')).toBeNull();

    expect(after.getQueueLimitStatus(qLong).concurrencyLimit).toBe(2);
    expect(await after.getGroupConcurrency(qLong, 'g-long')).toBe(2);

    // Wait for long TTL to expire after restart
    await waitUntil(
      async () =>
        after.getQueueLimitStatus(qLong).concurrencyLimit === null &&
        (await after.getGroupConcurrency(qLong, 'g-long')) === null,
      3_000,
      'long concurrency TTL expiry after restart'
    );
    expect(after.getQueueLimitStatus(qLong).concurrencyLimit).toBeNull();
    expect(await after.getGroupConcurrency(qLong, 'g-long')).toBeNull();
  });

  test('upgrades a v39 SQLite database cleanly through v40 with all 3 additive columns', () => {
    expect(SCHEMA_VERSION).toBeGreaterThanOrEqual(40);

    const dir = tempDir('bunqueue-v39-to-v40-');
    const dataPath = join(dir, 'legacy-v39.db');

    // Create a genuine v39 schema without the 3 new v40 columns
    const legacy = new Database(dataPath, { create: true });
    legacy.run(PRAGMA_SETTINGS);
    legacy.run(SCHEMA);
    legacy.run(MIGRATION_TABLE);
    // Drop the 3 v40 columns if SCHEMA already included them (simulating a real v39 DB)
    for (const stmt of [
      'ALTER TABLE queue_state DROP COLUMN concurrency_expires_at',
      'ALTER TABLE group_state DROP COLUMN concurrency_expires_at',
      'ALTER TABLE jobs DROP COLUMN checkpoint_result',
    ]) {
      try {
        legacy.run(stmt);
      } catch {
        // Already absent before v40 implementation
      }
    }
    legacy.run('INSERT INTO migrations (version, applied_at) VALUES (39, 1000)');
    legacy.run(
      "INSERT INTO queue_state (name, paused, concurrency_limit) VALUES ('legacy-q', 0, 3)"
    );
    legacy.run(
      "INSERT INTO group_state (queue, group_id, concurrency_limit, paused) VALUES ('legacy-q', 'g1', 2, 0)"
    );
    legacy.close();

    // Opening SqliteStorage runs v39 -> v40 migration
    const storage = new SqliteStorage({ path: dataPath });
    try {
      const queues = storage.loadQueueState();
      const groups = storage.loadGroupState();
      expect(queues.find((r) => r.name === 'legacy-q')?.concurrencyLimit).toBe(3);
      expect(queues.find((r) => r.name === 'legacy-q')?.concurrencyExpiresAt).toBeNull();
      expect(groups.find((r) => r.groupId === 'g1')?.concurrencyLimit).toBe(2);
      expect(groups.find((r) => r.groupId === 'g1')?.concurrencyExpiresAt).toBeNull();
    } finally {
      storage.close();
    }

    const inspect = new Database(dataPath, { readonly: true });
    try {
      const version = inspect
        .query<{ version: number }, []>('SELECT MAX(version) AS version FROM migrations')
        .get()?.version;
      expect(version).toBe(SCHEMA_VERSION);

      const cols = (table: string) =>
        inspect
          .query<{ name: string }, []>(`PRAGMA table_info(${table})`)
          .all()
          .map((c) => c.name);

      expect(cols('queue_state')).toContain('concurrency_expires_at');
      expect(cols('group_state')).toContain('concurrency_expires_at');
      expect(cols('jobs')).toContain('checkpoint_result');
    } finally {
      inspect.close();
    }
  });
});
