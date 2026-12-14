/**
 * Regression suite for Level-2 profiling hotspots & in-memory hygiene anomalies:
 * 1. TemporalIndex O(1) removal on PULL and removeOrphanedCronJob (zero orphan buildup)
 * 2. Pooled TCP ACK/ACKB/FAIL O(1) detach of ended client ownership across sockets
 *    without touching concurrent newer deliveries
 * 3. Single-job ack() with a result commits insertResult + completeJob in ONE SQLite tx
 * 4. Single-job ack() and fail() skip unnecessary DELETE FROM flow_failures when no flow
 *    failures exist (while still clearing real flow_failures rows)
 * 5. SQLite PRAGMA wal_autocheckpoint=8000 & journal_size_limit=67108864 applied at startup
 * 6. SqliteTelemetryStore caches steady-state metric head (0 redundant readBucket/readNewest/
 *    trimBuckets on same-minute events) and remains exact across rollbacks, trims & clears
 */
import { afterEach, describe, expect, spyOn, test } from 'bun:test';
import type { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { EventType } from '../src/domain/types/queue';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { decodeMessagePack, encodeFramedMessagePack } from '../src/shared/msgpack';

interface TcpResp {
  ok: boolean;
  job?: { id: string } | null;
  jobs?: Array<{ id: string }>;
  token?: string | null;
  tokens?: string[];
  error?: string;
}

class RawTcpClient {
  private socket!: Awaited<ReturnType<typeof Bun.connect>>;
  private readonly parser = new FrameParser();
  private pending: Array<{ resolve: (r: TcpResp) => void; reject: (e: Error) => void }> = [];

  static async connect(port: number): Promise<RawTcpClient> {
    const client = new RawTcpClient();
    client.socket = await Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: {
        data: (_s, chunk) => {
          const frames = client.parser.addData(new Uint8Array(chunk));
          for (const frame of frames) {
            const waiter = client.pending.shift();
            if (waiter) waiter.resolve(decodeMessagePack<TcpResp>(frame));
          }
        },
        close: () => {
          while (client.pending.length > 0) {
            client.pending.shift()?.reject(new Error('closed'));
          }
        },
        error: (_s, err) => {
          while (client.pending.length > 0) client.pending.shift()?.reject(err);
        },
      },
    });
    return client;
  }

  send(cmd: Record<string, unknown>): Promise<TcpResp> {
    return new Promise((resolve, reject) => {
      this.pending.push({ resolve, reject });
      this.socket.write(encodeFramedMessagePack(cmd));
    });
  }

  close(): void {
    try {
      this.socket.end();
    } catch {
      // ignore
    }
  }
}

const dirs: string[] = [];
const managers: QueueManager[] = [];

function tempDb(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-prof-hotpath-'));
  dirs.push(dir);
  return join(dir, 'queue.db');
}

afterEach(() => {
  while (managers.length > 0) managers.pop()?.shutdown();
  while (dirs.length > 0) rmSync(dirs.pop()!, { recursive: true, force: true });
});

describe('Level-2 profiling hot-path & hygiene fixes', () => {
  test('1. PULL removes dequeued jobs from TemporalIndex immediately and retry restores them', async () => {
    const qm = new QueueManager();
    managers.push(qm);

    for (let i = 0; i < 20; i++) {
      await qm.push('temporal-pull-q', { data: { i }, maxAttempts: 2, backoff: 0 });
    }
    expect(qm.getMemoryStats().temporalIndexTotal).toBe(20);

    const first = await qm.pull('temporal-pull-q', 0);
    expect(first).not.toBeNull();
    expect(qm.getMemoryStats().temporalIndexTotal).toBe(19);

    const batch = await qm.pullBatch('temporal-pull-q', 19, 0);
    expect(batch).toHaveLength(19);
    expect(qm.getMemoryStats().temporalIndexTotal).toBe(0);

    // Failing a retryable job re-queues it and restores its TemporalIndex entry.
    await qm.fail(first!.id, 'retry');
    expect(qm.getMemoryStats().temporalIndexTotal).toBe(1);

    const repulled = await qm.pull('temporal-pull-q', 0);
    expect(repulled?.id).toBe(first!.id);
    expect(qm.getMemoryStats().temporalIndexTotal).toBe(0);
  });

  test('2. pooled TCP ACK, ACKB, and FAIL immediately detach ended client ownership across sockets', async () => {
    const qm = new QueueManager();
    managers.push(qm);
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const port = server.server.port;
    const pullSock = await RawTcpClient.connect(port);
    const settleSock = await RawTcpClient.connect(port);
    const retrySock = await RawTcpClient.connect(port);

    try {
      await qm.push('pooled-q', { data: { n: 1 } });
      const p1 = await pullSock.send({ cmd: 'PULL', queue: 'pooled-q', timeout: 0, owner: 'w1' });
      expect(p1.ok && p1.job).toBeTruthy();
      expect(qm.getMemoryStats().clientJobsTotal).toBe(1);

      // ACK on a different pooled socket detaches pullSock's ended ownership immediately.
      const a1 = await settleSock.send({
        cmd: 'ACK',
        id: p1.job!.id,
        token: p1.token ?? undefined,
        result: { ok: 1 },
      });
      expect(a1.ok).toBe(true);
      expect(qm.getMemoryStats().clientJobsTotal).toBe(0);

      // ACKB on a different pooled socket detaches all batch jobs immediately.
      await qm.pushBatch('pooled-q', [{ data: { n: 2 } }, { data: { n: 3 } }]);
      const pb = await pullSock.send({
        cmd: 'PULLB',
        queue: 'pooled-q',
        count: 2,
        owner: 'w1',
      });
      expect(pb.ok && pb.jobs?.length === 2).toBe(true);
      expect(qm.getMemoryStats().clientJobsTotal).toBe(2);

      const ab = await settleSock.send({
        cmd: 'ACKB',
        ids: pb.jobs!.map((j) => j.id),
        tokens: pb.tokens,
        results: [{ ok: 2 }, { ok: 3 }],
      });
      expect(ab.ok).toBe(true);
      expect(qm.getMemoryStats().clientJobsTotal).toBe(0);

      // FAIL on a different pooled socket detaches ended ownership immediately.
      await qm.push('pooled-q', { data: { n: 4 }, maxAttempts: 1 });
      const pf = await pullSock.send({ cmd: 'PULL', queue: 'pooled-q', timeout: 0, owner: 'w1' });
      expect(qm.getMemoryStats().clientJobsTotal).toBe(1);
      const fr = await settleSock.send({
        cmd: 'FAIL',
        id: pf.job!.id,
        token: pf.token ?? undefined,
        error: 'boom',
      });
      expect(fr.ok).toBe(true);
      expect(qm.getMemoryStats().clientJobsTotal).toBe(0);

      // Race safety: detaching an ended delivery never touches a live newer delivery.
      await qm.push('pooled-q', { data: { n: 5 }, maxAttempts: 2, backoff: 0 });
      const pr = await retrySock.send({ cmd: 'PULL', queue: 'pooled-q', timeout: 0, owner: 'w3' });
      expect(qm.getMemoryStats().clientJobsTotal).toBe(1);
      const qmAny = qm as unknown as { detachEndedClientJob?: (id: string) => void };
      expect(qmAny.detachEndedClientJob).toBeFunction();
      qmAny.detachEndedClientJob!(pr.job!.id);
      expect(qm.getMemoryStats().clientJobsTotal).toBe(1);
    } finally {
      pullSock.close();
      settleSock.close();
      retrySock.close();
      server.stop();
    }
  });

  test('3. single-job ack() with a result commits insertResult and completeJob inside one SQLite tx', async () => {
    const dbPath = tempDb();
    const qm = new QueueManager({ dataPath: dbPath });
    managers.push(qm);
    const storage = (qm as unknown as { storage: SqliteStorage }).storage;
    const db = (storage as unknown as { db: Database }).db;

    const job = await qm.push('single-ack-tx', { data: { v: 1 }, durable: true });
    const pulled = await qm.pull('single-ack-tx', 0);
    expect(pulled?.id).toBe(job.id);

    db.exec(`
      CREATE TEMP TABLE ack_tx_trace (step TEXT NOT NULL);
      CREATE TEMP TRIGGER ack_tx_result AFTER INSERT ON job_results
      BEGIN INSERT INTO temp.ack_tx_trace VALUES ('insertResult'); END;
      CREATE TEMP TRIGGER ack_tx_complete AFTER UPDATE ON jobs WHEN NEW.state = 'completed'
      BEGIN INSERT INTO temp.ack_tx_trace VALUES ('completeJob'); END;
    `);
    const batchedSpy = spyOn(storage, 'commitCompletionWrites');
    const storeResultSpy = spyOn(storage, 'storeResult');
    const markCompletedSpy = spyOn(storage, 'markCompleted');

    let batchedCalls = 0;
    let storeResultCalls = 0;
    let markCompletedCalls = 0;
    try {
      await qm.ack(job.id, { answer: 42 });
      batchedCalls = batchedSpy.mock.calls.length;
      storeResultCalls = storeResultSpy.mock.calls.length;
      markCompletedCalls = markCompletedSpy.mock.calls.length;
    } finally {
      batchedSpy.mockRestore();
      storeResultSpy.mockRestore();
      markCompletedSpy.mockRestore();
    }

    const steps = db
      .query<{ step: string }, []>('SELECT step FROM temp.ack_tx_trace')
      .all()
      .map((row) => row.step);
    expect(steps).toEqual(['insertResult', 'completeJob']);
    expect(batchedCalls).toBe(1);
    expect(storeResultCalls).toBe(0);
    expect(markCompletedCalls).toBe(0);
    expect(db.inTransaction).toBe(false);
    expect(storage.getJobStateRaw(job.id)).toBe('completed');
    expect(storage.getResult(job.id)).toEqual({ answer: 42 });
  });

  test('4. single-job ack() and fail() skip deleteFlowFailure when no flow failures exist', async () => {
    const qm = new QueueManager({ dataPath: tempDb() });
    managers.push(qm);
    const storage = (qm as unknown as { storage: SqliteStorage }).storage;
    const origDelete = storage.deleteFlowFailure.bind(storage);
    let deleteCalls = 0;
    storage.deleteFlowFailure = (...args) => {
      deleteCalls++;
      return origDelete(...args);
    };

    const j1 = await qm.push('plain-q', { data: { i: 1 }, durable: true });
    const p1 = await qm.pull('plain-q', 0);
    await qm.ack(p1!.id, { ok: true });

    const j2 = await qm.push('plain-q', { data: { i: 2 }, durable: true, maxAttempts: 1 });
    const p2 = await qm.pull('plain-q', 0);
    await qm.fail(p2!.id, 'fatal');

    expect(j1.id).not.toBe(j2.id);
    expect(deleteCalls).toBe(0);

    // When a parent DOES have a flow failure recorded, ack() still clears it in SQLite.
    const db = (storage as unknown as { db: Database }).db;
    const parent = await qm.push('plain-q', { data: { role: 'parent' }, durable: true });
    const child = await qm.push('plain-q-children', {
      data: { role: 'child' },
      durable: true,
      maxAttempts: 1,
      parentId: parent.id,
      continueParentOnFailure: true,
    });
    const pulledChild = await qm.pull('plain-q-children', 0);
    expect(pulledChild?.id).toBe(child.id);
    await qm.fail(pulledChild!.id, 'child-failed');
    const pulledParent = await qm.pull('plain-q', 0);
    expect(pulledParent?.id).toBe(parent.id);
    await qm.ack(pulledParent!.id, { recovered: true });
    expect(deleteCalls).toBeGreaterThanOrEqual(1);
    const remaining = db
      .query<{ count: number }, [string]>(
        'SELECT COUNT(*) AS count FROM flow_failures WHERE parent_id = ?'
      )
      .get(String(parent.id));
    expect(remaining?.count).toBe(0);
  });

  test('5. SQLite applies wal_autocheckpoint=8000 and journal_size_limit=67108864 at startup', () => {
    const storage = new SqliteStorage({ path: tempDb() });
    try {
      const db = (storage as unknown as { db: Database }).db;
      const walCp = db.query<{ wal_autocheckpoint: number }, []>('PRAGMA wal_autocheckpoint').get();
      const jLimit = db
        .query<{ journal_size_limit: number }, []>('PRAGMA journal_size_limit')
        .get();
      expect(walCp?.wal_autocheckpoint).toBe(8000);
      expect(jLimit?.journal_size_limit).toBe(67_108_864);
    } finally {
      storage.close();
    }
  });

  test('6. SqliteTelemetryStore caches steady-state metric head and stays exact across rollback and clear', () => {
    const storage = new SqliteStorage({ path: tempDb() });
    try {
      const internals = storage as unknown as {
        db: Database;
        telemetryStore: {
          statements: Record<
            string,
            { get: (...a: unknown[]) => unknown; run: (...a: unknown[]) => unknown }
          >;
        };
      };
      const stmts = internals.telemetryStore.statements;
      let readBucketCalls = 0;
      let readNewestCalls = 0;
      let trimBucketsCalls = 0;
      const origReadBucket = stmts.readBucket.get.bind(stmts.readBucket);
      const origReadNewest = stmts.readNewest.get.bind(stmts.readNewest);
      const origTrimBuckets = stmts.trimBuckets.run.bind(stmts.trimBuckets);
      stmts.readBucket.get = (...a: unknown[]) => {
        readBucketCalls++;
        return origReadBucket(...a);
      };
      stmts.readNewest.get = (...a: unknown[]) => {
        readNewestCalls++;
        return origReadNewest(...a);
      };
      stmts.trimBuckets.run = (...a: unknown[]) => {
        trimBucketsCalls++;
        return origTrimBuckets(...a);
      };

      const epoch = Math.floor(Date.now() / 60_000) * 60_000;
      for (let i = 0; i < 50; i++) {
        storage.recordQueueEvent(
          { eventType: EventType.Completed, queue: 'hot', jobId: `j-${i}`, timestamp: epoch + i },
          10,
          10
        );
      }

      // First event hydrates cache & trims; subsequent 49 same-minute events hit cache cleanly.
      expect(readBucketCalls).toBe(1);
      expect(readNewestCalls).toBe(1);
      expect(trimBucketsCalls).toBe(1);
      expect(storage.countQueueEvents('hot')).toBe(10);
      expect(storage.getQueueMetrics('hot', 'completed', 10)).toEqual({
        meta: { count: 50, prevTS: epoch + 49, prevCount: 50 },
        data: [50],
      });

      // Trigger rollback must NOT poison the metric cache.
      internals.db.run(`CREATE TRIGGER fail_j50
        BEFORE UPDATE ON queue_metrics_meta WHEN NEW.prev_ts = ${epoch + 50}
        BEGIN SELECT RAISE(ABORT, 'abort'); END`);
      expect(() =>
        storage.recordQueueEvent(
          { eventType: EventType.Completed, queue: 'hot', jobId: 'j-fail', timestamp: epoch + 50 },
          10,
          10
        )
      ).toThrow();
      storage.recordQueueEvent(
        { eventType: EventType.Completed, queue: 'hot', jobId: 'j-51', timestamp: epoch + 51 },
        10,
        10
      );
      expect(storage.getQueueMetrics('hot', 'completed', 10)).toEqual({
        meta: { count: 51, prevTS: epoch + 51, prevCount: 51 },
        data: [51],
      });

      // Clear invalidates cache cleanly.
      storage.clearQueueTelemetry('hot');
      storage.recordQueueEvent(
        { eventType: EventType.Completed, queue: 'hot', jobId: 'j-52', timestamp: epoch + 52 },
        10,
        10
      );
      expect(storage.getQueueMetrics('hot', 'completed', 10)).toEqual({
        meta: { count: 1, prevTS: epoch + 52, prevCount: 1 },
        data: [1],
      });
    } finally {
      storage.close();
    }
  });
});
