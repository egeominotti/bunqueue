/**
 * Issues #220 & #221: Core `processedBy` & `workerName` support
 *
 * Verifies:
 * - CompactJob zero-RAM invariant for unclaimed jobs (`processedBy === undefined`, not own prop)
 * - `validateWorkerName` and `normalizeWorkerName` validation and trimming
 * - Locked `pullWithLock` / `pullBatchWithLock` with explicit `workerName` & fallback resolution
 * - Anonymous vs named lockless `pull` / `pullBatch`
 * - PostgreSQL delivery parity (lockless pulls never leak `brokerId` as `processedBy`)
 * - Preservation across `ack` (completed) and `fail` (DLQ/failed), overwrite on retry
 * - SQLite persistence across `flushPersistence()` + shutdown + fresh `QueueManager` restart
 * - Aborted pre-delivery `requeueJob` restoration in memory and SQLite (first claim & retry)
 * - TCP `PULL`/`PULLB`, HTTP `GET /queues/:q/jobs`, `POST /queues/:q/jobs/pull-batch`,
 *   `GET /jobs/:id`, `GET /queues/:q/jobs/list`, `RegisterWorker` trim, and invalid `workerName` rejection
 * - `serializeJob` and `mapCloudCommandJob` projection
 */

import { afterAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { QueueManager } from '../src/application/queueManager';
import { pullJob, pullJobBatch, type PullContext } from '../src/application/operations/pull';
import { WorkerManager } from '../src/application/workerManager';
import { CompactJob, materializeJob } from '../src/domain/job/compactJob';
import { createCompactJob } from '../src/domain/job/create';
import { jobId } from '../src/domain/types/job';
import { normalizeWorkerName, validateWorkerName } from '../src/domain/types/worker';
import { mapCloudCommandJob } from '../src/infrastructure/cloud/commands/jobMapper';
import { SCHEMA_VERSION } from '../src/infrastructure/persistence/schema';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { handleCommand } from '../src/infrastructure/server/handler';
import { createHttpServer } from '../src/infrastructure/server/http';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { decodeMessagePack, encodeFramedMessagePack } from '../src/shared/msgpack';
import { serializeJob } from '../src/shared/serialization';

interface JobPayload {
  id: string;
  processedBy?: string;
  state?: string;
  timeline?: Array<{ state: string; timestamp: number; worker?: string }>;
}

interface TransportResponse {
  ok: boolean;
  job?: JobPayload | null;
  jobs?: JobPayload[];
  tokens?: string[];
  token?: string | null;
  error?: string;
}

class TcpTestClient {
  private socket!: Awaited<ReturnType<typeof Bun.connect>>;
  private readonly parser = new FrameParser();
  private pending: Array<{
    resolve: (res: TransportResponse) => void;
    reject: (err: Error) => void;
  }> = [];

  private constructor() {}

  static async connect(port: number): Promise<TcpTestClient> {
    const client = new TcpTestClient();
    client.socket = await Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: {
        data(_socket, chunk) {
          for (const frame of client.parser.addData(chunk)) {
            const waiter = client.pending.shift();
            if (waiter) waiter.resolve(decodeMessagePack<TransportResponse>(frame));
          }
        },
        error(_socket, err) {
          while (client.pending.length > 0) client.pending.shift()!.reject(err);
        },
        close() {
          const err = new Error('TCP socket closed before response');
          while (client.pending.length > 0) client.pending.shift()!.reject(err);
        },
      },
    });
    return client;
  }

  send(command: Record<string, unknown>): Promise<TransportResponse> {
    return new Promise((resolve, reject) => {
      this.pending.push({ resolve, reject });
      this.socket.write(encodeFramedMessagePack(command));
    });
  }

  close(): void {
    this.socket.end();
  }
}

describe('Issues #220 & #221: Core processedBy & workerName', () => {
  const tempDirs: string[] = [];

  afterAll(() => {
    for (const dir of tempDirs) {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('CompactJob zero-RAM invariant: unclaimed job omits processedBy own property and projections', async () => {
    expect(SCHEMA_VERSION).toBeGreaterThanOrEqual(37);

    const compact = createCompactJob(jobId('compact-unclaimed'), 'q-zero', { data: { n: 1 } });
    expect(compact instanceof CompactJob).toBe(true);
    expect(compact.processedBy).toBeUndefined();
    expect(Object.hasOwn(compact, 'processedBy')).toBe(false);
    expect('processedBy' in compact).toBe(false);
    expect(Object.hasOwn(materializeJob(compact), 'processedBy')).toBe(false);
    expect(Object.hasOwn(serializeJob(compact), 'processedBy')).toBe(false);
    expect(Object.hasOwn(mapCloudCommandJob(compact), 'processedBy')).toBe(false);

    const qm = new QueueManager({});
    try {
      const pushed = await qm.push('q-zero', { data: { n: 2 } });
      expect(pushed.processedBy).toBeUndefined();
      expect(Object.hasOwn(pushed, 'processedBy')).toBe(false);
    } finally {
      qm.shutdown();
    }
  });

  test('validateWorkerName and normalizeWorkerName enforce bounds and trimming', () => {
    expect(validateWorkerName(undefined)).toBeNull();
    expect(validateWorkerName('email-worker-1')).toBeNull();
    expect(validateWorkerName('  padded-worker  ')).toBeNull();
    expect(validateWorkerName('a'.repeat(256))).toBeNull();

    expect(validateWorkerName('')).toBe('workerName must be a non-empty string (max 256 chars)');
    expect(validateWorkerName('   ')).toBe('workerName must be a non-empty string (max 256 chars)');
    expect(validateWorkerName('a'.repeat(257))).toBe(
      'workerName must be a non-empty string (max 256 chars)'
    );
    expect(validateWorkerName('bad\0name')).toBe(
      'workerName must be a non-empty string (max 256 chars)'
    );
    expect(validateWorkerName(42, 'name')).toBe('name must be a non-empty string (max 256 chars)');
    expect(validateWorkerName(null)).toBe('workerName must be a non-empty string (max 256 chars)');

    expect(normalizeWorkerName(undefined)).toBeUndefined();
    expect(normalizeWorkerName('   ')).toBeUndefined();
    expect(normalizeWorkerName('  worker-a  ')).toBe('worker-a');
  });

  test('locked pullWithLock and pullBatchWithLock stamp explicit workerName, preserve on ack/fail, and overwrite on retry', async () => {
    const qm = new QueueManager({});
    try {
      const queue = 'q-locked-explicit';
      const jComplete = await qm.push(queue, { data: { kind: 'complete' } });
      const jRetry = await qm.push(queue, {
        data: { kind: 'retry' },
        maxAttempts: 2,
        backoff: 0,
      });
      const jBatch1 = await qm.push(queue, { data: { kind: 'batch-1' } });
      const jBatch2 = await qm.push(queue, { data: { kind: 'batch-2' } });

      // 1) Explicit workerName (trimmed) on pullWithLock -> preserved across ack
      const first = await qm.pullWithLock(
        queue,
        'owner-1',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        '  mailer-1  '
      );
      expect(first.job?.id).toBe(jComplete.id);
      expect(first.job?.processedBy).toBe('mailer-1');
      expect(first.job?.timeline.at(-1)?.worker).toBe('mailer-1');
      expect(serializeJob(first.job!).processedBy).toBe('mailer-1');
      expect(mapCloudCommandJob(first.job!).processedBy).toBe('mailer-1');

      await qm.ack(jComplete.id, { ok: true }, first.token ?? undefined);
      const completed = await qm.getJob(jComplete.id);
      expect(completed?.processedBy).toBe('mailer-1');

      // 2) First worker claims and fails (retries), second worker claims and exhausts to DLQ
      const attempt1 = await qm.pullWithLock(
        queue,
        'owner-a',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'worker-alpha'
      );
      expect(attempt1.job?.id).toBe(jRetry.id);
      expect(attempt1.job?.processedBy).toBe('worker-alpha');
      await qm.fail(jRetry.id, 'transient', attempt1.token ?? undefined);

      const attempt2 = await qm.pullWithLock(
        queue,
        'owner-b',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'worker-beta'
      );
      expect(attempt2.job?.id).toBe(jRetry.id);
      expect(attempt2.job?.processedBy).toBe('worker-beta');
      await qm.fail(jRetry.id, 'terminal', attempt2.token ?? undefined);

      const failed = await qm.getJob(jRetry.id);
      expect(failed?.processedBy).toBe('worker-beta');

      // 3) Batch locked pull stamps every job in batch
      const batch = await qm.pullBatchWithLock(
        queue,
        2,
        'owner-batch',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'batch-worker-9'
      );
      expect(batch.jobs.map((j) => j.id)).toEqual([jBatch1.id, jBatch2.id]);
      for (const job of batch.jobs) {
        expect(job.processedBy).toBe('batch-worker-9');
        expect(job.timeline.at(-1)?.worker).toBe('batch-worker-9');
      }
    } finally {
      qm.shutdown();
    }
  });

  test('locked pull fallback resolves registered workerManager name first, else owner', async () => {
    const qm = new QueueManager({});
    try {
      const queue = 'q-fallback';
      const ctx: HandlerContext = {
        queueManager: qm,
        authTokens: new Set(),
        authenticated: true,
        clientId: 'client-1',
      };
      // RegisterWorker trims whitespace around name
      const reg = await handleCommand(
        {
          cmd: 'RegisterWorker',
          name: '  billing-worker  ',
          queues: [queue],
          workerId: 'wk-registered-1',
        },
        ctx
      );
      expect(reg.ok).toBe(true);
      expect((reg as { data?: { name?: string } }).data?.name).toBe('billing-worker');

      const j1 = await qm.push(queue, { data: { n: 1 } });
      const j2 = await qm.push(queue, { data: { n: 2 } });
      const j3 = await qm.push(queue, { data: { n: 3 } });

      // Registered owner without workerName -> resolves workerManager name
      const pulled1 = await qm.pullWithLock(queue, 'wk-registered-1', 0, 30_000);
      expect(pulled1.job?.id).toBe(j1.id);
      expect(pulled1.job?.processedBy).toBe('billing-worker');

      // Unregistered owner without workerName -> falls back to owner
      const pulled2 = await qm.pullWithLock(queue, 'unregistered-owner-42', 0, 30_000);
      expect(pulled2.job?.id).toBe(j2.id);
      expect(pulled2.job?.processedBy).toBe('unregistered-owner-42');

      // Batch locked pull with registered owner -> resolves workerManager name
      const pulled3 = await qm.pullBatchWithLock(queue, 1, 'wk-registered-1', 0, 30_000);
      expect(pulled3.jobs[0]?.id).toBe(j3.id);
      expect(pulled3.jobs[0]?.processedBy).toBe('billing-worker');
    } finally {
      qm.shutdown();
    }
  });

  test('lockless pull and pullBatch keep anonymous jobs undefined and stamp explicit workerName', async () => {
    const qm = new QueueManager({});
    try {
      const queue = 'q-lockless';
      const j1 = await qm.push(queue, { data: { n: 1 } });
      const j2 = await qm.push(queue, { data: { n: 2 } });
      const j3 = await qm.push(queue, { data: { n: 3 } });
      const j4 = await qm.push(queue, { data: { n: 4 } });

      const anon1 = await qm.pull(queue, 0);
      expect(anon1?.id).toBe(j1.id);
      expect(anon1?.processedBy).toBeUndefined();
      expect(Object.hasOwn(anon1!, 'processedBy')).toBe(false);
      expect(anon1?.timeline.at(-1)?.worker).toBeUndefined();

      const named1 = await qm.pull(queue, 0, undefined, undefined, undefined, 'lockless-named-1');
      expect(named1?.id).toBe(j2.id);
      expect(named1?.processedBy).toBe('lockless-named-1');
      expect(named1?.timeline.at(-1)?.worker).toBe('lockless-named-1');

      const anonBatch = await qm.pullBatch(queue, 1, 0);
      expect(anonBatch[0]?.id).toBe(j3.id);
      expect(anonBatch[0]?.processedBy).toBeUndefined();
      expect(Object.hasOwn(anonBatch[0], 'processedBy')).toBe(false);

      const namedBatch = await qm.pullBatch(
        queue,
        1,
        0,
        undefined,
        undefined,
        undefined,
        'lockless-batch-2'
      );
      expect(namedBatch[0]?.id).toBe(j4.id);
      expect(namedBatch[0]?.processedBy).toBe('lockless-batch-2');
    } finally {
      qm.shutdown();
    }
  });

  test('PostgreSQL delivery parity: lockless pulls never leak brokerId as processedBy', async () => {
    const recorded: Array<{ owner: string; processedBy: string | undefined }> = [];
    const workerManager = new WorkerManager();
    workerManager.register('pg-registered-worker', ['q-pg'], 2, { workerId: 'pg-wk-1' });
    const manager = Object.create(PostgresQueueManager.prototype) as PostgresQueueManager;
    Object.assign(manager, {
      workerManager,
      postgresReady: Promise.resolve(),
      flushPostgresWrites: async () => undefined,
      runPostgresOperation: async <T>(op: () => Promise<T>) => await op(),
      applyPostgresClaim: () => undefined,
      postgresStore: {
        config: { brokerId: 'internal-broker-99', pollIntervalMs: 5 },
        claim: async (
          _queue: string,
          _count: number,
          owner: string,
          _leaseDurationMs?: number,
          _groupOptions?: unknown,
          _pullFilter?: unknown,
          processedBy?: string
        ) => {
          recorded.push({ owner, processedBy });
          return [];
        },
        waitForWork: async () => undefined,
      },
    });

    try {
      await manager.pull('q-pg', 0);
      await manager.pullBatch('q-pg', 2, 0);
      await manager.pull('q-pg', 0, undefined, undefined, undefined, '  pg-lockless-name  ');
      await manager.pullBatch('q-pg', 2, 0, undefined, undefined, undefined, 'pg-batch-lockless');
      await manager.pullWithLock('q-pg', 'pg-wk-1', 0, 30_000);
      await manager.pullWithLock('q-pg', 'pg-unregistered', 0, 30_000);
      await manager.pullBatchWithLock(
        'q-pg',
        2,
        'pg-wk-1',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'pg-explicit-override'
      );
      await manager.pullWithLock('q-pg', 1 as unknown as string, 0, 30_000);

      expect(recorded).toEqual([
        { owner: 'internal-broker-99', processedBy: undefined },
        { owner: 'internal-broker-99', processedBy: undefined },
        { owner: 'internal-broker-99', processedBy: 'pg-lockless-name' },
        { owner: 'internal-broker-99', processedBy: 'pg-batch-lockless' },
        { owner: 'pg-wk-1', processedBy: 'pg-registered-worker' },
        { owner: 'pg-unregistered', processedBy: 'pg-unregistered' },
        { owner: 'pg-wk-1', processedBy: 'pg-explicit-override' },
        { owner: 1 as unknown as string, processedBy: undefined },
      ]);
    } finally {
      workerManager.stop();
    }
  });

  test('SQLite persistence preserves processedBy across restart for active, completed, failed/DLQ, retried, and batch jobs', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-issue-220-sqlite-'));
    tempDirs.push(dir);
    const dbPath = join(dir, 'queue.db');
    const queue = 'q-persist';

    let activeJobId: ReturnType<typeof jobId>;
    let completedJobId: ReturnType<typeof jobId>;
    let failedJobId: ReturnType<typeof jobId>;
    let retriedJobId: ReturnType<typeof jobId>;
    let batchJobId: ReturnType<typeof jobId>;

    const qm1 = new QueueManager({ dataPath: dbPath });
    try {
      const pullWithName = (owner: string, workerName: string) =>
        qm1.pullWithLock(queue, owner, 0, 30_000, undefined, undefined, undefined, workerName);

      // Push all jobs (exercises both buffered and already-flushed SQLite updates)
      const jActive = await qm1.push(queue, {
        data: { kind: 'active' },
        maxAttempts: 3,
        backoff: 0,
      });
      const jCompleted = await qm1.push(queue, { data: { kind: 'completed' } });
      const jFailed = await qm1.push(queue, { data: { kind: 'failed' }, maxAttempts: 1 });
      const jRetried = await qm1.push(queue, {
        data: { kind: 'retried' },
        maxAttempts: 2,
        backoff: 0,
      });
      const jBatch = await qm1.push(queue, { data: { kind: 'batch' } });

      activeJobId = jActive.id;
      completedJobId = jCompleted.id;
      failedJobId = jFailed.id;
      retriedJobId = jRetried.id;
      batchJobId = jBatch.id;

      // Leave jActive active on disk
      const pActive = await pullWithName('o-active', 'worker-active');
      expect(pActive.job?.id).toBe(activeJobId);
      expect(pActive.job?.processedBy).toBe('worker-active');

      // Complete jCompleted
      const pComp = await pullWithName('o-comp', 'worker-completed');
      expect(pComp.job?.id).toBe(completedJobId);
      await qm1.ack(completedJobId, { done: true }, pComp.token ?? undefined);

      // Fail jFailed to DLQ
      const pFail = await pullWithName('o-fail', 'worker-failed');
      expect(pFail.job?.id).toBe(failedJobId);
      await qm1.fail(failedJobId, 'fatal error', pFail.token ?? undefined);

      // Fail jRetried on worker-first, flush to SQLite, then re-claim on worker-second (UPDATE path)
      const pRetry1 = await pullWithName('o-r1', 'worker-first');
      expect(pRetry1.job?.id).toBe(retriedJobId);
      await qm1.fail(retriedJobId, 'retry me', pRetry1.token ?? undefined);

      qm1.flushPersistence();

      // jRetried has earlier createdAt than jBatch and backoff=0, so it is pulled next
      const pRetry2 = await pullWithName('o-r2', 'worker-second');
      expect(pRetry2.job?.id).toBe(retriedJobId);
      expect(pRetry2.job?.processedBy).toBe('worker-second');
      await qm1.ack(retriedJobId, { retried: true }, pRetry2.token ?? undefined);

      // jBatch is already persisted in SQLite; pullBatchWithLock exercises markActiveBatch UPDATE
      const pBatch = await qm1.pullBatchWithLock(
        queue,
        1,
        'o-batch',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'worker-batch'
      );
      expect(pBatch.jobs[0]?.id).toBe(batchJobId);
      await qm1.ack(batchJobId, { batched: true }, pBatch.tokens[0]);

      qm1.flushPersistence();
    } finally {
      qm1.shutdown();
    }

    // Verify raw persisted SQLite rows while jActive is still in 'active' state on disk
    const storageCheck = new SqliteStorage({ path: dbPath });
    try {
      expect(storageCheck.getJob(activeJobId)?.processedBy).toBe('worker-active');
      expect(storageCheck.getJob(completedJobId)?.processedBy).toBe('worker-completed');
      expect(storageCheck.getJob(retriedJobId)?.processedBy).toBe('worker-second');
      expect(storageCheck.getJob(batchJobId)?.processedBy).toBe('worker-batch');
    } finally {
      storageCheck.close();
    }

    // Restart fresh QueueManager from the same SQLite DB
    const qm2 = new QueueManager({ dataPath: dbPath });
    try {
      expect((await qm2.getJob(activeJobId))?.processedBy).toBe('worker-active');
      expect((await qm2.getJob(completedJobId))?.processedBy).toBe('worker-completed');
      expect((await qm2.getJob(failedJobId))?.processedBy).toBe('worker-failed');
      expect((await qm2.getJob(retriedJobId))?.processedBy).toBe('worker-second');
      expect((await qm2.getJob(batchJobId))?.processedBy).toBe('worker-batch');
    } finally {
      qm2.shutdown();
    }
  });

  test('aborted pre-delivery requeueJob restores previous processedBy in memory and SQLite', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-issue-220-requeue-'));
    tempDirs.push(dir);
    const dbPath = join(dir, 'queue.db');
    const qm = new QueueManager({ dataPath: dbPath });
    try {
      const queue = 'q-requeue';
      const jFirst = await qm.push(queue, { data: { kind: 'first' } });
      qm.flushPersistence();

      // Trigger post-markActive handoff failure via throwing broadcast on a single pull
      const baseCtx = (
        qm as unknown as { contextFactory: { getPullContext: () => PullContext } }
      ).contextFactory.getPullContext();
      const throwingCtx: PullContext = {
        ...baseCtx,
        broadcast: () => {
          throw new Error('simulated broadcast failure');
        },
      };

      const aborted1 = await pullJob(
        queue,
        0,
        throwingCtx,
        undefined,
        undefined,
        undefined,
        'ghost-worker'
      );
      expect(aborted1).toBeNull();

      // Job is back in queue without processedBy in memory OR in SQLite
      const restored1 = await qm.getJob(jFirst.id);
      expect(restored1?.processedBy).toBeUndefined();
      expect(Object.hasOwn(restored1!, 'processedBy')).toBe(false);
      qm.flushPersistence();
      const storage = (qm as unknown as { storage: SqliteStorage }).storage;
      expect(storage.getJob(jFirst.id)?.processedBy).toBeUndefined();

      // Drain jFirst out of the way
      const drained = await qm.pull(queue, 0);
      expect(drained?.id).toBe(jFirst.id);

      // Claim retryable job with worker-1, fail to retry, then abort attempt 2 by worker-2
      const jRetry = await qm.push(queue, { data: { kind: 'retry' }, maxAttempts: 3, backoff: 0 });
      const claimed1 = await qm.pullWithLock(
        queue,
        'owner-1',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'worker-1'
      );
      expect(claimed1.job?.id).toBe(jRetry.id);
      expect(claimed1.job?.processedBy).toBe('worker-1');
      await qm.fail(jRetry.id, 'retryable', claimed1.token ?? undefined);
      qm.flushPersistence();

      // Batch pull with throwing broadcast simulates failed handoff on attempt 2 by worker-2
      const throwingBatchCtx: PullContext = {
        ...baseCtx,
        broadcastBatch: () => {
          throw new Error('simulated batch broadcast failure');
        },
      };
      const aborted2 = await pullJobBatch(queue, 1, 0, throwingBatchCtx, {
        processedBy: 'worker-2',
      });
      expect(aborted2).toEqual([]);

      // Must restore previous processedBy ('worker-1') in memory AND SQLite
      const restored2 = await qm.getJob(jRetry.id);
      expect(restored2?.processedBy).toBe('worker-1');
      qm.flushPersistence();
      expect(storage.getJob(jRetry.id)?.processedBy).toBe('worker-1');
    } finally {
      qm.shutdown();
    }
  });

  test('TCP PULL/PULLB and HTTP pull/pull-batch/get/list propagate processedBy and reject invalid workerName', async () => {
    const qm = new QueueManager({});
    const httpServer = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const tcpServer = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const baseUrl = `http://127.0.0.1:${httpServer.server.port}`;
    const tcpClient = await TcpTestClient.connect(tcpServer.server.port);

    try {
      const queue = 'q-transport';
      const jTcp1 = await qm.push(queue, { data: { via: 'tcp-1' } });
      const jTcp2 = await qm.push(queue, { data: { via: 'tcp-2' } });
      const jHttp1 = await qm.push(queue, { data: { via: 'http-1' } });
      const jHttp2 = await qm.push(queue, { data: { via: 'http-2' } });

      // TCP PULL with workerName (trimmed)
      const tcpPull = await tcpClient.send({
        cmd: 'PULL',
        queue,
        owner: 'tcp-owner-1',
        workerName: '  tcp-worker-1  ',
      });
      expect(tcpPull.ok).toBe(true);
      expect(tcpPull.job?.id).toBe(jTcp1.id);
      expect(tcpPull.job?.processedBy).toBe('tcp-worker-1');

      // TCP PULLB with workerName
      const tcpPullB = await tcpClient.send({
        cmd: 'PULLB',
        queue,
        count: 1,
        owner: 'tcp-owner-2',
        workerName: 'tcp-batch-worker',
      });
      expect(tcpPullB.ok).toBe(true);
      expect(tcpPullB.jobs?.[0]?.id).toBe(jTcp2.id);
      expect(tcpPullB.jobs?.[0]?.processedBy).toBe('tcp-batch-worker');

      // HTTP GET /queues/:q/jobs?workerName=...
      const httpPull = (await fetch(
        `${baseUrl}/queues/${queue}/jobs?workerName=${encodeURIComponent('http-worker-1')}`
      ).then((r) => r.json())) as TransportResponse;
      expect(httpPull.ok).toBe(true);
      expect(httpPull.job?.id).toBe(jHttp1.id);
      expect(httpPull.job?.processedBy).toBe('http-worker-1');

      // HTTP POST /queues/:q/jobs/pull-batch
      const httpPullBatch = (await fetch(`${baseUrl}/queues/${queue}/jobs/pull-batch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ count: 1, owner: 'http-owner-2', workerName: 'http-batch-worker' }),
      }).then((r) => r.json())) as TransportResponse;
      expect(httpPullBatch.ok).toBe(true);
      expect(httpPullBatch.jobs?.[0]?.id).toBe(jHttp2.id);
      expect(httpPullBatch.jobs?.[0]?.processedBy).toBe('http-batch-worker');

      // HTTP GET /jobs/:id
      const httpGet = (await fetch(`${baseUrl}/jobs/${jHttp1.id}`).then((r) =>
        r.json()
      )) as TransportResponse;
      expect(httpGet.ok).toBe(true);
      expect(httpGet.job?.processedBy).toBe('http-worker-1');

      // HTTP GET /queues/:q/jobs/list
      const httpList = (await fetch(`${baseUrl}/queues/${queue}/jobs/list`).then((r) =>
        r.json()
      )) as TransportResponse;
      expect(httpList.ok).toBe(true);
      const byId = new Map((httpList.jobs ?? []).map((j) => [j.id, j.processedBy]));
      expect(byId.get(jTcp1.id)).toBe('tcp-worker-1');
      expect(byId.get(jTcp2.id)).toBe('tcp-batch-worker');
      expect(byId.get(jHttp1.id)).toBe('http-worker-1');
      expect(byId.get(jHttp2.id)).toBe('http-batch-worker');

      // Invalid workerName rejection over TCP PULL & PULLB
      const invalidNames: unknown[] = ['', '   ', 'x'.repeat(257), 'bad\0name', 123];
      for (const bad of invalidNames) {
        const errPull = await tcpClient.send({ cmd: 'PULL', queue, workerName: bad });
        expect(errPull.ok).toBe(false);
        expect(errPull.error).toBe('workerName must be a non-empty string (max 256 chars)');

        const errPullB = await tcpClient.send({
          cmd: 'PULLB',
          queue,
          count: 1,
          workerName: bad,
        });
        expect(errPullB.ok).toBe(false);
        expect(errPullB.error).toBe('workerName must be a non-empty string (max 256 chars)');
      }

      // Invalid workerName rejection over HTTP GET /queues/:q/jobs & POST /queues/:q/jobs/pull-batch
      for (const badStr of ['', '   ', 'x'.repeat(257), 'bad\0name']) {
        const errHttpGet = (await fetch(
          `${baseUrl}/queues/${queue}/jobs?workerName=${encodeURIComponent(badStr)}`
        ).then((r) => r.json())) as TransportResponse;
        expect(errHttpGet.ok).toBe(false);
        expect(errHttpGet.error).toBe('workerName must be a non-empty string (max 256 chars)');
      }

      for (const bad of invalidNames) {
        const errHttpBatch = (await fetch(`${baseUrl}/queues/${queue}/jobs/pull-batch`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ count: 1, workerName: bad }),
        }).then((r) => r.json())) as TransportResponse;
        expect(errHttpBatch.ok).toBe(false);
        expect(errHttpBatch.error).toBe('workerName must be a non-empty string (max 256 chars)');
      }
    } finally {
      tcpClient.close();
      tcpServer.stop();
      httpServer.stop();
      qm.shutdown();
    }
  });

  test('non-string or blank wire owner on PULL/PULLB never crashes normalizeWorkerName and omits processedBy', async () => {
    expect(normalizeWorkerName(1 as unknown as string)).toBeUndefined();
    expect(normalizeWorkerName(null as unknown as string)).toBeUndefined();

    const qm = new QueueManager({});
    const tcpServer = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const tcpClient = await TcpTestClient.connect(tcpServer.server.port);

    try {
      const queue = 'q-nonstring-owner';
      const j1 = await qm.push(queue, { data: { n: 1 } });
      const j2 = await qm.push(queue, { data: { n: 2 } });
      const j3 = await qm.push(queue, { data: { n: 3 } });

      const pullNumericOwner = await tcpClient.send({ cmd: 'PULL', queue, owner: 1 });
      expect(pullNumericOwner.ok).toBe(true);
      expect(pullNumericOwner.job?.id).toBe(j1.id);
      expect(pullNumericOwner.token).toBeTruthy();
      expect(pullNumericOwner.job?.processedBy).toBeUndefined();
      expect(Object.hasOwn(pullNumericOwner.job!, 'processedBy')).toBe(false);

      const pullBatchNumericOwner = await tcpClient.send({
        cmd: 'PULLB',
        queue,
        count: 1,
        owner: 2,
      });
      expect(pullBatchNumericOwner.ok).toBe(true);
      expect(pullBatchNumericOwner.jobs?.[0]?.id).toBe(j2.id);
      expect(pullBatchNumericOwner.tokens?.[0]).toBeTruthy();
      expect(pullBatchNumericOwner.jobs?.[0]?.processedBy).toBeUndefined();

      const pullBlankOwner = await tcpClient.send({ cmd: 'PULL', queue, owner: '   ' });
      expect(pullBlankOwner.ok).toBe(true);
      expect(pullBlankOwner.job?.id).toBe(j3.id);
      expect(pullBlankOwner.token).toBeTruthy();
      expect(pullBlankOwner.job?.processedBy).toBeUndefined();
    } finally {
      tcpClient.close();
      tcpServer.stop();
      qm.shutdown();
    }
  });

  test('RegisterWorker rejects NUL bytes and validates trimmed 256-char length', async () => {
    const qm = new QueueManager({});
    try {
      const ctx: HandlerContext = {
        queueManager: qm,
        authTokens: new Set(),
        authenticated: true,
        clientId: 'client-reg-val',
      };
      const nulRes = await handleCommand(
        { cmd: 'RegisterWorker', name: 'bad\0name', queues: ['q-reg'] },
        ctx
      );
      expect(nulRes.ok).toBe(false);
      expect((nulRes as { error?: string }).error).toBe(
        'Worker name must be a non-empty string (max 256 chars)'
      );

      const padded256 = `  ${'a'.repeat(256)}  `;
      const okRes = await handleCommand(
        { cmd: 'RegisterWorker', name: padded256, queues: ['q-reg'], workerId: 'wk-256' },
        ctx
      );
      expect(okRes.ok).toBe(true);
      expect((okRes as { data?: { name?: string } }).data?.name).toBe('a'.repeat(256));

      const over256 = `  ${'a'.repeat(257)}  `;
      const overRes = await handleCommand(
        { cmd: 'RegisterWorker', name: over256, queues: ['q-reg'] },
        ctx
      );
      expect(overRes.ok).toBe(false);
      expect((overRes as { error?: string }).error).toBe(
        'Worker name must be a non-empty string (max 256 chars)'
      );
    } finally {
      qm.shutdown();
    }
  });

  test('anonymous lockless re-claim clears stale processedBy in memory and persisted SQLite', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-issue-220-anon-clear-'));
    tempDirs.push(dir);
    const dbPath = join(dir, 'queue.db');
    const queue = 'q-anon-clear';

    let singleId: ReturnType<typeof jobId>;
    let batchId: ReturnType<typeof jobId>;

    const qm1 = new QueueManager({ dataPath: dbPath });
    try {
      const jSingle = await qm1.push(queue, {
        data: { kind: 'single' },
        maxAttempts: 3,
        backoff: 0,
      });
      const jBatch = await qm1.push(queue, {
        data: { kind: 'batch' },
        maxAttempts: 3,
        backoff: 0,
      });
      singleId = jSingle.id;
      batchId = jBatch.id;

      const c1 = await qm1.pullWithLock(
        queue,
        'owner-1',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'worker-alpha'
      );
      expect(c1.job?.id).toBe(singleId);
      expect(c1.job?.processedBy).toBe('worker-alpha');

      const c2 = await qm1.pullWithLock(
        queue,
        'owner-2',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'worker-beta'
      );
      expect(c2.job?.id).toBe(batchId);
      expect(c2.job?.processedBy).toBe('worker-beta');
      await qm1.fail(singleId, 'retry-1', c1.token ?? undefined);
      await qm1.fail(batchId, 'retry-2', c2.token ?? undefined);
      qm1.flushPersistence();

      // Attempt 2: anonymous lockless pull & pullBatch must clear stale processedBy
      const anonSingle = await qm1.pull(queue, 0);
      expect(anonSingle?.id).toBe(singleId);
      expect(anonSingle?.processedBy).toBeUndefined();
      expect(Object.hasOwn(anonSingle!, 'processedBy')).toBe(false);

      const anonBatch = await qm1.pullBatch(queue, 1, 0);
      expect(anonBatch[0]?.id).toBe(batchId);
      expect(anonBatch[0]?.processedBy).toBeUndefined();
      expect(Object.hasOwn(anonBatch[0], 'processedBy')).toBe(false);
      await qm1.ack(batchId, { ok: true });
      qm1.flushPersistence();
    } finally {
      qm1.shutdown();
    }

    const qm2 = new QueueManager({ dataPath: dbPath });
    try {
      expect((await qm2.getJob(singleId))?.processedBy).toBeUndefined();
      expect((await qm2.getJob(batchId))?.processedBy).toBeUndefined();
    } finally {
      qm2.shutdown();
    }
  });
});
