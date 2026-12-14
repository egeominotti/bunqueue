/**
 * Issues #221 (WorkerOptions.name) & #220 (job.processedBy)
 *
 * Canonical TypeScript client coverage:
 * - Validation of WorkerOptions.name, BunqueueOptions.workerName, and SandboxedWorkerOptions.name
 * - Zero breaking change: worker.name stays the queue name; worker.workerName and worker.opts.name expose the display name
 * - Embedded and TCP RegisterWorker visibility (workerManager.list, GET /workers, GET /queues/:q/workers)
 * - job.processedBy propagation through Worker, Worker.getNextJob, Bunqueue, SandboxedWorker, Queue.getJob/getJobs,
 *   parseJobFromResponse, createPublicJob, buildJobProperties, metadataFromJob, createJobProxy, and createSimpleJob
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import {
  Bunqueue,
  Queue,
  SandboxedWorker,
  Worker,
  closeAllSharedPools,
  shutdownManager,
} from '../src/client';
import { getSharedManager } from '../src/client/manager';
import { createPublicJob, toPublicJob } from '../src/client/jobConversion';
import { buildJobProperties } from '../src/client/jobConversionHelpers';
import { metadataFromJob } from '../src/client/queue/jobMetadata';
import { createJobProxy, createSimpleJob } from '../src/client/queue/jobProxy';
import { parseJobFromResponse } from '../src/client/worker/jobParser';
import { jobId, type Job as InternalJob } from '../src/domain/types/job';
import { createHttpServer } from '../src/infrastructure/server/http';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { TcpConnectionPool } from '../src/client/tcpPool';

const tempDirs: string[] = [];

function createScratchProcessor(source: string): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-issue-221-'));
  tempDirs.push(dir);
  const path = join(dir, 'processor.ts');
  writeFileSync(path, source);
  return path;
}

async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  label: string,
  timeoutMs = 10_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await Bun.sleep(15);
  }
  throw new Error(`Timed out waiting for ${label}`);
}

function makeInternalJob(overrides: Partial<InternalJob> = {}): InternalJob {
  const now = Date.now();
  return {
    id: jobId('job-221-unit'),
    queue: 'unit-q',
    name: 'unit-task',
    data: { ok: true },
    priority: 0,
    createdAt: now,
    lifo: false,
    runAt: now,
    startedAt: now,
    completedAt: null,
    attempts: 1,
    maxAttempts: 3,
    backoff: 1000,
    backoffConfig: null,
    ttl: null,
    timeout: null,
    uniqueKey: null,
    customId: null,
    dependsOn: [],
    parentId: null,
    childrenIds: [],
    childrenCompleted: 0,
    tags: [],
    groupId: null,
    progress: 0,
    progressMessage: null,
    stacktrace: null,
    removeOnComplete: false,
    removeOnFail: false,
    repeat: null,
    lastHeartbeat: now,
    stallTimeout: null,
    stallCount: 0,
    stackTraceLimit: 10,
    keepLogs: null,
    sizeLimit: null,
    failParentOnFailure: false,
    removeDependencyOnFailure: false,
    continueParentOnFailure: false,
    ignoreDependencyOnFailure: false,
    deduplicationTtl: null,
    deduplicationExtend: false,
    deduplicationReplace: false,
    debounceId: null,
    debounceTtl: null,
    timeline: [],
    ...overrides,
  };
}

async function startTcpHttpFixture() {
  const qm = new QueueManager();
  const tcpServer = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
  const httpServer = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
  const port = tcpServer.server.port;
  const baseUrl = `http://127.0.0.1:${httpServer.server.port}`;
  return {
    qm,
    connection: { host: '127.0.0.1', port },
    baseUrl,
    stop() {
      tcpServer.stop();
      httpServer.stop();
      qm.shutdown();
    },
  };
}

afterEach(async () => {
  closeAllSharedPools();
  shutdownManager();
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('Issue #221: WorkerOptions.name, BunqueueOptions.workerName, SandboxedWorkerOptions.name validation', () => {
  const nonStrings: unknown[] = [null, 123, true, {}, []];
  const outOfRangeStrings: string[] = ['', '   ', '\t\n ', 'a'.repeat(257), 'bad\0name', '\0'];

  test('Worker trims valid names, accepts 256-char names, and rejects invalid values', async () => {
    const maxName = 'w'.repeat(256);
    const worker = new Worker('my-queue', async () => 'ok', {
      embedded: true,
      autorun: false,
      name: `  ${maxName}  `,
    });
    try {
      expect(worker.name).toBe('my-queue');
      expect(worker.workerName).toBe(maxName);
      expect(worker.opts.name).toBe(maxName);
    } finally {
      await worker.close(true);
    }

    for (const invalid of nonStrings) {
      expect(
        () =>
          new Worker('my-queue', async () => 'ok', {
            embedded: true,
            autorun: false,
            name: invalid as string,
          })
      ).toThrow(TypeError);
    }

    for (const invalid of outOfRangeStrings) {
      expect(
        () =>
          new Worker('my-queue', async () => 'ok', {
            embedded: true,
            autorun: false,
            name: invalid,
          })
      ).toThrow(RangeError);
    }
  });

  test('Bunqueue validates workerName and forwards trimmed name to inner Worker', async () => {
    const bq = new Bunqueue('my-bq', {
      embedded: true,
      autorun: false,
      processor: async () => 'ok',
      workerName: '  bq-gpu-1  ',
    });
    try {
      expect(bq.name).toBe('my-bq');
      expect(bq.worker.name).toBe('my-bq');
      expect(bq.worker.workerName).toBe('bq-gpu-1');
      expect(bq.worker.opts.name).toBe('bq-gpu-1');
    } finally {
      await bq.close(true);
    }

    for (const invalid of nonStrings) {
      expect(
        () =>
          new Bunqueue('my-bq', {
            embedded: true,
            autorun: false,
            processor: async () => 'ok',
            workerName: invalid as string,
          })
      ).toThrow(TypeError);
    }

    for (const invalid of outOfRangeStrings) {
      expect(
        () =>
          new Bunqueue('my-bq', {
            embedded: true,
            autorun: false,
            processor: async () => 'ok',
            workerName: invalid,
          })
      ).toThrow(RangeError);
    }
  });

  test('SandboxedWorker validates name before acquiring manager/pool and stores trimmed workerName', async () => {
    const procPath = createScratchProcessor('export default async () => "ok";');
    const named = new SandboxedWorker('sb-q', {
      processor: procPath,
      name: '  sandbox-gpu-1  ',
    });
    const unnamed = new SandboxedWorker('sb-q', {
      processor: procPath,
    });
    try {
      expect(named.workerName).toBe('sandbox-gpu-1');
      expect(unnamed.workerName).toBeUndefined();
    } finally {
      await named.stop(true);
      await unnamed.stop(true);
    }

    for (const invalid of nonStrings) {
      expect(
        () =>
          new SandboxedWorker('sb-q', {
            processor: procPath,
            name: invalid as string,
          })
      ).toThrow(TypeError);
    }

    for (const invalid of outOfRangeStrings) {
      expect(
        () =>
          new SandboxedWorker('sb-q', {
            processor: procPath,
            name: invalid,
          })
      ).toThrow(RangeError);
    }
  });

  test('zero breaking change: worker.name stays queue name and worker.workerName defaults to queueKey', async () => {
    const wDefault = new Worker('my-queue', async () => 'ok', {
      embedded: true,
      autorun: false,
    });
    const wPrefixedDefault = new Worker('my-queue', async () => 'ok', {
      embedded: true,
      autorun: false,
      prefixKey: 'prod:',
    });
    const wNamed = new Worker('my-queue', async () => 'ok', {
      embedded: true,
      autorun: false,
      prefixKey: 'prod:',
      name: '  gpu-h100-1  ',
    });
    try {
      expect(wDefault.name).toBe('my-queue');
      expect(wDefault.workerName).toBe('my-queue');
      expect(wDefault.opts.name).toBeUndefined();

      expect(wPrefixedDefault.name).toBe('my-queue');
      expect(wPrefixedDefault.workerName).toBe('prod:my-queue');
      expect(wPrefixedDefault.opts.name).toBeUndefined();

      expect(wNamed.name).toBe('my-queue');
      expect(wNamed.workerName).toBe('gpu-h100-1');
      expect(wNamed.opts.name).toBe('gpu-h100-1');
    } finally {
      await wDefault.close(true);
      await wPrefixedDefault.close(true);
      await wNamed.close(true);
    }
  });
});

describe('Issue #220: Client job conversion, parser, and proxy processedBy propagation', () => {
  test('parseJobFromResponse preserves non-empty string processedBy and ignores empty/non-string', () => {
    const withWorker = parseJobFromResponse(
      { id: '1', name: 'task', data: {}, processedBy: 'gpu-h100-1' },
      'jobs'
    );
    expect(withWorker.processedBy).toBe('gpu-h100-1');

    const withEmpty = parseJobFromResponse(
      { id: '2', name: 'task', data: {}, processedBy: '' },
      'jobs'
    );
    expect(withEmpty.processedBy).toBeUndefined();

    const withNonString = parseJobFromResponse(
      { id: '3', name: 'task', data: {}, processedBy: 42 },
      'jobs'
    );
    expect(withNonString.processedBy).toBeUndefined();
  });

  test('createPublicJob, toPublicJob, and buildJobProperties fall back to job.processedBy and honor explicit override', () => {
    const internal = makeInternalJob({ processedBy: 'worker-from-job' });

    const fromJob = createPublicJob({
      job: internal,
      name: 'unit-task',
      updateProgress: async () => {},
      log: async () => {},
    });
    expect(fromJob.processedBy).toBe('worker-from-job');

    const overridden = createPublicJob({
      job: internal,
      name: 'unit-task',
      processedBy: 'explicit-override',
      updateProgress: async () => {},
      log: async () => {},
    });
    expect(overridden.processedBy).toBe('explicit-override');

    const simplePublic = toPublicJob({ job: internal, name: 'unit-task' });
    expect(simplePublic.processedBy).toBe('worker-from-job');

    expect(buildJobProperties(internal, 'unit-task').processedBy).toBe('worker-from-job');
    expect(
      buildJobProperties(internal, 'unit-task', { processedBy: 'override-helper' }).processedBy
    ).toBe('override-helper');
  });

  test('metadataFromJob, createJobProxy, and createSimpleJob propagate processedBy', async () => {
    const internal = makeInternalJob({ processedBy: 'worker-proxy-1' });
    const meta = metadataFromJob(internal);
    expect(meta.processedBy).toBe('worker-proxy-1');

    const fixture = await startTcpHttpFixture();
    const pool = new TcpConnectionPool({ ...fixture.connection, poolSize: 1, pingInterval: 0 });
    const queue = new Queue('unit-q', { embedded: false, connection: fixture.connection });
    try {
      const ctx = {
        queueName: 'unit-q',
        tcp: pool,
        getJobState: (id: string) => queue.getJobState(id),
        removeAsync: (id: string) => queue.removeAsync(id),
        retryJob: (id: string) => queue.retryJob(id),
        getChildrenValues: (id: string) => queue.getChildrenValues(id),
      };
      const tcpJob = createJobProxy('j1', 'unit-task', { ok: true }, ctx, meta);
      expect(tcpJob.processedBy).toBe('worker-proxy-1');

      const tcpJobNoMeta = createJobProxy('j2', 'unit-task', { ok: true }, ctx);
      expect(tcpJobNoMeta.processedBy).toBeUndefined();

      const embQueue = new Queue('unit-q', { embedded: true });
      try {
        const simpleJob = createSimpleJob('j1', 'unit-task', { ok: true }, Date.now(), {
          queueName: 'unit-q',
          embedded: true,
          getJobState: (id: string) => embQueue.getJobState(id),
          removeAsync: (id: string) => embQueue.removeAsync(id),
          retryJob: (id: string) => embQueue.retryJob(id),
          getChildrenValues: (id: string) => embQueue.getChildrenValues(id),
          meta,
        });
        expect(simpleJob.processedBy).toBe('worker-proxy-1');
      } finally {
        await embQueue.close();
      }
    } finally {
      await queue.close();
      pool.close();
      fixture.stop();
    }
  });
});

describe('Issue #221: Embedded & TCP RegisterWorker visibility', () => {
  test('embedded Worker registers custom workerName in workerManager.list()', async () => {
    const worker = new Worker('embed-reg-q', async () => 'ok', {
      embedded: true,
      name: '  gpu-h100-embed  ',
    });
    const fallbackWorker = new Worker('embed-reg-q', async () => 'ok', {
      embedded: true,
    });
    try {
      const workers = getSharedManager().workerManager.list();
      const names = workers.map((w) => w.name);
      expect(names).toContain('gpu-h100-embed');
      expect(names).toContain('embed-reg-q');
      const custom = workers.find((w) => w.name === 'gpu-h100-embed');
      expect(custom?.queues).toEqual(['embed-reg-q']);
    } finally {
      await worker.close(true);
      await fallbackWorker.close(true);
    }
  });

  test('TCP Worker registers custom workerName visible via workerManager, GET /workers, and GET /queues/:q/workers', async () => {
    const fixture = await startTcpHttpFixture();
    const worker = new Worker('tcp-reg-q', async () => 'ok', {
      embedded: false,
      connection: fixture.connection,
      name: '  gpu-h100-tcp  ',
    });
    const defaultWorker = new Worker('tcp-reg-q', async () => 'ok', {
      embedded: false,
      connection: fixture.connection,
    });
    try {
      await worker.waitUntilReady();
      await defaultWorker.waitUntilReady();
      await waitUntil(
        () => fixture.qm.workerManager.list().length >= 2,
        'TCP worker registrations'
      );

      const managerNames = fixture.qm.workerManager.list().map((w) => w.name);
      expect(managerNames).toContain('gpu-h100-tcp');
      expect(managerNames).toContain('tcp-reg-q');

      const allWorkersRes = (await fetch(`${fixture.baseUrl}/workers`).then((r) => r.json())) as {
        ok: boolean;
        data?: { workers?: Array<{ name: string; queues: string[] }> };
      };
      expect(allWorkersRes.ok).toBe(true);
      const listed = allWorkersRes.data?.workers ?? [];
      expect(listed.some((w) => w.name === 'gpu-h100-tcp' && w.queues.includes('tcp-reg-q'))).toBe(
        true
      );
      expect(listed.some((w) => w.name === 'tcp-reg-q' && w.queues.includes('tcp-reg-q'))).toBe(
        true
      );

      const queueWorkersRes = (await fetch(`${fixture.baseUrl}/queues/tcp-reg-q/workers`).then(
        (r) => r.json()
      )) as { ok: boolean; workers?: Array<{ name: string; queues: string[] }> };
      expect(queueWorkersRes.ok).toBe(true);
      const queueNames = (queueWorkersRes.workers ?? []).map((w) => w.name);
      expect(queueNames).toContain('gpu-h100-tcp');
      expect(queueNames).toContain('tcp-reg-q');
    } finally {
      await worker.close(true);
      await defaultWorker.close(true);
      fixture.stop();
    }
  });
});

describe('Issues #220 & #221: End-to-end job.processedBy across Worker, getNextJob, Bunqueue, SandboxedWorker, and Queue', () => {
  test('embedded Worker exposes job.processedBy in processor, events, Queue.getJob, and Queue.getJobs', async () => {
    const queue = new Queue<{ v: number }>('e2e-emb-q', { embedded: true });
    let seenInProcessor: string | undefined;
    let seenInActive: string | undefined;
    let seenInCompleted: string | undefined;
    let completed = false;

    const worker = new Worker<{ v: number }, string>(
      'e2e-emb-q',
      async (job) => {
        seenInProcessor = job.processedBy;
        return 'done';
      },
      { embedded: true, name: 'gpu-h100-emb' }
    );
    worker.on('active', (job) => {
      seenInActive = job.processedBy;
    });
    worker.on('completed', (job) => {
      seenInCompleted = job.processedBy;
      completed = true;
    });

    try {
      const added = await queue.add('work', { v: 1 });
      await waitUntil(() => completed, 'embedded job completion');

      expect(seenInProcessor).toBe('gpu-h100-emb');
      expect(seenInActive).toBe('gpu-h100-emb');
      expect(seenInCompleted).toBe('gpu-h100-emb');

      const fetched = await queue.getJob(added.id);
      expect(fetched?.processedBy).toBe('gpu-h100-emb');

      const listed = queue.getJobs({ state: 'completed' });
      expect(listed.find((j) => j.id === added.id)?.processedBy).toBe('gpu-h100-emb');
    } finally {
      await worker.close(true);
      queue.close();
    }
  });

  test('TCP Worker (including batch pull) exposes job.processedBy in processor, Queue.getJob, and Queue.getJobsAsync', async () => {
    const fixture = await startTcpHttpFixture();
    const queue = new Queue<{ v: number }>('e2e-tcp-q', {
      embedded: false,
      connection: fixture.connection,
    });
    const seenById = new Map<string, string | undefined>();

    const worker = new Worker<{ v: number }, string>(
      'e2e-tcp-q',
      async (job) => {
        seenById.set(job.id, job.processedBy);
        return 'ok';
      },
      {
        embedded: false,
        connection: fixture.connection,
        name: 'gpu-h100-batch',
        concurrency: 2,
        batchSize: 4,
      }
    );

    try {
      await worker.waitUntilReady();
      const j1 = await queue.add('work', { v: 1 });
      const j2 = await queue.add('work', { v: 2 });
      await waitUntil(() => seenById.size === 2, 'TCP batch jobs completion');
      await waitUntil(async () => (await queue.getJobState(j1.id)) === 'completed', 'j1 completed');
      await waitUntil(async () => (await queue.getJobState(j2.id)) === 'completed', 'j2 completed');

      expect(seenById.get(j1.id)).toBe('gpu-h100-batch');
      expect(seenById.get(j2.id)).toBe('gpu-h100-batch');

      const fetched = await queue.getJob(j1.id);
      expect(fetched?.processedBy).toBe('gpu-h100-batch');

      const listed = await queue.getJobsAsync({ state: 'completed' });
      expect(listed.find((j) => j.id === j1.id)?.processedBy).toBe('gpu-h100-batch');
      expect(listed.find((j) => j.id === j2.id)?.processedBy).toBe('gpu-h100-batch');
    } finally {
      await worker.close(true);
      queue.close();
      fixture.stop();
    }
  });

  test('Worker.getNextJob forwards workerName in embedded and TCP modes (locked and unlocked)', async () => {
    // Embedded locked & unlocked
    const embQueue = new Queue<{ n: number }>('manual-emb-q', { embedded: true });
    const embLocked = new Worker<{ n: number }, string>(
      'manual-emb-q',
      async (job) => `seen:${job.processedBy}`,
      { embedded: true, autorun: false, useLocks: true, name: 'manual-emb-locked' }
    );
    const embUnlocked = new Worker<{ n: number }, string>('manual-emb-q', async () => 'ok', {
      embedded: true,
      autorun: false,
      useLocks: false,
      name: 'manual-emb-unlocked',
    });
    try {
      const a1 = await embQueue.add('one', { n: 1 });
      const pulled1 = await embLocked.getNextJob();
      expect(pulled1?.id).toBe(jobId(a1.id));
      expect(pulled1?.processedBy).toBe('manual-emb-locked');
      await embLocked.processJobManually(pulled1!, pulled1!.token);
      expect((await embQueue.getJob(a1.id))?.processedBy).toBe('manual-emb-locked');

      const a2 = await embQueue.add('two', { n: 2 });
      const pulled2 = await embUnlocked.getNextJob();
      expect(pulled2?.id).toBe(jobId(a2.id));
      expect(pulled2?.processedBy).toBe('manual-emb-unlocked');
      await embUnlocked.processJobManually(pulled2!);
      expect((await embQueue.getJob(a2.id))?.processedBy).toBe('manual-emb-unlocked');
    } finally {
      await embLocked.close(true);
      await embUnlocked.close(true);
      embQueue.close();
    }

    // TCP locked
    const fixture = await startTcpHttpFixture();
    const tcpQueue = new Queue<{ n: number }>('manual-tcp-q', {
      embedded: false,
      connection: fixture.connection,
    });
    const tcpWorker = new Worker<{ n: number }, string>('manual-tcp-q', async () => 'ok', {
      embedded: false,
      connection: fixture.connection,
      autorun: false,
      useLocks: true,
      name: 'manual-tcp-worker',
    });
    try {
      const added = await tcpQueue.add('one', { n: 10 });
      const pulled = await tcpWorker.getNextJob();
      expect(pulled?.id).toBe(jobId(added.id));
      expect(pulled?.processedBy).toBe('manual-tcp-worker');
      await tcpWorker.processJobManually(pulled!, pulled!.token);
      await waitUntil(
        async () => (await tcpQueue.getJobState(added.id)) === 'completed',
        'manual TCP job completed'
      );
      expect((await tcpQueue.getJob(added.id))?.processedBy).toBe('manual-tcp-worker');
    } finally {
      await tcpWorker.close(true);
      tcpQueue.close();
      fixture.stop();
    }
  });

  test('Bunqueue workerName registers and sets job.processedBy in embedded and TCP modes', async () => {
    let embSeen: string | undefined;
    let embRan = false;
    const embBq = new Bunqueue<{ v: number }, string>('bq-emb-q', {
      embedded: true,
      workerName: 'bq-worker-emb',
      processor: async (job) => {
        embSeen = job.processedBy;
        embRan = true;
        return 'ok';
      },
    });
    try {
      expect(
        getSharedManager()
          .workerManager.list()
          .map((w) => w.name)
      ).toContain('bq-worker-emb');
      const added = await embBq.add('task', { v: 1 });
      await waitUntil(() => embRan, 'embedded Bunqueue completion');
      await waitUntil(
        async () => (await embBq.queue.getJobState(added.id)) === 'completed',
        'embedded Bunqueue job completed'
      );
      expect(embSeen).toBe('bq-worker-emb');
      expect((await embBq.queue.getJob(added.id))?.processedBy).toBe('bq-worker-emb');
    } finally {
      await embBq.close(true);
    }

    const fixture = await startTcpHttpFixture();
    let tcpSeen: string | undefined;
    let tcpRan = false;
    const tcpBq = new Bunqueue<{ v: number }, string>('bq-tcp-q', {
      embedded: false,
      connection: fixture.connection,
      workerName: 'bq-worker-tcp',
      processor: async (job) => {
        tcpSeen = job.processedBy;
        tcpRan = true;
        return 'ok';
      },
    });
    try {
      await tcpBq.worker.waitUntilReady();
      await waitUntil(
        () => fixture.qm.workerManager.list().some((w) => w.name === 'bq-worker-tcp'),
        'TCP Bunqueue worker registration'
      );
      const added = await tcpBq.add('task', { v: 2 });
      await waitUntil(() => tcpRan, 'TCP Bunqueue completion');
      await waitUntil(
        async () => (await tcpBq.queue.getJobState(added.id)) === 'completed',
        'TCP Bunqueue job completed'
      );
      expect(tcpSeen).toBe('bq-worker-tcp');
      expect((await tcpBq.queue.getJob(added.id))?.processedBy).toBe('bq-worker-tcp');
    } finally {
      await tcpBq.close(true);
      fixture.stop();
    }
  });

  test('SandboxedWorker forwards name on pull, registers with broker, and passes job.processedBy into sandboxed processor', async () => {
    const procPath = createScratchProcessor(`
export default async (job: { id: string; processedBy?: string }) => {
  return { id: job.id, processedBy: job.processedBy };
};
`);

    // Embedded
    const embQueue = new Queue<{ v: number }>('sb-emb-q', { embedded: true });
    let embResult: { id: string; processedBy?: string } | undefined;
    let embEventProcessedBy: string | undefined;
    const embWorker = new SandboxedWorker('sb-emb-q', {
      processor: procPath,
      name: 'sandbox-emb-1',
    });
    embWorker.on('error', () => undefined);
    embWorker.on('completed', (job, result) => {
      embEventProcessedBy = job.processedBy;
      embResult = result as { id: string; processedBy?: string };
    });
    try {
      await embWorker.start();
      expect(
        getSharedManager()
          .workerManager.list()
          .some((w) => w.name === 'sandbox-emb-1')
      ).toBe(true);
      const added = await embQueue.add('compute', { v: 1 });
      await waitUntil(() => embResult !== undefined, 'embedded sandboxed completion', 20_000);
      expect(embResult?.processedBy).toBe('sandbox-emb-1');
      expect(embEventProcessedBy).toBe('sandbox-emb-1');
      expect((await embQueue.getJob(added.id))?.processedBy).toBe('sandbox-emb-1');
    } finally {
      await embWorker.stop(true);
      embQueue.close();
    }
    expect(
      getSharedManager()
        .workerManager.list()
        .some((w) => w.name === 'sandbox-emb-1')
    ).toBe(false);

    // TCP
    const fixture = await startTcpHttpFixture();
    const tcpQueue = new Queue<{ v: number }>('sb-tcp-q', {
      embedded: false,
      connection: fixture.connection,
    });
    let tcpResult: { id: string; processedBy?: string } | undefined;
    let tcpEventProcessedBy: string | undefined;
    const tcpWorker = new SandboxedWorker('sb-tcp-q', {
      processor: procPath,
      connection: fixture.connection,
      name: 'sandbox-tcp-1',
    });
    tcpWorker.on('error', () => undefined);
    tcpWorker.on('completed', (job, result) => {
      tcpEventProcessedBy = job.processedBy;
      tcpResult = result as { id: string; processedBy?: string };
    });
    try {
      await tcpWorker.start();
      await waitUntil(
        () => fixture.qm.workerManager.list().some((w) => w.name === 'sandbox-tcp-1'),
        'TCP sandboxed worker registered'
      );
      const added = await tcpQueue.add('compute', { v: 2 });
      await waitUntil(() => tcpResult !== undefined, 'TCP sandboxed completion', 20_000);
      await waitUntil(
        async () => (await tcpQueue.getJobState(added.id)) === 'completed',
        'TCP sandboxed job completed'
      );
      expect(tcpResult?.processedBy).toBe('sandbox-tcp-1');
      expect(tcpEventProcessedBy).toBe('sandbox-tcp-1');
      expect((await tcpQueue.getJob(added.id))?.processedBy).toBe('sandbox-tcp-1');
    } finally {
      await tcpWorker.stop(true);
      tcpQueue.close();
      fixture.stop();
    }
  }, 45_000);

  test('metadataFromJob ignores empty/non-string processedBy and getDlqJobsAsync exposes processedBy', async () => {
    const { metadataFromJob } = await import('../src/client/queue/jobMetadata');
    const { createCompactJob } = await import('../src/domain/job/create');
    const { jobId } = await import('../src/domain/types/job');
    for (const bad of ['', 42, true, {}]) {
      const job = createCompactJob(jobId('meta-bad'), 'q', { data: {} });
      (job as { processedBy?: unknown }).processedBy = bad;
      const meta = metadataFromJob(job);
      expect(meta.processedBy).toBeUndefined();
    }

    const fixture = await startTcpHttpFixture();
    const queue = new Queue<{ v: number }>('dlq-processedby-q', {
      embedded: false,
      connection: fixture.connection,
    });
    const worker = new Worker<{ v: number }>(
      'dlq-processedby-q',
      async () => {
        throw new Error('terminal-dlq');
      },
      {
        embedded: false,
        connection: fixture.connection,
        name: 'dlq-worker-1',
        concurrency: 1,
      }
    );
    worker.on('error', () => undefined);
    try {
      const added = await queue.add('fail-me', { v: 1 }, { attempts: 1 });
      await waitUntil(async () => (await queue.getJobState(added.id)) === 'failed', 'job in DLQ');
      const dlqJobs = await queue.getDlqJobsAsync(10);
      expect(dlqJobs.length).toBe(1);
      expect(dlqJobs[0]?.processedBy).toBe('dlq-worker-1');
    } finally {
      await worker.close(true);
      queue.close();
      fixture.stop();
    }
  });
});
