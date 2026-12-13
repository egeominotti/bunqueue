/// <reference path="../sdk-certify/bunqueue-client.d.ts" />
import process from 'node:process';
import v8 from 'node:v8';
import {
  BrokerAdmin,
  closeAllSharedPools,
  closeSharedTcpClient,
  Connection,
  ConnectionPool,
  FlowProducer,
  Queue,
  QueueEvents,
  Worker,
} from 'bunqueue-client';
import {
  queueOptions,
  round2,
  tcpConnection,
  uniqQueue,
  type LeakCycleSample,
  type LeakProofResult,
  type RuntimeProfileContext,
} from './types';

const CYCLES = 5;
const DRIFT_THRESHOLD_PCT = 5;

function sleepMs(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function forceFullGc(): boolean {
  const g = globalThis as { Bun?: { gc?: (sync?: boolean) => void }; gc?: () => void };
  if (typeof g.Bun?.gc === 'function') {
    g.Bun.gc(true);
    g.Bun.gc(true);
    return true;
  }
  if (typeof g.gc === 'function') {
    g.gc();
    g.gc();
    return true;
  }
  return false;
}

function readHeapUsedMiB(): number {
  try {
    const stats = v8.getHeapStatistics();
    if (typeof stats?.used_heap_size === 'number' && stats.used_heap_size > 0) {
      return round2(stats.used_heap_size / (1024 * 1024));
    }
  } catch {
    // Fallback to process.memoryUsage() when v8 heap stats are unavailable.
  }
  return round2(process.memoryUsage().heapUsed / (1024 * 1024));
}

function readActiveHandles(): number | null {
  const proc = process as unknown as { _getActiveHandles?: () => unknown[] };
  if (typeof proc._getActiveHandles === 'function') {
    try {
      return proc._getActiveHandles().length;
    } catch {
      return null;
    }
  }
  return null;
}

async function runSingleLifecycleCycle(ctx: RuntimeProfileContext, cycle: number): Promise<void> {
  const qName = uniqQueue(`leak-c${cycle}`);
  const qOpts = queueOptions(ctx, { autoBatch: { enabled: false }, connection: { poolSize: 2 } });
  const modeOpts = ctx.embedded
    ? { embedded: true, ...(ctx.dataPath ? { dataPath: ctx.dataPath } : {}) }
    : { embedded: false, connection: tcpConnection(ctx, { poolSize: 2 }) };

  const queue = new Queue<{ idx: number; stream?: boolean }, { done: boolean }>(qName, qOpts);
  const events = new QueueEvents<{ done: boolean }>(qName, qOpts);
  const flow = new FlowProducer(modeOpts);
  let worker: Worker<{ idx: number; stream?: boolean }, { done: boolean }> | null = null;
  let admin: BrokerAdmin | null = null;
  let pool: ConnectionPool | null = null;
  let conn: Connection | null = null;

  try {
    await events.waitUntilReady();
    await flow.waitUntilReady();

    let completedEvents = 0;
    events.on('completed', () => {
      completedEvents += 1;
    });

    const totalJobs = 60;
    let processed = 0;
    let resolveDone!: () => void;
    const allProcessed = new Promise<void>((res) => {
      resolveDone = res;
    });

    worker = new Worker<{ idx: number; stream?: boolean }, { done: boolean }>(
      qName,
      async (job) => {
        if (job.data.stream) {
          for (let k = 0; k < 5; k++) await job.stream({ c: cycle, k }, { event: 'tok' });
        }
        return { done: true };
      },
      { ...modeOpts, concurrency: 8, batchSize: 16, autorun: true }
    );
    worker.on('completed', () => {
      processed += 1;
      if (processed >= totalJobs) resolveDone();
    });
    await worker.waitUntilReady();

    await queue.addBulk(
      Array.from({ length: totalJobs - 2 }, (_, idx) => ({ name: 'lp', data: { idx } }))
    );
    const streamJob = await queue.add('lp-stream', { idx: totalJobs - 2, stream: true });
    const waitJob = await queue.add('lp-wait', { idx: totalJobs - 1 });
    await waitJob.waitUntilFinished(events, 15_000);

    let chunksSeen = 0;
    for await (const ev of queue.streamJob(streamJob.id)) {
      if (ev.type === 'chunk') chunksSeen += 1;
    }
    if (chunksSeen !== 5) {
      throw new Error(`leak-proof cycle ${cycle}: expected 5 stream chunks, got ${chunksSeen}`);
    }

    let timeoutHandle: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        allProcessed,
        new Promise<never>((_res, rej) => {
          timeoutHandle = setTimeout(
            () => rej(new Error(`leak-proof cycle ${cycle} timed out (${processed}/${totalJobs})`)),
            15_000
          );
        }),
      ]);
    } finally {
      if (timeoutHandle !== undefined) clearTimeout(timeoutHandle);
    }

    const flowQueueName = uniqQueue(`leak-flow-c${cycle}`);
    const flowQueue = new Queue(flowQueueName, qOpts);
    try {
      await flow.add({
        name: 'parent',
        queueName: flowQueueName,
        data: { cycle },
        children: [
          { name: 'c1', queueName: flowQueueName, data: { cycle, n: 1 } },
          { name: 'c2', queueName: flowQueueName, data: { cycle, n: 2 } },
        ],
      });
      await flow.addChain([
        { name: 's1', queueName: flowQueueName, data: { cycle, s: 1 } },
        { name: 's2', queueName: flowQueueName, data: { cycle, s: 2 } },
      ]);
    } finally {
      await flowQueue.obliterateAsync().catch(() => {});
      await flowQueue.disconnect().catch(() => {});
    }

    if (!ctx.embedded) {
      admin = new BrokerAdmin({ connection: { host: ctx.host, port: ctx.port } });
      await admin.connect();
      await admin.ping();
      await admin.getStats();

      pool = new ConnectionPool(2, { host: ctx.host, port: ctx.port });
      await pool.connect();
      await pool.ping();
      await pool.call({ cmd: 'Stats' });

      conn = new Connection({ host: ctx.host, port: ctx.port });
      await conn.connect();
      await conn.ping();
    }

    if (completedEvents < 0) throw new Error('unreachable');
  } finally {
    if (worker) await worker.close().catch(() => {});
    events.close();
    await flow.close().catch(() => {});
    admin?.close();
    pool?.close();
    conn?.close();
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
    closeAllSharedPools();
    closeSharedTcpClient();
  }
}

export async function runLeakProof(ctx: RuntimeProfileContext): Promise<LeakProofResult> {
  const cycles: LeakCycleSample[] = [];
  let gcAvailable = false;

  for (let cycle = 1; cycle <= CYCLES; cycle++) {
    await runSingleLifecycleCycle(ctx, cycle);
    await sleepMs(80);
    gcAvailable = forceFullGc() || gcAvailable;
    await sleepMs(30);
    forceFullGc();

    const rssMiB = round2(process.memoryUsage().rss / (1024 * 1024));
    const heapUsedMiB = readHeapUsedMiB();
    const activeHandles = readActiveHandles();
    cycles.push({ cycle, rssMiB, heapUsedMiB, activeHandles });
  }

  const cycle2HeapMiB = cycles[1]?.heapUsedMiB ?? 0;
  const cycle5HeapMiB = cycles[CYCLES - 1]?.heapUsedMiB ?? 0;
  const cycle2To5DriftPct =
    cycle2HeapMiB > 0 ? round2(((cycle5HeapMiB - cycle2HeapMiB) / cycle2HeapMiB) * 100) : 0;

  return {
    cycles,
    cycle2HeapMiB,
    cycle5HeapMiB,
    cycle2To5DriftPct,
    leaked: cycle2To5DriftPct >= DRIFT_THRESHOLD_PCT,
    gcAvailable,
  };
}
