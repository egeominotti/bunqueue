/// <reference path="../sdk-certify/bunqueue-client.d.ts" />
import {
  BrokerAdmin,
  ConnectionPool,
  FlowProducer,
  Queue,
  QueueEvents,
  TcpConnectionPool,
  Worker,
} from 'bunqueue-client';
import {
  buildWorkloadResult,
  queueOptions,
  runConcurrent,
  tcpConnection,
  uniqQueue,
  type RuntimeProfileContext,
  type WorkloadResult,
} from './types';

function flowOpts(ctx: RuntimeProfileContext) {
  return ctx.embedded
    ? { embedded: true, ...(ctx.dataPath ? { dataPath: ctx.dataPath } : {}) }
    : { embedded: false, connection: tcpConnection(ctx, { poolSize: 2 }) };
}

async function closeQueue(queue: Queue<any, any, any>): Promise<void> {
  await queue.obliterateAsync().catch(() => {});
  await queue.disconnect().catch(() => {});
}

async function benchFlowDagTree(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 100;
  const qName = uniqQueue('flow-dag');
  const queue = new Queue(qName, queueOptions(ctx));
  const flow = new FlowProducer(flowOpts(ctx));
  try {
    await flow.waitUntilReady();
    const samples = new Array<number>(total);
    const start = performance.now();
    for (let i = 0; i < total; i++) {
      const t0 = performance.now();
      await flow.add<Record<string, unknown>>({
        name: 'root',
        queueName: qName,
        data: { i, role: 'root' },
        children: [0, 1, 2, 3].map((c) => ({ name: `c${c}`, queueName: qName, data: { i, c } })),
      });
      samples[i] = performance.now() - t0;
    }
    return buildWorkloadResult(
      'flow-dag-tree',
      'advanced',
      total,
      performance.now() - start,
      samples,
      '100 5-node DAG trees (500 jobs)'
    );
  } finally {
    await flow.close().catch(() => {});
    await closeQueue(queue);
  }
}

async function benchFlowChain(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 100;
  const qName = uniqQueue('flow-chain');
  const queue = new Queue(qName, queueOptions(ctx));
  const flow = new FlowProducer(flowOpts(ctx));
  try {
    await flow.waitUntilReady();
    const samples = new Array<number>(total);
    const start = performance.now();
    for (let i = 0; i < total; i++) {
      const t0 = performance.now();
      await flow.addChain(
        [0, 1, 2, 3, 4].map((step) => ({ name: `s${step}`, queueName: qName, data: { i, step } }))
      );
      samples[i] = performance.now() - t0;
    }
    return buildWorkloadResult(
      'flow-chain',
      'advanced',
      total,
      performance.now() - start,
      samples,
      '100 5-step chains (500 jobs)'
    );
  } finally {
    await flow.close().catch(() => {});
    await closeQueue(queue);
  }
}

async function benchEventsWaitFinished(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 200;
  const qName = uniqQueue('events-wait');
  const qOpts = queueOptions(ctx, { autoBatch: { enabled: false }, connection: { poolSize: 2 } });
  const queue = new Queue<{ i: number }, { doubled: number }>(qName, qOpts);
  const events = new QueueEvents<{ doubled: number }>(qName, qOpts);
  const worker = new Worker<{ i: number }, { doubled: number }>(
    qName,
    async (job) => ({ doubled: job.data.i * 2 }),
    { ...flowOpts(ctx), concurrency: 8, batchSize: 16, autorun: true }
  );
  try {
    await events.waitUntilReady();
    await worker.waitUntilReady();
    const start = performance.now();
    const samples = await runConcurrent(total, 8, async (idx) => {
      const job = await queue.add('wf', { i: idx });
      const res = await job.waitUntilFinished(events, 15_000);
      if (res.doubled !== idx * 2) {
        throw new Error(`waitUntilFinished mismatch for ${idx}`);
      }
    });
    return buildWorkloadResult(
      'events-wait-finished',
      'advanced',
      total,
      performance.now() - start,
      samples
    );
  } finally {
    await worker.close().catch(() => {});
    events.close();
    await closeQueue(queue);
  }
}

async function benchJobStreamTokens(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const jobsCount = 40;
  const chunksPerJob = 20;
  const qName = uniqQueue('stream-tok');
  const qOpts = queueOptions(ctx, { autoBatch: { enabled: false }, connection: { poolSize: 2 } });
  const queue = new Queue<{ id: number }>(qName, qOpts);
  const worker = new Worker<{ id: number }, { chunks: number }>(
    qName,
    async (job) => {
      for (let c = 0; c < chunksPerJob; c++) {
        await job.stream({ tok: `t-${job.data.id}-${c}` }, { event: 'token' });
      }
      return { chunks: chunksPerJob };
    },
    { ...flowOpts(ctx), concurrency: 4, batchSize: 4, autorun: true }
  );
  try {
    await worker.waitUntilReady();
    const start = performance.now();
    const samples = await runConcurrent(jobsCount, 4, async (idx) => {
      const job = await queue.add('stream', { id: idx });
      let seen = 0;
      for await (const ev of queue.streamJob(job.id)) {
        if (ev.type === 'chunk') seen += 1;
      }
      if (seen !== chunksPerJob) throw new Error(`Expected ${chunksPerJob} chunks, got ${seen}`);
    });
    return buildWorkloadResult(
      'job-stream-tokens',
      'advanced',
      jobsCount * chunksPerJob,
      performance.now() - start,
      samples,
      `${jobsCount} jobs x ${chunksPerJob} chunks (ops=chunks, latency per job)`
    );
  } finally {
    await worker.close().catch(() => {});
    await closeQueue(queue);
  }
}

async function benchBrokerAdminBurst(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 400;
  const admin = new BrokerAdmin({ connection: { host: ctx.host, port: ctx.port } });
  try {
    await admin.connect();
    const start = performance.now();
    const samples = await runConcurrent(total, 16, async (idx) => {
      const m = idx % 6;
      if (m === 0) await admin.ping();
      else if (m === 1) await admin.getStats();
      else if (m === 2) await admin.getMetrics();
      else if (m === 3) await admin.listQueues();
      else if (m === 4) await admin.getDashboardOverview();
      else await admin.getStorageStatus();
    });
    return buildWorkloadResult(
      'broker-admin-burst',
      'advanced',
      total,
      performance.now() - start,
      samples
    );
  } finally {
    admin.close();
  }
}

async function benchPool4(
  ctx: RuntimeProfileContext,
  kind: 'conn' | 'tcp'
): Promise<WorkloadResult> {
  const total = 2_000;
  const pool =
    kind === 'conn'
      ? new ConnectionPool(4, { host: ctx.host, port: ctx.port })
      : new TcpConnectionPool({
          host: ctx.host ?? '127.0.0.1',
          port: ctx.port ?? 6789,
          poolSize: 4,
          maxInFlight: 256,
        });
  try {
    await pool.connect();
    const start = performance.now();
    const samples = await runConcurrent(total, 64, async (idx) => {
      const cmd = idx % 2 === 0 ? { cmd: 'Ping' } : { cmd: 'Stats' };
      if (pool instanceof ConnectionPool) await pool.call(cmd);
      else await pool.send(cmd);
    });
    const name = kind === 'conn' ? 'connection-pool-4-pipelined' : 'tcp-pool-4-pipelined';
    return buildWorkloadResult(name, 'advanced', total, performance.now() - start, samples);
  } finally {
    pool.close();
  }
}

export async function runAdvancedWorkloads(ctx: RuntimeProfileContext): Promise<WorkloadResult[]> {
  const results: WorkloadResult[] = [
    await benchFlowDagTree(ctx),
    await benchFlowChain(ctx),
    await benchEventsWaitFinished(ctx),
    await benchJobStreamTokens(ctx),
  ];
  if (!ctx.embedded) {
    results.push(
      await benchBrokerAdminBurst(ctx),
      await benchPool4(ctx, 'conn'),
      await benchPool4(ctx, 'tcp')
    );
  }
  return results;
}
