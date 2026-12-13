/// <reference path="../sdk-certify/bunqueue-client.d.ts" />
import { Backoffs, Connection, FlowProducer, Job, Queue } from 'bunqueue-client';
import {
  buildWorkloadResult,
  queueOptions,
  runConcurrent,
  tcpConnection,
  uniqQueue,
  type RuntimeProfileContext,
  type WorkloadResult,
} from './types';

function benchBackoffsCalculate(): WorkloadResult {
  const windows = 100;
  const perWindow = 1_000;
  const err = new Error('transient');
  const exp = Backoffs.normalize({ type: 'exponential', delay: 250, jitter: 0.25 });
  const fix = Backoffs.normalize(500);
  const samples = new Array<number>(windows);
  let sink = 0;
  const start = performance.now();
  for (let w = 0; w < windows; w++) {
    const t0 = performance.now();
    for (let i = 0; i < perWindow; i++) {
      const d = Backoffs.calculate(i % 2 === 0 ? exp : fix, (i & 7) + 1, err);
      sink += typeof d === 'number' ? d : 0;
    }
    samples[w] = performance.now() - t0;
  }
  if (sink < 0) throw new Error('unexpected negative backoff sum');
  return buildWorkloadResult(
    'micro-backoffs-calculate',
    'micro',
    windows * perWindow,
    performance.now() - start,
    samples,
    '100k Backoffs.calculate calls (latency per 1000-op window)'
  );
}

async function benchJobFromJson(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const windows = 100;
  const perWindow = 500;
  const queue = new Queue<{ idx: number; tags: string[] }>(
    uniqQueue('micro-job'),
    queueOptions(ctx)
  );
  const raw = {
    id: 'job-01950000-0000-7000-8000-000000000001',
    name: 'invoice-generate',
    data: JSON.stringify({ idx: 42, tags: ['billing', 'eu', 'vip'] }),
    opts: JSON.stringify({
      priority: 7,
      attempts: 4,
      backoff: { type: 'exponential', delay: 1_000 },
      removeOnComplete: { count: 100 },
    }),
    progress: 50,
    delay: 0,
    timestamp: Date.now(),
    attemptsMade: 1,
    stacktrace: JSON.stringify(['Error: retry-1']),
    returnvalue: JSON.stringify({ ok: true, amount: 199 }),
  };
  try {
    const samples = new Array<number>(windows);
    let sink = 0;
    const start = performance.now();
    for (let w = 0; w < windows; w++) {
      const t0 = performance.now();
      for (let i = 0; i < perWindow; i++) {
        const job = Job.fromJSON(queue, raw, `job-${w}-${i}`);
        const json = job.toJSON();
        const rawOut = job.asJSON();
        sink += json.name.length + rawOut.name.length;
      }
      samples[w] = performance.now() - t0;
    }
    if (sink <= 0) throw new Error('unexpected zero job sink');
    return buildWorkloadResult(
      'micro-job-fromjson',
      'micro',
      windows * perWindow,
      performance.now() - start,
      samples,
      '50k Job.fromJSON+toJSON+asJSON roundtrips (latency per 500-op window)'
    );
  } finally {
    await queue.disconnect().catch(() => {});
  }
}

async function benchQueueOptionsAutoBatch(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 2_000;
  const queue = new Queue<{ idx: number; nested: { flags: boolean[]; label: string } }>(
    uniqQueue('micro-qopts'),
    queueOptions(ctx, {
      autoBatch: { enabled: true, maxSize: 100, maxDelayMs: 2 },
      connection: { poolSize: 1, maxInFlight: 256 },
    })
  );
  try {
    const start = performance.now();
    const samples = await runConcurrent(total, 100, async (idx) => {
      await queue.add(
        'rich-opt',
        { idx, nested: { flags: [true, false, true], label: `item-${idx}` } },
        {
          priority: (idx % 10) + 1,
          attempts: 3,
          backoff: { type: 'exponential', delay: 250, jitter: 0.1 },
          deduplication: { id: `dedup-${idx}`, ttl: 30_000 },
          group: { id: `grp-${idx % 8}`, priority: idx % 4 },
          tags: ['tier:gold', `shard:${idx % 4}`],
          removeOnComplete: { count: 250 },
        }
      );
    });
    return buildWorkloadResult(
      'micro-queue-options-autobatch',
      'micro',
      total,
      performance.now() - start,
      samples,
      '2k rich-option Queue.add with autoBatch serialization'
    );
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}

async function benchConnectionMsgpack(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 1_000;
  const qName = uniqQueue('micro-conn');
  const queue = new Queue(qName, queueOptions(ctx));
  const conn = new Connection({ host: ctx.host, port: ctx.port, maxInFlight: 256 });
  const blob = new Uint8Array(128);
  for (let i = 0; i < blob.length; i++) blob[i] = (i * 13) & 0xff;
  try {
    await conn.connect();
    const start = performance.now();
    const samples = await runConcurrent(total, 32, async (idx) => {
      const pushRes = await conn.call<{ id?: string }>({
        cmd: 'PUSH',
        queue: qName,
        data: { idx, label: `frame-${idx}`, blob, meta: { ok: true, seq: idx } },
      });
      if (!pushRes.id) throw new Error('PUSH missing id');
      await conn.call({ cmd: 'GetJob', id: pushRes.id });
    });
    return buildWorkloadResult(
      'micro-connection-msgpack',
      'micro',
      total * 2,
      performance.now() - start,
      samples,
      '1k PUSH+GetJob msgpack+binary frame roundtrips (ops=2k RPCs)'
    );
  } finally {
    conn.close();
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}

async function benchFlowPlanTree(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 100;
  const qName = uniqQueue('micro-flow');
  const queue = new Queue(qName, queueOptions(ctx));
  const flow = new FlowProducer(
    ctx.embedded
      ? { embedded: true, ...(ctx.dataPath ? { dataPath: ctx.dataPath } : {}) }
      : { embedded: false, connection: tcpConnection(ctx, { poolSize: 2 }) }
  );
  try {
    await flow.waitUntilReady();
    const samples = new Array<number>(total);
    const start = performance.now();
    for (let i = 0; i < total; i++) {
      const t0 = performance.now();
      await flow.add({
        name: 'root',
        queueName: qName,
        data: { i, level: 0 },
        children: [
          {
            name: 'mid-a',
            queueName: qName,
            data: { i, level: 1, branch: 'a' },
            children: [
              { name: 'leaf-a1', queueName: qName, data: { i, level: 2, leaf: 1 } },
              { name: 'leaf-a2', queueName: qName, data: { i, level: 2, leaf: 2 } },
            ],
          },
          {
            name: 'mid-b',
            queueName: qName,
            data: { i, level: 1, branch: 'b' },
            children: [
              { name: 'leaf-b1', queueName: qName, data: { i, level: 2, leaf: 3 } },
              { name: 'leaf-b2', queueName: qName, data: { i, level: 2, leaf: 4 } },
            ],
          },
        ],
      });
      samples[i] = performance.now() - t0;
    }
    return buildWorkloadResult(
      'micro-flow-plan-tree',
      'micro',
      total * 7,
      performance.now() - start,
      samples,
      '100 7-node 3-level FlowProducer plans (ops=700 nodes)'
    );
  } finally {
    await flow.close().catch(() => {});
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}

export async function runMicroWorkloads(ctx: RuntimeProfileContext): Promise<WorkloadResult[]> {
  const results: WorkloadResult[] = [
    benchBackoffsCalculate(),
    await benchJobFromJson(ctx),
    await benchQueueOptionsAutoBatch(ctx),
    await benchFlowPlanTree(ctx),
  ];
  if (!ctx.embedded) {
    results.push(await benchConnectionMsgpack(ctx));
  }
  return results;
}
