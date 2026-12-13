/// <reference path="../sdk-certify/bunqueue-client.d.ts" />
import { Queue, Worker } from 'bunqueue-client';
import {
  buildWorkloadResult,
  queueOptions,
  runConcurrent,
  tcpConnection,
  uniqQueue,
  type RuntimeProfileContext,
  type WorkloadResult,
} from './types';

async function benchPushSeq(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 1_000;
  const queue = new Queue<{ idx: number; tag: string }>(
    uniqQueue('push-seq'),
    queueOptions(ctx, { autoBatch: { enabled: false }, connection: { poolSize: 1 } })
  );
  try {
    await queue.add('warmup', { idx: -1, tag: 'warmup' });
    const samples = new Array<number>(total);
    const start = performance.now();
    for (let i = 0; i < total; i++) {
      const t0 = performance.now();
      await queue.add('seq', { idx: i, tag: 'seq-payload' });
      samples[i] = performance.now() - t0;
    }
    return buildWorkloadResult('push-seq', 'tcp', total, performance.now() - start, samples);
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}

async function benchPushPipelined64(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 5_000;
  const queue = new Queue<{ idx: number; kind: string }>(
    uniqQueue('push-pipe64'),
    queueOptions(ctx, {
      autoBatch: { enabled: false },
      connection: { poolSize: 1, maxInFlight: 256 },
    })
  );
  try {
    await queue.add('warmup', { idx: -1, kind: 'warmup' });
    const start = performance.now();
    const samples = await runConcurrent(total, 64, async (idx) => {
      await queue.add('pipe', { idx, kind: 'pipelined-64' });
    });
    return buildWorkloadResult(
      'push-pipelined-64',
      'tcp',
      total,
      performance.now() - start,
      samples
    );
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}

async function benchPushAutoBatch(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const total = 5_000;
  const queue = new Queue<{ idx: number; mode: string }>(
    uniqQueue('push-autobatch'),
    queueOptions(ctx, {
      autoBatch: { enabled: true, maxSize: 100, maxDelayMs: 5 },
      connection: { poolSize: 1, maxInFlight: 256 },
    })
  );
  try {
    await queue.add('warmup', { idx: -1, mode: 'warmup' });
    const start = performance.now();
    const samples = await runConcurrent(total, 100, async (idx) => {
      await queue.add('ab', { idx, mode: 'autobatch' });
    });
    return buildWorkloadResult('push-autobatch', 'tcp', total, performance.now() - start, samples);
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}

async function benchPushBulk100(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const batches = 50;
  const batchSize = 100;
  const queue = new Queue<{ idx: number; tags: string[]; meta: { ok: boolean; v: number } }>(
    uniqQueue('push-bulk100'),
    queueOptions(ctx, { autoBatch: { enabled: false }, connection: { poolSize: 1 } })
  );
  try {
    const samples = new Array<number>(batches);
    const start = performance.now();
    for (let b = 0; b < batches; b++) {
      const items = Array.from({ length: batchSize }, (_, i) => ({
        name: 'bulk-json',
        data: { idx: b * batchSize + i, tags: ['alpha', 'beta'], meta: { ok: true, v: i } },
      }));
      const t0 = performance.now();
      await queue.addBulk(items);
      samples[b] = performance.now() - t0;
    }
    return buildWorkloadResult(
      'push-bulk-100',
      'tcp',
      batches * batchSize,
      performance.now() - start,
      samples,
      '50x100 JSON batches (latency per batch)'
    );
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}

async function benchPushBulk1000Binary(ctx: RuntimeProfileContext): Promise<WorkloadResult> {
  const batches = 5;
  const batchSize = 1_000;
  const queue = new Queue<{ idx: number; bytes: Uint8Array; vec: Float32Array }>(
    uniqQueue('push-bulk1k-bin'),
    queueOptions(ctx, { autoBatch: { enabled: false }, connection: { poolSize: 1 } })
  );
  try {
    const templateBytes = new Uint8Array(64);
    for (let i = 0; i < templateBytes.length; i++) templateBytes[i] = i & 0xff;
    const templateVec = new Float32Array([0.25, 1.5, -2.75, 4.125, 8.5, 16.25, 32.0, 64.5]);
    const samples = new Array<number>(batches);
    const start = performance.now();
    for (let b = 0; b < batches; b++) {
      const items = Array.from({ length: batchSize }, (_, i) => ({
        name: 'bulk-bin',
        data: {
          idx: b * batchSize + i,
          bytes: templateBytes.slice(),
          vec: templateVec.slice(),
        },
      }));
      const t0 = performance.now();
      await queue.addBulk(items);
      samples[b] = performance.now() - t0;
    }
    return buildWorkloadResult(
      'push-bulk-1000-binary',
      'tcp',
      batches * batchSize,
      performance.now() - start,
      samples,
      '5x1000 Uint8Array+Float32Array batches (latency per batch)'
    );
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}

async function benchWorkerThroughput(
  ctx: RuntimeProfileContext,
  name: string,
  total: number,
  concurrency: number,
  useLocks: boolean,
  batchSize: number
): Promise<WorkloadResult> {
  const queueName = uniqQueue(name);
  const queue = new Queue<{ idx: number }>(
    queueName,
    queueOptions(ctx, { autoBatch: { enabled: false }, connection: { poolSize: 1 } })
  );
  let worker: Worker<{ idx: number }, { ok: boolean }> | null = null;
  try {
    for (let offset = 0; offset < total; offset += 500) {
      const len = Math.min(500, total - offset);
      await queue.addBulk(
        Array.from({ length: len }, (_, i) => ({ name: 'work', data: { idx: offset + i } }))
      );
    }

    const activeStart = new Map<string, number>();
    const samples: number[] = [];
    let completed = 0;
    let resolveDone!: () => void;
    let rejectDone!: (err: Error) => void;
    const donePromise = new Promise<void>((res, rej) => {
      resolveDone = res;
      rejectDone = rej;
    });

    const start = performance.now();
    const workerOpts = ctx.embedded
      ? { embedded: true, ...(ctx.dataPath ? { dataPath: ctx.dataPath } : {}) }
      : { embedded: false, connection: tcpConnection(ctx) };
    worker = new Worker<{ idx: number }, { ok: boolean }>(
      queueName,
      async (job) => {
        activeStart.set(job.id, performance.now());
        return { ok: true };
      },
      { ...workerOpts, concurrency, useLocks, batchSize, removeOnComplete: true, autorun: true }
    );
    worker.on('completed', (job: { id: string }) => {
      const t0 = activeStart.get(job.id);
      if (t0 !== undefined) {
        activeStart.delete(job.id);
        samples.push(performance.now() - t0);
      }
      if (++completed >= total) resolveDone();
    });
    worker.on('failed', (_job: unknown, err: Error) =>
      rejectDone(err instanceof Error ? err : new Error(String(err)))
    );
    worker.on('error', (err: Error) =>
      rejectDone(err instanceof Error ? err : new Error(String(err)))
    );

    const timer = setTimeout(
      () => rejectDone(new Error(`${name} timed out (${completed}/${total} completed)`)),
      60_000
    );
    try {
      await donePromise;
    } finally {
      clearTimeout(timer);
    }
    return buildWorkloadResult(name, 'tcp', total, performance.now() - start, samples);
  } finally {
    if (worker) await worker.close().catch(() => {});
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}

export async function runTcpWorkloads(ctx: RuntimeProfileContext): Promise<WorkloadResult[]> {
  return [
    await benchPushSeq(ctx),
    await benchPushPipelined64(ctx),
    await benchPushAutoBatch(ctx),
    await benchPushBulk100(ctx),
    await benchPushBulk1000Binary(ctx),
    await benchWorkerThroughput(ctx, 'worker-c1', 2_000, 1, true, 20),
    await benchWorkerThroughput(ctx, 'worker-c16-locks', 5_000, 16, true, 32),
    await benchWorkerThroughput(ctx, 'worker-c64-nolocks', 5_000, 64, false, 64),
  ];
}
