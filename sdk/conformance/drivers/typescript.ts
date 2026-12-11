/**
 * Conformance driver for the TypeScript SDK (bunqueue-client).
 * JSON lines on stdin/stdout; see ../README.md for the contract.
 */

import { createInterface } from 'node:readline';
import {
  BrokerAdmin,
  FlowProducer,
  type JobOptions,
  Queue,
  UnrecoverableError,
  Worker,
  type WorkerOptions,
} from '../../typescript/dist/index.js';

type Req = { id: number; op: string } & Record<string, unknown>;

let connection: { host: string; port: number; token?: string } = { host: '127.0.0.1', port: 6789 };
const queues = new Map<string, Queue>();
const schedulerQueues = new Map<string, string>();
let admin: BrokerAdmin | undefined;

function brokerAdmin(): BrokerAdmin {
  return (admin ??= new BrokerAdmin(connection));
}

function queueFor(name: string): Queue {
  let queue = queues.get(name);
  if (!queue) {
    queue = new Queue(name, { connection });
    queues.set(name, queue);
  }
  return queue;
}

function deepThrow(n: number): never {
  if (n <= 0) throw new Error('BOOM-CONFORMANCE');
  return deepThrow(n - 1);
}

function buildBackoffStrategy(name: unknown): WorkerOptions['settings'] | undefined {
  if (name === undefined || name === null) return undefined;
  switch (String(name)) {
    case 'linear150':
      return { backoffStrategy: (attemptsMade: number) => attemptsMade * 150 };
    case 'zero':
      return { backoffStrategy: () => 0 };
    case 'abort':
      return { backoffStrategy: () => -1 };
    default:
      throw new Error(`unknown backoffStrategy: ${String(name)}`);
  }
}

async function processUntil(req: Req): Promise<void> {
  const queueName = String(req.queue);
  const behavior = String(req.behavior);
  const until = (req.until ?? {}) as {
    completed?: number;
    failed?: number;
    dlq?: number;
    processed?: number;
  };
  const timeoutMs = Number(req.timeoutMs ?? 20_000);
  const queue = queueFor(queueName);
  const failedOnce = new Set<string>();
  let processed = 0;

  const streamChunks = Array.isArray(req.streamChunks)
    ? (req.streamChunks as Array<{ data?: unknown; event?: unknown }>)
    : null;
  const settings = buildBackoffStrategy(req.backoffStrategy);

  const worker = new Worker(
    queueName,
    async (job: {
      id: string;
      processedBy?: string;
      stream: (data: unknown, opts?: { event?: string }) => Promise<unknown>;
    }) => {
      if (behavior === 'unrecoverable') throw new UnrecoverableError('conformance poison');
      if (behavior === 'deepThrow') deepThrow(25);
      if (behavior === 'failOnce' && !failedOnce.has(job.id)) {
        failedOnce.add(job.id);
        throw new Error('conformance transient');
      }
      if (streamChunks) {
        for (const item of streamChunks) {
          await job.stream(item.data, item.event ? { event: String(item.event) } : undefined);
        }
      }
      if (behavior === 'returnProcessedBy') return job.processedBy ?? null;
      return 'result' in req ? req.result : 'ok';
    },
    {
      connection,
      pollTimeout: 300,
      ...(req.batchSize !== undefined ? { batchSize: Number(req.batchSize) } : {}),
      ...(req.minWaitMs !== undefined ? { minWaitMs: Number(req.minWaitMs) } : {}),
      ...(req.minWaiting !== undefined ? { minWaiting: Number(req.minWaiting) } : {}),
      ...(Array.isArray(req.tags) ? { tags: req.tags.map(String) } : {}),
      ...(req.workerName !== undefined && req.workerName !== null
        ? { name: String(req.workerName) }
        : {}),
      ...(req.removeOnComplete !== undefined
        ? { removeOnComplete: req.removeOnComplete as WorkerOptions['removeOnComplete'] }
        : {}),
      ...(req.removeOnFail !== undefined
        ? { removeOnFail: req.removeOnFail as WorkerOptions['removeOnFail'] }
        : {}),
      ...(settings !== undefined ? { settings } : {}),
    }
  );
  worker.on('error', () => {});
  worker.on('completed', () => {
    processed++;
  });
  worker.on('failed', () => {
    processed++;
  });

  const reached = async (): Promise<boolean> => {
    if (until.processed !== undefined && processed < until.processed) return false;
    const counts = await queue.getJobCountsAsync();
    if (until.completed !== undefined && (counts.completed ?? 0) < until.completed) return false;
    if (until.failed !== undefined && (counts.failed ?? 0) < until.failed) return false;
    if (until.dlq !== undefined && (await queue.getDlqAsync()).length < until.dlq) return false;
    return true;
  };

  try {
    const deadline = performance.now() + timeoutMs;
    while (performance.now() < deadline) {
      if (await reached()) return;
      await new Promise((r) => setTimeout(r, 100));
    }
    throw new Error('until condition not reached before timeoutMs');
  } finally {
    await worker.close();
  }
}

async function observeLockRenewalFailed(req: Req): Promise<{ events: string[][] }> {
  const queueName = String(req.queue);
  const lockTtlMs = Number(req.lockTtlMs ?? 120);
  const heartbeatIntervalMs = Number(req.heartbeatIntervalMs ?? 320);
  const extraWaitMs = Number(req.extraWaitMs ?? 450);
  const timeoutMs = Number(req.timeoutMs ?? 15_000);
  const events: string[][] = [];
  let releaseJob: () => void = () => {};
  const held = new Promise<void>((resolve) => {
    releaseJob = resolve;
  });

  const worker = new Worker(
    queueName,
    async () => {
      await held;
      return 'done';
    },
    {
      connection,
      concurrency: 1,
      pollTimeout: 300,
      lockDuration: lockTtlMs,
      heartbeatInterval: heartbeatIntervalMs,
    }
  );
  worker.on('error', () => {});
  worker.on('failed', () => {});
  worker.on('lockRenewalFailed', (ids: string[]) => {
    events.push([...ids]);
  });

  try {
    const deadline = performance.now() + timeoutMs;
    while (performance.now() < deadline && events.length === 0) {
      await new Promise((r) => setTimeout(r, 25));
    }
    if (events.length === 0) {
      throw new Error('lockRenewalFailed was not emitted before timeoutMs');
    }
    await new Promise((r) => setTimeout(r, extraWaitMs));
    return { events };
  } finally {
    releaseJob();
    await worker.close(true);
  }
}

async function handle(req: Req): Promise<Record<string, unknown>> {
  switch (req.op) {
    case 'connect':
      await Promise.all([...queues.values()].map((queue) => queue.disconnect()));
      queues.clear();
      schedulerQueues.clear();
      admin?.close();
      admin = undefined;
      connection = {
        host: String(req.host),
        port: Number(req.port),
        ...(req.token ? { token: String(req.token) } : {}),
      };
      return {};
    case 'add': {
      const opts = {
        ...((req.opts ?? {}) as Record<string, unknown>),
        ...(req.weight !== undefined ? { weight: req.weight } : {}),
      } as JobOptions;
      const job = await queueFor(String(req.queue)).add(String(req.name), req.data, opts);
      // Answer field is jobId: `id` is reserved for stdio correlation.
      return { jobId: job.id };
    }
    case 'addBulk': {
      const entries = (
        req.entries as Array<{
          name: string;
          data?: unknown;
          opts?: Record<string, unknown>;
          weight?: unknown;
        }>
      ).map((e) => {
        const opts = (e.weight !== undefined ? { ...(e.opts ?? {}), weight: e.weight } : e.opts) as
          JobOptions | undefined;
        return {
          name: e.name,
          data: e.data,
          ...(opts !== undefined ? { opts } : {}),
        };
      });
      const jobs = await queueFor(String(req.queue)).addBulk(entries);
      return { ids: jobs.map((j) => j.id) };
    }
    case 'addFlow': {
      const parentId = String(req.parentId);
      const childId = String(req.childId);
      const queue = String(req.queue);
      const producer = new FlowProducer({ connection });
      try {
        const node = await producer.add({
          name: 'parent',
          queueName: queue,
          data: { kind: 'parent' },
          opts: { jobId: parentId },
          children: [
            {
              name: 'child',
              queueName: queue,
              data: { kind: 'child' },
              opts: { jobId: childId },
            },
          ],
        });
        return { parentId: node.job.id, childId: node.children?.[0]?.job.id };
      } finally {
        await producer.close();
      }
    }
    case 'getJob': {
      // Any queue handle can look a job up by id; jobs are not queue-scoped here.
      const job = await queueFor('conf-lookup').getJob(String(req.jobId));
      return {
        job: job
          ? {
              id: job.id,
              name: job.name,
              data: job.data,
              stacktrace: job.stacktrace,
              ...(job.opts?.weight !== undefined ? { weight: job.opts.weight } : {}),
              ...(job.processedBy !== undefined ? { processedBy: job.processedBy } : {}),
            }
          : null,
      };
    }
    case 'getJobByCustomId': {
      const job = await brokerAdmin().getJobByCustomId(String(req.customId));
      return { job: job ? { id: job.id } : null };
    }
    case 'getState':
      return { state: await queueFor('conf-lookup').getJobState(String(req.jobId)) };
    case 'getResult': {
      const job = await queueFor('conf-lookup').getJob(String(req.jobId));
      if (job?.returnvalue !== undefined) return { result: job.returnvalue };
      const response = (await brokerAdmin().connection.call({
        cmd: 'GetResult',
        id: String(req.jobId),
      })) as { result?: unknown };
      return { result: response.result ?? null };
    }
    case 'count':
      return { count: await queueFor(String(req.queue)).countAsync() };
    case 'isPaused':
      return { paused: await queueFor(String(req.queue)).isPausedAsync() };
    case 'pause':
      await queueFor(String(req.queue)).pauseAsync();
      return {};
    case 'resume':
      await queueFor(String(req.queue)).resumeAsync();
      return {};
    case 'drain':
      return { count: await queueFor(String(req.queue)).drainAsync() };
    case 'promote':
      await queueFor('conf-lookup').promoteJob(String(req.jobId));
      return {};
    case 'upsertScheduler': {
      const repeat = req.repeat as {
        pattern?: string;
        every?: number;
        limit?: number;
        tz?: string;
        timezone?: string;
      };
      const repeatOpts = {
        ...(repeat.pattern !== undefined ? { pattern: repeat.pattern } : {}),
        ...(repeat.every !== undefined ? { every: repeat.every } : {}),
        ...(repeat.limit !== undefined ? { limit: repeat.limit } : {}),
        ...(repeat.tz !== undefined || repeat.timezone !== undefined
          ? { timezone: repeat.timezone ?? repeat.tz }
          : {}),
      };
      const template = (req.template ?? {}) as { name?: string; data?: unknown; opts?: object };
      const created = await queueFor(String(req.queue)).upsertJobScheduler(
        String(req.schedulerId),
        repeatOpts,
        template
      );
      if (!created) throw new Error(`upsertJobScheduler failed for ${String(req.schedulerId)}`);
      schedulerQueues.set(String(req.schedulerId), String(req.queue));
      return {};
    }
    case 'getScheduler':
      return {
        scheduler: await queueFor(
          schedulerQueues.get(String(req.schedulerId)) ?? 'conf-lookup'
        ).getJobScheduler(String(req.schedulerId)),
      };
    case 'removeScheduler':
      await queueFor(
        schedulerQueues.get(String(req.schedulerId)) ?? 'conf-lookup'
      ).removeJobScheduler(String(req.schedulerId));
      schedulerQueues.delete(String(req.schedulerId));
      return {};
    case 'waitForJob': {
      const result = await queueFor('conf-lookup').waitJobUntilFinished(
        String(req.jobId),
        null,
        Number(req.timeoutMs)
      );
      return { result: result ?? null };
    }
    case 'getDlqCount':
      return { count: (await queueFor(String(req.queue)).getDlqAsync()).length };
    case 'retryDlq':
      return { count: await queueFor(String(req.queue)).retryDlqAsync() };
    case 'hello': {
      const hello = (await brokerAdmin().hello()) as {
        protocolVersion?: number;
        capabilities?: string[];
      };
      return { protocolVersion: hello.protocolVersion, capabilities: hello.capabilities };
    }
    case 'process':
      await processUntil(req);
      return {};
    case 'observeLockRenewalFailed':
      return await observeLockRenewalFailed(req);
    case 'getJobStream': {
      const opts = {
        ...(req.afterSeq !== undefined ? { afterSeq: Number(req.afterSeq) } : {}),
        ...(req.limit !== undefined ? { limit: Number(req.limit) } : {}),
      };
      const snap = await queueFor(String(req.queue)).getJobStream(String(req.jobId), opts);
      return { ...snap };
    }
    case 'streamJob': {
      const opts = {
        ...(req.afterSeq !== undefined ? { afterSeq: Number(req.afterSeq) } : {}),
      };
      const events: unknown[] = [];
      for await (const ev of queueFor(String(req.queue)).streamJob(String(req.jobId), opts)) {
        events.push(ev);
      }
      return { events };
    }
    case 'close':
      await Promise.all([...queues.values()].map((queue) => queue.disconnect()));
      admin?.close();
      setTimeout(() => process.exit(0), 50);
      return {};
    default:
      throw new Error(`unknown op: ${req.op}`);
  }
}

const rl = createInterface({ input: process.stdin });
rl.on('line', (line) => {
  void (async () => {
    let req: Req;
    try {
      req = JSON.parse(line) as Req;
    } catch {
      return;
    }
    try {
      const result = await handle(req);
      process.stdout.write(`${JSON.stringify({ id: req.id, ok: true, ...result })}\n`);
    } catch (error) {
      process.stdout.write(
        `${JSON.stringify({ id: req.id, ok: false, error: error instanceof Error ? error.message : String(error) })}\n`
      );
    }
  })();
});
