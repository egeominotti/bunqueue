/**
 * Worker Processor & AckBatcher Internals Tests
 * Tests for processJob() and AckBatcher against real QueueManager + createTcpServer + TcpConnectionPool.
 */

import { describe, test, expect, afterEach } from 'bun:test';
import { EventEmitter } from 'events';
import { QueueManager } from '../src/application/queueManager';
import { closeAllSharedPools } from '../src/client';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { processJob, type ProcessorConfig } from '../src/client/worker/processor';
import { AckBatcher, type AckBatcherConfig } from '../src/client/worker/ackBatcher';
import type { Job as InternalJob } from '../src/domain/types/job';
import { shutdownManager } from '../src/client/manager';
import type { Job, Processor } from '../src/client/types';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

// ---------------------------------------------------------------------------
// Real TCP Broker Fixture Helpers
// ---------------------------------------------------------------------------

interface TcpFixture {
  qm: QueueManager;
  server: TcpServer;
  proxy: RealTcpFaultProxy;
  pool: TcpConnectionPool;
  close(): void;
}

const fixtures: TcpFixture[] = [];
const activeBatchers: AckBatcher[] = [];

function startFixture(
  onRequest?: (cmd: string, payload: Record<string, unknown>) => ProxyAction
): TcpFixture {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: onRequest ? (cmd, payload) => onRequest(cmd, payload) : undefined,
  });
  const pool = new TcpConnectionPool({
    host: '127.0.0.1',
    port: proxy.port,
    poolSize: 1,
    pingInterval: 0,
    commandTimeout: 30_000,
  });
  const fixture: TcpFixture = {
    qm,
    server,
    proxy,
    pool,
    close() {
      pool.close();
      proxy.stop();
      server.stop();
      qm.shutdown();
    },
  };
  fixtures.push(fixture);
  return fixture;
}

function trackBatcher(batcher: AckBatcher): AckBatcher {
  activeBatchers.push(batcher);
  return batcher;
}

async function pushAndPullJob(
  qm: QueueManager,
  overrides: Partial<{
    queue: string;
    name: string;
    data: unknown;
    priority: number;
    maxAttempts: number;
  }> = {}
): Promise<InternalJob> {
  const queue = overrides.queue ?? 'test-q';
  await qm.push(queue, {
    name: overrides.name,
    data: overrides.data ?? { name: 'send', email: 'test@test.com' },
    priority: overrides.priority ?? 0,
    maxAttempts: overrides.maxAttempts,
  });
  const pulled = await qm.pull(queue, 0);
  if (!pulled) throw new Error(`Failed to pull job from ${queue}`);
  return pulled;
}

async function pushAndPullWithLock(
  qm: QueueManager,
  overrides: Partial<{ queue: string; name: string; data: unknown }> = {}
): Promise<{ job: InternalJob; token: string }> {
  const queue = overrides.queue ?? 'test-q';
  await qm.push(queue, {
    name: overrides.name,
    data: overrides.data ?? { name: 'send', email: 'test@test.com' },
  });
  const { job, token } = await qm.pullWithLock(queue, 'worker-1', 0);
  if (!job || !token) throw new Error(`Failed to pull locked job from ${queue}`);
  return { job, token };
}

async function pushAndPullBatch(
  qm: QueueManager,
  queue: string,
  count: number
): Promise<InternalJob[]> {
  const chunkSize = 1_000;
  for (let offset = 0; offset < count; offset += chunkSize) {
    const size = Math.min(chunkSize, count - offset);
    const inputs = Array.from({ length: size }, (_, i) => ({
      data: { i: offset + i },
    }));
    await qm.pushBatch(queue, inputs);
  }
  const pulled: InternalJob[] = [];
  while (pulled.length < count) {
    const batch = await qm.pullBatch(queue, Math.min(chunkSize, count - pulled.length), 0);
    if (batch.length === 0) break;
    pulled.push(...batch);
  }
  if (pulled.length !== count) {
    throw new Error(`Expected ${count} pulled jobs, got ${pulled.length}`);
  }
  return pulled;
}

function makeConfig<T = unknown, R = unknown>(
  fixture: TcpFixture,
  processor: Processor<T, R>,
  overrides: Partial<ProcessorConfig<T, R>> = {}
): ProcessorConfig<T, R> {
  const ackBatcher =
    overrides.ackBatcher ??
    trackBatcher(
      new AckBatcher({
        batchSize: 10,
        interval: 20,
        embedded: false,
      })
    );
  ackBatcher.setTcp(overrides.tcp ?? fixture.pool);

  return {
    name: 'test-q',
    processor,
    embedded: false,
    tcp: fixture.pool,
    ackBatcher,
    emitter: new EventEmitter(),
    token: undefined,
    ...overrides,
  };
}

afterEach(() => {
  while (activeBatchers.length > 0) {
    activeBatchers.pop()!.stop();
  }
  while (fixtures.length > 0) {
    fixtures.pop()!.close();
  }
  closeAllSharedPools();
  shutdownManager();
});

// ---------------------------------------------------------------------------
// processJob tests
// ---------------------------------------------------------------------------

describe('processJob', () => {
  test('should process a single job and emit completed', async () => {
    const fixture = startFixture();
    const events: string[] = [];
    const emitter = new EventEmitter();
    emitter.on('active', () => events.push('active'));
    emitter.on('completed', () => events.push('completed'));

    const processor: Processor<unknown, string> = async () => 'done';
    const config = makeConfig(fixture, processor, { emitter });
    const job = await pushAndPullJob(fixture.qm);

    await processJob(job, config);

    expect(events).toEqual(['active', 'completed']);
    expect(await fixture.qm.getJobState(job.id)).toBe('completed');
  });

  test('should pass return value to completed event', async () => {
    const fixture = startFixture();
    let capturedResult: unknown = undefined;
    const emitter = new EventEmitter();
    emitter.on('completed', (_job: Job, result: unknown) => {
      capturedResult = result;
    });

    const processor: Processor<unknown, { ok: boolean }> = async () => ({ ok: true });
    const config = makeConfig(fixture, processor, { emitter });
    const job = await pushAndPullJob(fixture.qm);

    await processJob(job, config);

    expect(capturedResult).toEqual({ ok: true });
    expect(fixture.qm.getResult(job.id)).toEqual({ ok: true });
  });

  test('should set returnvalue on the public job object', async () => {
    const fixture = startFixture();
    let capturedJob: Job | undefined;
    const emitter = new EventEmitter();
    emitter.on('completed', (job: Job) => {
      capturedJob = job;
    });

    const processor: Processor<unknown, number> = async () => 42;
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(await pushAndPullJob(fixture.qm), config);

    expect(capturedJob).toBeDefined();
    expect(capturedJob!.returnvalue).toBe(42);
  });

  test('should pass a Job with correct id, queueName and data to the processor', async () => {
    const fixture = startFixture();
    let receivedJob: Job | undefined;

    const processor: Processor<{ email: string }, void> = async (job) => {
      receivedJob = job as unknown as Job;
    };

    const internal = await pushAndPullJob(fixture.qm, {
      data: { name: 'send', email: 'hello@world.com' },
    });
    const config = makeConfig(fixture, processor);

    await processJob(internal, config);

    expect(receivedJob).toBeDefined();
    expect(receivedJob!.id).toBe(String(internal.id));
    expect(receivedJob!.queueName).toBe('test-q');
    expect(receivedJob!.data).toEqual({ name: 'send', email: 'hello@world.com' });
    expect((receivedJob!.data as { email: string }).email).toBe('hello@world.com');
  });

  test('should use the authoritative job name without consuming data.name', async () => {
    const fixture = startFixture();
    let receivedJob: Job | undefined;
    const processor: Processor<unknown, void> = async (job) => {
      receivedJob = job as unknown as Job;
    };

    const internal = await pushAndPullJob(fixture.qm, {
      name: 'my-task',
      data: { name: 'user-visible-name', payload: 1 },
    });
    const config = makeConfig(fixture, processor);

    await processJob(internal, config);

    expect(receivedJob!.name).toBe('my-task');
    expect(receivedJob!.data).toEqual({ name: 'user-visible-name', payload: 1 });
  });

  test('should default job name to "default" when data has no name', async () => {
    const fixture = startFixture();
    let receivedJob: Job | undefined;
    const processor: Processor<unknown, void> = async (job) => {
      receivedJob = job as unknown as Job;
    };

    const internal = await pushAndPullJob(fixture.qm, { data: { payload: 1 } });
    const config = makeConfig(fixture, processor);

    await processJob(internal, config);

    expect(receivedJob!.name).toBe('default');
  });

  test('should emit failed when processor throws an Error', async () => {
    const fixture = startFixture();
    let failedErr: Error | undefined;
    let failedJob: Job | undefined;
    const emitter = new EventEmitter();
    emitter.on('failed', (job: Job, err: Error) => {
      failedJob = job;
      failedErr = err;
    });

    const processor: Processor<unknown, void> = async () => {
      throw new Error('boom');
    };
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(await pushAndPullJob(fixture.qm, { maxAttempts: 1 }), config);

    expect(failedErr).toBeDefined();
    expect(failedErr!.message).toBe('boom');
    expect(failedJob).toBeDefined();
  });

  test('should set failedReason on the job when processor throws', async () => {
    const fixture = startFixture();
    let failedJob: Job | undefined;
    const emitter = new EventEmitter();
    emitter.on('failed', (job: Job) => {
      failedJob = job;
    });

    const processor: Processor<unknown, void> = async () => {
      throw new Error('something went wrong');
    };
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(await pushAndPullJob(fixture.qm, { maxAttempts: 1 }), config);

    expect(failedJob!.failedReason).toBe('something went wrong');
  });

  test('should handle non-Error thrown values by wrapping them', async () => {
    const fixture = startFixture();
    let failedErr: Error | undefined;
    const emitter = new EventEmitter();
    emitter.on('failed', (_job: Job, err: Error) => {
      failedErr = err;
    });

    const processor: Processor<unknown, void> = async () => {
      throw 'string-error';
    };
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(await pushAndPullJob(fixture.qm, { maxAttempts: 1 }), config);

    expect(failedErr).toBeInstanceOf(Error);
    expect(failedErr!.message).toBe('string-error');
  });

  test('should not emit completed when processor throws', async () => {
    const fixture = startFixture();
    const events: string[] = [];
    const emitter = new EventEmitter();
    emitter.on('completed', () => events.push('completed'));
    emitter.on('failed', () => events.push('failed'));

    const processor: Processor<unknown, void> = async () => {
      throw new Error('fail');
    };
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(await pushAndPullJob(fixture.qm, { maxAttempts: 1 }), config);

    expect(events).toEqual(['failed']);
    expect(events).not.toContain('completed');
  });

  test('should send FAIL command via TCP when processor throws', async () => {
    const fixture = startFixture();
    const emitter = new EventEmitter();
    emitter.on('failed', () => {});

    const processor: Processor<unknown, void> = async () => {
      throw new Error('kaboom');
    };
    const config = makeConfig(fixture, processor, { emitter, embedded: false });
    const job = await pushAndPullJob(fixture.qm, { maxAttempts: 1 });

    await processJob(job, config);

    const failCmd = fixture.proxy.commands.find((c) => c.cmd === 'FAIL')?.payload;
    expect(failCmd).toBeDefined();
    expect(failCmd!.error).toBe('kaboom');
    expect(await fixture.qm.getJobState(job.id)).toBe('failed');
  });

  test('should include token in FAIL command when provided', async () => {
    const fixture = startFixture();
    const emitter = new EventEmitter();
    emitter.on('failed', () => {});

    const { job, token } = await pushAndPullWithLock(fixture.qm);
    const processor: Processor<unknown, void> = async () => {
      throw new Error('err');
    };
    const config = makeConfig(fixture, processor, { emitter, token });

    await processJob(job, config);

    const failCmd = fixture.proxy.commands.find((c) => c.cmd === 'FAIL')?.payload;
    expect(failCmd).toBeDefined();
    expect(failCmd!.token).toBe(token);
  });

  test('should emit error event when FAIL command itself fails', async () => {
    const fixture = startFixture((cmd) =>
      cmd === 'FAIL' ? { reply: { ok: false, error: 'tcp-down' } } : 'forward'
    );
    const emitter = new EventEmitter();
    let errorEvent: Error | undefined;
    emitter.on('error', (err: Error) => {
      errorEvent = err;
    });
    emitter.on('failed', () => {});

    const processor: Processor<unknown, void> = async () => {
      throw new Error('original');
    };
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(await pushAndPullJob(fixture.qm), config);

    expect(errorEvent).toBeDefined();
    expect(errorEvent!.message).toBe('tcp-down');
  });

  test('should emit progress event when updateProgress is called', async () => {
    const fixture = startFixture();
    let progressValue: number | undefined;
    const emitter = new EventEmitter();
    emitter.on('progress', (_job: Job, progress: number) => {
      progressValue = progress;
    });

    const processor: Processor<unknown, void> = async (job) => {
      await job.updateProgress(75);
    };
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(await pushAndPullJob(fixture.qm), config);

    expect(progressValue).toBe(75);
  });

  test('should send Progress command via TCP when updateProgress is called', async () => {
    const fixture = startFixture();

    const processor: Processor<unknown, void> = async (job) => {
      await job.updateProgress(50, 'halfway');
    };
    const config = makeConfig(fixture, processor);

    await processJob(await pushAndPullJob(fixture.qm), config);

    const progressCmd = fixture.proxy.commands.find((c) => c.cmd === 'Progress')?.payload;
    expect(progressCmd).toBeDefined();
    expect(progressCmd!.progress).toBe(50);
    expect(progressCmd!.message).toBe('halfway');
  });

  test('should emit progress event with the correct job reference', async () => {
    const fixture = startFixture();
    let progressJob: Job | undefined;
    const emitter = new EventEmitter();
    emitter.on('progress', (job: Job) => {
      progressJob = job;
    });

    const internal = await pushAndPullJob(fixture.qm);
    const processor: Processor<unknown, void> = async (job) => {
      await job.updateProgress(50);
    };
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(internal, config);

    expect(progressJob).toBeDefined();
    expect(progressJob!.id).toBe(String(internal.id));
  });

  test('should allow concurrent processJob calls to run in parallel', async () => {
    const fixture = startFixture();
    const order: number[] = [];
    const processor: Processor<{ idx: number }, number> = async (job) => {
      const idx = (job.data as { idx: number }).idx;
      await Bun.sleep(idx === 0 ? 100 : 10);
      order.push(idx);
      return idx;
    };

    const config = makeConfig(fixture, processor);
    const job0 = await pushAndPullJob(fixture.qm, { data: { name: 'task', idx: 0 } });
    const job1 = await pushAndPullJob(fixture.qm, { data: { name: 'task', idx: 1 } });

    await Promise.all([processJob(job0, config), processJob(job1, config)]);

    expect(order[0]).toBe(1);
    expect(order[1]).toBe(0);
  });

  test('should emit active event before processor runs', async () => {
    const fixture = startFixture();
    const events: string[] = [];
    const emitter = new EventEmitter();
    emitter.on('active', () => events.push('active'));

    const processor: Processor<unknown, void> = async () => {
      events.push('processing');
    };
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(await pushAndPullJob(fixture.qm), config);

    expect(events[0]).toBe('active');
    expect(events[1]).toBe('processing');
  });

  test('should queue ack with token via ackBatcher in TCP mode', async () => {
    const fixture = startFixture();
    const { job, token } = await pushAndPullWithLock(fixture.qm);
    const ackBatcher = trackBatcher(
      new AckBatcher({
        batchSize: 1,
        interval: 50,
        embedded: false,
      })
    );
    ackBatcher.setTcp(fixture.pool);

    const emitter = new EventEmitter();
    const processor: Processor<unknown, string> = async () => 'ok';
    const config = makeConfig(fixture, processor, {
      emitter,
      ackBatcher,
      token,
    });

    await processJob(job, config);

    const ackb = fixture.proxy.commands.find((c) => c.cmd === 'ACKB')?.payload;
    expect(ackb).toBeDefined();
    expect(ackb!.tokens).toEqual([token]);
    expect(await fixture.qm.getJobState(job.id)).toBe('completed');
  });

  test('should support synchronous processor functions', async () => {
    const fixture = startFixture();
    let completed = false;
    const emitter = new EventEmitter();
    emitter.on('completed', () => {
      completed = true;
    });

    const processor: Processor<unknown, number> = () => 99;
    const config = makeConfig(fixture, processor, { emitter });

    await processJob(await pushAndPullJob(fixture.qm), config);

    expect(completed).toBe(true);
  });

  test('should send AddLog command via TCP when job.log is called', async () => {
    const fixture = startFixture();

    const processor: Processor<unknown, void> = async (job) => {
      await job.log('step 1 complete');
    };
    const config = makeConfig(fixture, processor);
    const job = await pushAndPullJob(fixture.qm);

    await processJob(job, config);

    const logCmd = fixture.proxy.commands.find((c) => c.cmd === 'AddLog')?.payload;
    expect(logCmd).toBeDefined();
    expect(logCmd!.message).toBe('step 1 complete');
    expect(fixture.qm.getLogs(job.id).map((l) => l.message)).toEqual(['step 1 complete']);
  });

  test('should handle job data without name field gracefully', async () => {
    const fixture = startFixture();
    let receivedJob: Job | undefined;
    const processor: Processor<unknown, string> = async (job) => {
      receivedJob = job as unknown as Job;
      return 'ok';
    };

    const internal = await pushAndPullJob(fixture.qm, { data: { foo: 'bar' } });
    const config = makeConfig(fixture, processor);

    await processJob(internal, config);

    expect(receivedJob).toBeDefined();
    expect(receivedJob!.name).toBe('default');
  });
});

// ---------------------------------------------------------------------------
// AckBatcher tests
// ---------------------------------------------------------------------------

describe('AckBatcher', () => {
  function makeTcpBatcher(fixture: TcpFixture, opts: Partial<AckBatcherConfig> = {}): AckBatcher {
    const batcher = trackBatcher(
      new AckBatcher({
        batchSize: opts.batchSize ?? 5,
        interval: opts.interval ?? 50,
        embedded: false,
        maxRetries: opts.maxRetries ?? 0,
        retryDelayMs: opts.retryDelayMs ?? 10,
      })
    );
    batcher.setTcp(fixture.pool);
    return batcher;
  }

  test('should accumulate acks and flush them', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 3 });
    const jobs = await pushAndPullBatch(fixture.qm, 'ack-q', 3);
    const ids = jobs.map((j) => String(j.id));

    await Promise.all([
      batcher.queue(ids[0], 'r1'),
      batcher.queue(ids[1], 'r2'),
      batcher.queue(ids[2], 'r3'),
    ]);

    const ackb = fixture.proxy.commands.find((c) => c.cmd === 'ACKB')?.payload;
    expect(ackb?.ids).toEqual(ids);
    for (const j of jobs) {
      expect(await fixture.qm.getJobState(j.id)).toBe('completed');
    }
  });

  test('should flush immediately when batch size is reached', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 2 });
    const jobs = await pushAndPullBatch(fixture.qm, 'ack-q', 2);

    await Promise.all([batcher.queue(String(jobs[0].id), 1), batcher.queue(String(jobs[1].id), 2)]);

    const ackbCommands = fixture.proxy.commands.filter((c) => c.cmd === 'ACKB');
    expect(ackbCommands.length).toBe(1);
  });

  test('should flush after interval even if batch size not reached', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 100, interval: 30 });
    const [job] = await pushAndPullBatch(fixture.qm, 'ack-q', 1);

    await batcher.queue(String(job.id), 'result');

    expect(fixture.proxy.commands.some((c) => c.cmd === 'ACKB')).toBe(true);
    expect(await fixture.qm.getJobState(job.id)).toBe('completed');
  });

  test('should send all items in a single batch with their results', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 3 });
    const jobs = await pushAndPullBatch(fixture.qm, 'ack-q', 3);

    await Promise.all([
      batcher.queue(String(jobs[0].id), { status: 'ok' }),
      batcher.queue(String(jobs[1].id), null),
      batcher.queue(String(jobs[2].id), 42),
    ]);

    const ackb = fixture.proxy.commands.find((c) => c.cmd === 'ACKB')?.payload;
    expect(ackb?.results).toEqual([{ status: 'ok' }, null, 42]);
    expect(fixture.qm.getResult(jobs[0].id)).toEqual({ status: 'ok' });
    expect(fixture.qm.getResult(jobs[2].id)).toBe(42);
  });

  test('should forward lock tokens in the batch', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 2 });
    const locked = await pushAndPullWithLock(fixture.qm, { queue: 'ack-tok-q' });
    const unlocked = await pushAndPullJob(fixture.qm, { queue: 'ack-tok-q' });

    await Promise.all([
      batcher.queue(String(locked.job.id), 'r1', locked.token),
      batcher.queue(String(unlocked.id), 'r2'),
    ]);

    const ackb = fixture.proxy.commands.find((c) => c.cmd === 'ACKB')?.payload;
    expect(ackb?.tokens).toEqual([locked.token, '']);
  });

  test('should be a no-op when flushing with no pending acks', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture);

    await batcher.flush();

    expect(fixture.proxy.commands).toEqual([]);
  });

  test('hasPending should reflect queued items', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 100, interval: 5000 });
    const [job] = await pushAndPullBatch(fixture.qm, 'ack-q', 1);

    expect(batcher.hasPending()).toBe(false);

    const p = batcher.queue(String(job.id), 'r1');
    expect(batcher.hasPending()).toBe(true);

    await batcher.flush();
    await p;

    expect(batcher.hasPending()).toBe(false);
  });

  test('stop should clear pending acks and timer', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 100, interval: 5000 });

    const r1 = batcher.queue('j1', 'r1').catch((e: Error) => e);
    const r2 = batcher.queue('j2', 'r2').catch((e: Error) => e);

    expect(batcher.hasPending()).toBe(true);

    batcher.stop();

    expect(batcher.hasPending()).toBe(false);
    const [e1, e2] = await Promise.all([r1, r2]);
    expect(e1 instanceof Error ? e1.message : '').toBe('AckBatcher stopped');
    expect(e2 instanceof Error ? e2.message : '').toBe('AckBatcher stopped');
  });

  test('stop should reject in-flight retries', async () => {
    const fixture = startFixture((cmd) =>
      cmd === 'ACKB' ? { reply: { ok: false, error: 'transient fail' } } : 'forward'
    );
    const batcher = makeTcpBatcher(fixture, { batchSize: 1, maxRetries: 5, retryDelayMs: 50 });
    const [job] = await pushAndPullBatch(fixture.qm, 'ack-q', 1);

    const p = batcher.queue(String(job.id), 'r1');

    await Bun.sleep(25);
    batcher.stop();

    await expect(p).rejects.toThrow('AckBatcher stopped');
  });

  test('should retry on failure and succeed on later attempt', async () => {
    let attempts = 0;
    const fixture = startFixture((cmd) => {
      if (cmd === 'ACKB') {
        attempts++;
        if (attempts < 3) return { reply: { ok: false, error: 'transient' } };
      }
      return 'forward';
    });
    const batcher = makeTcpBatcher(fixture, { batchSize: 1, maxRetries: 3, retryDelayMs: 10 });
    const [job] = await pushAndPullBatch(fixture.qm, 'ack-q', 1);

    await batcher.queue(String(job.id), 'r1');

    expect(attempts).toBe(3);
    expect(await fixture.qm.getJobState(job.id)).toBe('completed');
  });

  test('should reject all items in batch after exhausting retries', async () => {
    const fixture = startFixture((cmd) =>
      cmd === 'ACKB' ? { reply: { ok: false, error: 'persistent' } } : 'forward'
    );
    const batcher = makeTcpBatcher(fixture, { batchSize: 2, maxRetries: 1, retryDelayMs: 10 });
    const jobs = await pushAndPullBatch(fixture.qm, 'ack-q', 2);

    const p1 = batcher.queue(String(jobs[0].id), 'r1');
    const p2 = batcher.queue(String(jobs[1].id), 'r2');

    let err1: Error | undefined;
    let err2: Error | undefined;
    try {
      await p1;
    } catch (e) {
      err1 = e as Error;
    }
    try {
      await p2;
    } catch (e) {
      err2 = e as Error;
    }

    expect(err1).toBeDefined();
    expect(err1!.message).toBe('persistent');
    expect(err2).toBeDefined();
    expect(err2!.message).toBe('persistent');
  });

  test('should treat non-ok response as failure', async () => {
    const fixture = startFixture((cmd) =>
      cmd === 'ACKB' ? { reply: { ok: false, error: 'server error' } } : 'forward'
    );
    const batcher = makeTcpBatcher(fixture, { batchSize: 1, maxRetries: 0 });
    const [job] = await pushAndPullBatch(fixture.qm, 'ack-q', 1);

    await expect(batcher.queue(String(job.id), 'r1')).rejects.toThrow('server error');
  });

  test('should apply backpressure (not drop) when buffer overflows', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: server.server.port,
      poolSize: 1,
      pingInterval: 0,
      commandTimeout: 30_000,
    });
    const batcher = trackBatcher(
      new AckBatcher({
        batchSize: 100_000,
        interval: 60_000,
        embedded: false,
        maxRetries: 0,
      })
    );
    batcher.setTcp(pool);

    try {
      await pool.connect();
      const jobs = await pushAndPullBatch(qm, 'overflow-bp-q', 10_001);
      const ids = jobs.map((j) => String(j.id));

      const rejected: string[] = [];
      const promises: Array<Promise<unknown>> = [];

      for (let i = 0; i < 10_000; i++) {
        promises.push(
          batcher.queue(ids[i], null).catch(() => {
            rejected.push(ids[i]);
          })
        );
      }

      // Queue one more to trigger overflow -> backpressure flush, no drop.
      promises.push(batcher.queue(ids[10_000], null).catch(() => rejected.push(ids[10_000])));

      for (let i = 0; i < 5; i++) {
        await batcher.waitForInFlight();
        await batcher.flush();
      }
      await Promise.allSettled(promises);

      expect(rejected.length).toBe(0);
      expect(qm.getStats().completed).toBe(10_001);
      expect(await qm.getJobState(jobs[0].id)).toBe('completed');
      expect(await qm.getJobState(jobs[10_000].id)).toBe('completed');
    } finally {
      batcher.stop();
      pool.close();
      server.stop();
      qm.shutdown();
    }
  }, 30_000);

  test('waitForInFlight should resolve immediately when no flushes in progress', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture);

    await batcher.waitForInFlight();
  });

  test('waitForInFlight should wait for pending flush to complete', async () => {
    const fixture = startFixture((cmd) => (cmd === 'ACKB' ? { delayMs: 80 } : 'forward'));
    await fixture.pool.connect();
    const batcher = makeTcpBatcher(fixture, { batchSize: 1 });
    const [job] = await pushAndPullBatch(fixture.qm, 'ack-q', 1);

    const ackPromise = batcher.queue(String(job.id), 'r1');

    await Bun.sleep(15);

    let waited = false;
    const waitPromise = batcher.waitForInFlight().then(() => {
      waited = true;
    });

    await Bun.sleep(10);
    expect(waited).toBe(false);

    await Promise.all([waitPromise, ackPromise]);
    expect(waited).toBe(true);
    expect(await fixture.qm.getJobState(job.id)).toBe('completed');
  });

  test('should work in embedded mode with empty flush', async () => {
    const batcher = trackBatcher(
      new AckBatcher({
        batchSize: 10,
        interval: 50,
        embedded: true,
      })
    );

    await batcher.flush();

    expect(batcher.hasPending()).toBe(false);
  });

  test('should handle multiple sequential batches', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 2 });
    const jobs = await pushAndPullBatch(fixture.qm, 'ack-q', 4);
    const ids = jobs.map((j) => String(j.id));

    await Promise.all([batcher.queue(ids[0], 1), batcher.queue(ids[1], 2)]);
    await Promise.all([batcher.queue(ids[2], 3), batcher.queue(ids[3], 4)]);

    const batches = fixture.proxy.commands
      .filter((c) => c.cmd === 'ACKB')
      .map((c) => c.payload.ids as string[]);
    expect(batches.length).toBe(2);
    expect(batches[0]).toEqual([ids[0], ids[1]]);
    expect(batches[1]).toEqual([ids[2], ids[3]]);
  });

  test('should send correct ACKB command format', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 2 });
    const first = await pushAndPullWithLock(fixture.qm, { queue: 'ack-fmt-q' });
    const second = await pushAndPullWithLock(fixture.qm, { queue: 'ack-fmt-q' });

    await Promise.all([
      batcher.queue(String(first.job.id), { result: 'a' }, first.token),
      batcher.queue(String(second.job.id), { result: 'b' }, second.token),
    ]);

    const capturedCmd = fixture.proxy.commands.find((c) => c.cmd === 'ACKB')?.payload;
    expect(capturedCmd).toBeDefined();
    expect(capturedCmd!.cmd).toBe('ACKB');
    expect(capturedCmd!.ids).toEqual([String(first.job.id), String(second.job.id)]);
    expect(capturedCmd!.results).toEqual([{ result: 'a' }, { result: 'b' }]);
    expect(capturedCmd!.tokens).toEqual([first.token, second.token]);
  });

  test('should not create multiple timers for sub-batch queues', async () => {
    const fixture = startFixture();
    const batcher = makeTcpBatcher(fixture, { batchSize: 10, interval: 30 });
    const jobs = await pushAndPullBatch(fixture.qm, 'ack-q', 3);

    await Promise.all([
      batcher.queue(String(jobs[0].id), 1),
      batcher.queue(String(jobs[1].id), 2),
      batcher.queue(String(jobs[2].id), 3),
    ]);

    const ackbCount = fixture.proxy.commands.filter((c) => c.cmd === 'ACKB').length;
    expect(ackbCount).toBe(1);
  });

  test('setTcp should update the TCP connection', async () => {
    const firstFixture = startFixture();
    const secondFixture = startFixture();
    const batcher = trackBatcher(
      new AckBatcher({
        batchSize: 1,
        interval: 50,
        embedded: false,
      })
    );

    const [job1] = await pushAndPullBatch(firstFixture.qm, 'ack-q', 1);
    batcher.setTcp(firstFixture.pool);
    await batcher.queue(String(job1.id), 'r1');
    expect(firstFixture.proxy.commands.some((c) => c.cmd === 'ACKB')).toBe(true);
    expect(await firstFixture.qm.getJobState(job1.id)).toBe('completed');

    const [job2] = await pushAndPullBatch(secondFixture.qm, 'ack-q', 1);
    batcher.setTcp(secondFixture.pool);
    await batcher.queue(String(job2.id), 'r2');
    expect(secondFixture.proxy.commands.some((c) => c.cmd === 'ACKB')).toBe(true);
    expect(await secondFixture.qm.getJobState(job2.id)).toBe('completed');
  });
});
