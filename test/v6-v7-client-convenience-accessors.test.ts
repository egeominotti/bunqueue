import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  FlowProducer,
  JobScheduler,
  Queue,
  QueueEvents,
  QueueEventsProducer,
  SandboxedWorker,
  SpanKind,
  Worker,
  isJobScheduler,
  shutdownManager,
  type JobOptions,
  type Span,
  type Telemetry,
} from '../src/client';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { VERSION } from '../src/shared/version';

interface RecordedSpan {
  name: string;
  kind?: SpanKind;
  attrs: Record<string, unknown>;
  exceptions: unknown[];
  ended: boolean;
}

function createRealTelemetry() {
  const spans: RecordedSpan[] = [];
  let activeCtx: Record<string, string> = {};
  const telemetry: Telemetry<Record<string, string>> = {
    tracer: {
      startSpan(name, options) {
        const record: RecordedSpan = {
          name,
          kind: options?.kind,
          attrs: { ...(options?.attributes ?? {}) },
          exceptions: [],
          ended: false,
        };
        spans.push(record);
        const span: Span<Record<string, string>> = {
          setSpanOnContext: (ctx) => ({ ...ctx, span: name }),
          setAttribute: (k, v) => {
            record.attrs[k] = v;
          },
          setAttributes: (attrs) => Object.assign(record.attrs, attrs),
          addEvent: () => undefined,
          recordException: (err) => {
            record.exceptions.push(err);
          },
          end: () => {
            record.ended = true;
          },
        };
        return span;
      },
    },
    contextManager: {
      active: () => activeCtx,
      with: (ctx, fn) => {
        const prev = activeCtx;
        activeCtx = ctx;
        try {
          return fn();
        } finally {
          activeCtx = prev;
        }
      },
      getMetadataFromContext: (ctx) => JSON.stringify(ctx),
      fromMetadata: (ctx, meta) => ({ ...ctx, ...(JSON.parse(meta) as Record<string, string>) }),
    },
  };
  return { telemetry, spans };
}

function uniqueQueue(prefix: string): string {
  return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
}

async function startTcpBroker(): Promise<{
  port: number;
  close: () => Promise<void>;
}> {
  const dir = mkdtempSync(join(tmpdir(), 'bq-convenience-tcp-'));
  const manager = new QueueManager({ dataPath: join(dir, 'broker.db') });
  const server = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
  const port = server.server.port;
  return {
    port,
    close: async () => {
      server.stop();
      manager.shutdown();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

describe('BullMQ v6/v7 client convenience accessors and properties', () => {
  afterEach(() => {
    shutdownManager();
  });

  test('QueueEvents exposes opts, qualifiedName, closing, and trace()', async () => {
    const qName = uniqueQueue('qe-conv');
    const { telemetry, spans } = createRealTelemetry();
    const opts = { embedded: true, prefix: 'tenantA', telemetry };
    const events = new QueueEvents(qName, opts);
    const defaultEvents = new QueueEvents(qName, { embedded: true });

    try {
      expect(events.opts).toBe(opts);
      expect(events.qualifiedName).toBe(`tenantA:${qName}`);
      expect(defaultEvents.qualifiedName).toBe(`bull:${qName}`);
      expect(events.closing).toBeUndefined();

      const value = await events.trace(
        SpanKind.CONSUMER,
        'listen',
        qName,
        async (span, dstMeta) => {
          span?.setAttribute('qe.ok', true);
          expect(typeof dstMeta).toBe('string');
          expect(dstMeta).toContain('listen');
          return 'traced-qe';
        },
        JSON.stringify({ parent: 'p1' })
      );
      expect(value).toBe('traced-qe');
      expect(spans).toHaveLength(1);
      expect(spans[0]?.name).toBe(`listen ${qName}`);
      expect(spans[0]?.ended).toBe(true);
      expect(spans[0]?.attrs['qe.ok']).toBe(true);

      // Pass-through without telemetry
      expect(await defaultEvents.trace(SpanKind.INTERNAL, 'noop', qName, () => 123)).toBe(123);

      events.close();
      expect(events.closing).toBeInstanceOf(Promise);
      await events.closing;
      expect(events.isClosed).toBe(true);

      const discPromise = defaultEvents.disconnect();
      expect(defaultEvents.closing).toBeInstanceOf(Promise);
      await discPromise;
      expect(defaultEvents.isClosed).toBe(true);
    } finally {
      events.close();
      defaultEvents.close();
    }
  });

  test('QueueEventsProducer extends EventEmitter and exposes opts, qualifiedName, closing, trace()', async () => {
    const qName = uniqueQueue('qep-conv');
    const { telemetry, spans } = createRealTelemetry();
    const opts = { embedded: true, prefix: 'orgX', telemetry };
    const producer = new QueueEventsProducer(qName, opts);
    const defaultProducer = new QueueEventsProducer(qName, { embedded: true });

    try {
      expect(producer.opts).toBe(opts);
      expect(producer.qualifiedName).toBe(`orgX:${qName}`);
      expect(defaultProducer.qualifiedName).toBe(`bull:${qName}`);
      expect(producer.closing).toBeUndefined();

      const heard: string[] = [];
      producer.on('custom-local', (msg: string) => heard.push(msg));
      expect(producer.emit('custom-local', 'hello')).toBe(true);
      expect(heard).toEqual(['hello']);

      const traced = await producer.trace(SpanKind.PRODUCER, 'publish', qName, (span, dstMeta) => {
        span?.setAttribute('qep.ok', true);
        expect(dstMeta).toContain('publish');
        return 'ok';
      });
      expect(traced).toBe('ok');
      expect(spans).toHaveLength(1);
      expect(spans[0]?.ended).toBe(true);
      expect(spans[0]?.attrs['qep.ok']).toBe(true);

      const closeA = producer.close();
      const closeB = producer.close();
      expect(producer.closing).toBe(closeA);
      expect(closeB).toBe(closeA);
      await closeA;
      // Listeners cleared on close
      expect(producer.emit('custom-local', 'after-close')).toBe(false);
    } finally {
      await producer.close();
      await defaultProducer.close();
    }
  });

  test('Queue exposes token, jobsOpts, metaValues, and jobScheduler (embedded + TCP)', async () => {
    const qName = uniqueQueue('q-conv');
    const defaultJobOptions: JobOptions = { attempts: 4, priority: 2 };
    const q1 = new Queue(qName, {
      embedded: true,
      prefix: 'ns1',
      defaultJobOptions,
      streams: { events: { maxLen: 2500 } },
    });
    const q2 = new Queue(qName, { embedded: true });

    try {
      const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
      expect(q1.token).toMatch(uuidPattern);
      expect(q2.token).toMatch(uuidPattern);
      expect(q1.token).not.toBe(q2.token);

      expect(q1.jobsOpts).toEqual(defaultJobOptions);
      expect(q2.jobsOpts).toEqual({});

      expect(q1.metaValues).toEqual({
        'opts.maxLenEvents': 2500,
        version: `bunqueue:${VERSION}`,
      });
      expect(q2.metaValues).toEqual({
        'opts.maxLenEvents': 10000,
        version: `bunqueue:${VERSION}`,
      });

      const sched1 = await q1.jobScheduler;
      expect(isJobScheduler(sched1)).toBe(true);
      expect(sched1).toBeInstanceOf(JobScheduler);
      expect(sched1.qualifiedName).toBe(`ns1:${qName}`);
      expect(await q1.jobScheduler).toBe(sched1);

      await sched1.upsertJobScheduler(
        'q-sched',
        { every: 60_000 },
        { name: 'tick', data: { v: 1 } }
      );
      expect((await q1.getJobScheduler('q-sched'))?.id).toBe('q-sched');
      await sched1.removeJobScheduler('q-sched');

      // Externally closed scheduler is recreated cleanly on next access
      await sched1.close();
      const sched2 = await q1.jobScheduler;
      expect(sched2).not.toBe(sched1);
      expect(sched2.closing).toBeUndefined();

      // Closing Queue closes its cached JobScheduler and rejects further access
      q1.close();
      expect(sched2.closing).toBeInstanceOf(Promise);
      await expect(q1.jobScheduler).rejects.toThrow(/closed/i);
    } finally {
      q1.close();
      q2.close();
    }

    // Real TCP verification for Queue.jobScheduler
    const broker = await startTcpBroker();
    const tcpQueue = new Queue(uniqueQueue('q-tcp-conv'), {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port },
    });
    try {
      const tcpSched = await tcpQueue.jobScheduler;
      await tcpSched.upsertJobScheduler('tcp-s1', { every: 30_000 }, { name: 'ping', data: {} });
      expect((await tcpQueue.getJobScheduler('tcp-s1'))?.id).toBe('tcp-s1');
      await tcpSched.removeJobScheduler('tcp-s1');
      await tcpQueue.disconnect();
      expect(tcpSched.closing).toBeInstanceOf(Promise);
      await expect(tcpQueue.jobScheduler).rejects.toThrow(/closed/i);
    } finally {
      await tcpQueue.disconnect();
      await broker.close();
    }
  });

  test('Worker exposes qualifiedName, block timeouts, jobScheduler, runRetryDelay, and processJob()', async () => {
    const qName = uniqueQueue('w-conv');
    const queue = new Queue<{ n: number }, number>(qName, { embedded: true, prefix: 'team1' });
    const worker = new Worker<{ n: number }, number>(qName, async (job) => job.data.n * 10, {
      embedded: true,
      prefix: 'team1',
      autorun: false,
      runRetryDelay: 2500,
    });
    const defaultWorker = new Worker(uniqueQueue('w-default'), null, {
      embedded: true,
      autorun: false,
    });

    try {
      expect(worker.qualifiedName).toBe(`team1:${qName}`);
      expect(defaultWorker.qualifiedName).toStartWith('bull:w-default-');
      expect(worker.minimumBlockTimeout).toBe(0.001);
      expect(worker.maximumBlockTimeout).toBe(10);
      expect(worker.opts.runRetryDelay).toBe(2500);

      // Validation rejects invalid runRetryDelay
      expect(
        () =>
          new Worker(uniqueQueue('w-bad-retry'), null, {
            embedded: true,
            autorun: false,
            runRetryDelay: 0,
          })
      ).toThrow(/runRetryDelay/);
      expect(
        () =>
          new Worker(uniqueQueue('w-bad-retry-2'), null, {
            embedded: true,
            autorun: false,
            runRetryDelay: Number.NaN,
          })
      ).toThrow(/runRetryDelay/);

      // Worker.jobScheduler lifecycle
      const ws = await worker.jobScheduler;
      expect(isJobScheduler(ws)).toBe(true);
      expect(ws.qualifiedName).toBe(`team1:${qName}`);
      expect(await worker.jobScheduler).toBe(ws);
      await ws.upsertJobScheduler('w-sched', { every: 60_000 }, { name: 'check', data: { n: 1 } });
      expect((await queue.getJobScheduler('w-sched'))?.id).toBe('w-sched');
      await ws.removeJobScheduler('w-sched');

      // Worker.processJob with BullMQ () => true and () => false fetchNextCallback
      const j1 = await queue.add('calc', { n: 3 });
      const j2 = await queue.add('calc', { n: 7 });
      const j3 = await queue.add('calc', { n: 11 });
      const pulled1 = await worker.getNextJob();
      expect(pulled1 && String(pulled1.id)).toBe(j1.id);

      const fetchedNext = await worker.processJob(pulled1!, pulled1!.token, () => true);
      expect(await queue.getJobState(j1.id)).toBe('completed');
      expect(fetchedNext && String(fetchedNext.id)).toBe(j2.id);

      const noNext = await worker.processJob(fetchedNext!, fetchedNext!.token, () => false);
      expect(await queue.getJobState(j2.id)).toBe('completed');
      expect(noNext).toBeUndefined();

      // Async fetchNextCallback returning a ManualJob is preserved, and processor-less worker rejects
      const pulled3 = await worker.getNextJob();
      expect(pulled3 && String(pulled3.id)).toBe(j3.id);
      await expect(defaultWorker.processJob(pulled3!, pulled3!.token)).rejects.toThrow(
        /No process function/
      );
      const customRes = await worker.processJob(pulled3!, pulled3!.token, async () => undefined);
      expect(customRes).toBeUndefined();
      expect(await queue.getJobState(j3.id)).toBe('completed');

      // Closing worker closes cached JobScheduler and rejects further access
      await worker.close();
      expect(ws.closing).toBeInstanceOf(Promise);
      await expect(worker.jobScheduler).rejects.toThrow(/closed/i);
    } finally {
      await worker.close();
      await defaultWorker.close();
      queue.close();
    }

    // Real TCP verification for Worker.jobScheduler, Worker.processJob, and runRetryDelay
    const broker = await startTcpBroker();
    const tcpQName = uniqueQueue('w-tcp-conv');
    const tcpConn = { host: '127.0.0.1', port: broker.port, pingInterval: 0, poolSize: 2 };
    const tcpQueue = new Queue<{ n: number }, number>(tcpQName, {
      embedded: false,
      connection: tcpConn,
    });
    const seenInProc: Array<{ debounce?: { id: string; ttl: number }; snapDebounceId?: string }> =
      [];
    const tcpWorker = new Worker<{ n: number }, number>(
      tcpQName,
      async (job) => {
        seenInProc.push({
          debounce: job.opts.debounce,
          snapDebounceId: job.asJSONSandbox().debounceId,
        });
        return job.data.n + 1;
      },
      {
        embedded: false,
        connection: tcpConn,
        autorun: false,
        runRetryDelay: 75,
      }
    );
    try {
      const tcpSched = await tcpWorker.jobScheduler;
      await tcpSched.upsertJobScheduler(
        'wt-1',
        { every: 60_000 },
        { name: 'tick', data: { n: 1 } }
      );
      expect((await tcpQueue.getJobScheduler('wt-1'))?.id).toBe('wt-1');
      await tcpSched.removeJobScheduler('wt-1');

      const tj1 = await tcpQueue.add(
        't1',
        { n: 10 },
        { debounce: { id: 'db-tcp-manual-1', ttl: 5_000 } }
      );
      const tj2 = await tcpQueue.add('t2', { n: 20 });
      const pulled = await tcpWorker.getNextJob();
      expect(pulled && String(pulled.id)).toBe(tj1.id);
      expect(pulled?.debounceId).toBe('db-tcp-manual-1');
      expect(pulled?.debounceTtl).toBe(5_000);
      const next = await tcpWorker.processJob(pulled!, pulled!.token, async () => true);
      expect(seenInProc[0]).toEqual({
        debounce: { id: 'db-tcp-manual-1', ttl: 5_000 },
        snapDebounceId: 'db-tcp-manual-1',
      });
      expect(await tcpQueue.getJobState(tj1.id)).toBe('completed');
      expect(next && String(next.id)).toBe(tj2.id);
      await tcpWorker.processJob(next!, next!.token, () => false);
      expect(await tcpQueue.getJobState(tj2.id)).toBe('completed');
      await tcpWorker.close();
      expect(tcpSched.closing).toBeInstanceOf(Promise);

      // Active pull-error execution test for WorkerOptions.runRetryDelay (>= 300 ms vs 100 ms BASE_BACKOFF_MS)
      const errorTimes: number[] = [];
      const pullErrors: Array<Error & { consecutiveErrors?: number; context?: string }> = [];
      let resolveTwoErrors!: () => void;
      const twoErrorsSeen = new Promise<void>((resolve) => {
        resolveTwoErrors = resolve;
      });
      const retryWorker = new Worker('invalid queue/chars!', async () => 'ok', {
        embedded: false,
        connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
        autorun: false,
        runRetryDelay: 300,
      });
      try {
        retryWorker.on('error', (err) => {
          const pullErr = err as Error & { consecutiveErrors?: number; context?: string };
          if (pullErr.context !== 'pull') return;
          pullErrors.push(pullErr);
          errorTimes.push(performance.now());
          if (pullErrors.length === 2) {
            void retryWorker.close(true);
            resolveTwoErrors();
          }
        });
        void retryWorker.run();
        await twoErrorsSeen;
        expect(pullErrors.map((e) => e.consecutiveErrors)).toEqual([1, 2]);
        expect(pullErrors[0]?.context).toBe('pull');
        expect(errorTimes[1]! - errorTimes[0]!).toBeGreaterThanOrEqual(260);
      } finally {
        await retryWorker.close(true);
      }
    } finally {
      await tcpWorker.close();
      await tcpQueue.disconnect();
      await broker.close();
    }
  });

  test('FlowProducer exposes public opts and JobOptions accepts prevMillis & repeatJobKey', async () => {
    const flowOpts = { embedded: true, prefix: 'fp', defaultJobOptions: { attempts: 2 } };
    const fp = new FlowProducer(flowOpts);
    const defaultFp = new FlowProducer({ embedded: true });
    const q = new Queue(uniqueQueue('job-opts-conv'), { embedded: true });

    try {
      expect(fp.opts).toBe(flowOpts);
      expect(defaultFp.opts).toEqual({ embedded: true });

      const opts: JobOptions = {
        prevMillis: 1_700_000_000_000,
        repeatJobKey: 'sched:key:1',
      };
      const added = await q.add('rep-meta', { ok: true }, opts);
      expect(added.id).toBeTruthy();
    } finally {
      await fp.close();
      await defaultFp.close();
      q.close();
    }
  });

  test('SandboxedJob exposes finishedOn and debounceId inside real SandboxedWorker (embedded & TCP)', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-sandbox-conv-'));
    const procPath = join(dir, 'proc.ts');
    writeFileSync(
      procPath,
      `export default async function (job) {
  const snap = await job.asJSONSandbox();
  return {
    debounceId: job.debounceId,
    deduplicationId: job.deduplicationId,
    finishedOn: job.finishedOn,
    hasFinishedOnKey: 'finishedOn' in job,
    hasDebounceIdKey: 'debounceId' in job,
    snapDebounceId: snap.debounceId,
  };
}\n`
    );

    const qName = uniqueQueue('sb-conv');
    const queue = new Queue(qName, { embedded: true });
    const worker = new SandboxedWorker(qName, {
      processor: procPath,
      concurrency: 1,
      timeout: 10_000,
    });

    try {
      await worker.start();
      let result: Record<string, unknown> | undefined;
      worker.on('completed', (_job, res) => {
        result = res as Record<string, unknown>;
      });

      const job = await queue.add(
        'debounced-sandbox',
        { x: 1 },
        { debounce: { id: 'db-key-42', ttl: 5_000 } }
      );
      const deadline = Date.now() + 10_000;
      while (result === undefined && Date.now() < deadline) {
        await Bun.sleep(25);
      }

      expect(result).toBeDefined();
      expect(result?.debounceId).toBe('db-key-42');
      expect(result?.hasFinishedOnKey).toBe(true);
      expect(result?.hasDebounceIdKey).toBe(true);
      expect(result?.finishedOn).toBeUndefined();
      expect(result?.snapDebounceId).toBe('db-key-42');
      expect(await queue.getJobState(job.id)).toBe('completed');
      await worker.stop();

      // Also verify file-path Worker(qName, procPath) forwards debounceId & finishedOn in embedded mode
      let workerResult: Record<string, unknown> | undefined;
      const fileWorker = new Worker(qName, procPath, { embedded: true, concurrency: 1 });
      try {
        fileWorker.on('completed', (_j, res) => {
          workerResult = res as Record<string, unknown>;
        });
        const job2 = await queue.add(
          'debounced-worker-file',
          { x: 2 },
          { debounce: { id: 'db-file-99', ttl: 5_000 } }
        );
        const deadline2 = Date.now() + 10_000;
        while (workerResult === undefined && Date.now() < deadline2) {
          await Bun.sleep(25);
        }
        expect(workerResult?.debounceId).toBe('db-file-99');
        expect(workerResult?.hasFinishedOnKey).toBe(true);
        expect(workerResult?.finishedOn).toBeUndefined();
        expect(workerResult?.snapDebounceId).toBe('db-file-99');
        expect(await queue.getJobState(job2.id)).toBe('completed');
      } finally {
        await fileWorker.close();
      }

      // Real TCP verification for SandboxedWorker and file-path Worker(qName, procPath)
      const tcpBroker = await startTcpBroker();
      const tcpQName = uniqueQueue('sb-tcp-conv');
      const tcpConn = { host: '127.0.0.1', port: tcpBroker.port, pingInterval: 0 };
      const tcpQueue = new Queue(tcpQName, { embedded: false, connection: tcpConn });
      const tcpSbWorker = new SandboxedWorker(tcpQName, {
        processor: procPath,
        concurrency: 1,
        timeout: 10_000,
        connection: tcpConn,
      });
      try {
        await tcpSbWorker.start();
        let tcpSbRes: Record<string, unknown> | undefined;
        tcpSbWorker.on('completed', (_j, res) => {
          tcpSbRes = res as Record<string, unknown>;
        });
        const tcpJob1 = await tcpQueue.add(
          'debounced-tcp-sb',
          { x: 3 },
          { debounce: { id: 'db-tcp-sb-1', ttl: 5_000 } }
        );
        const dl1 = Date.now() + 10_000;
        while (tcpSbRes === undefined && Date.now() < dl1) {
          await Bun.sleep(25);
        }
        expect(tcpSbRes?.debounceId).toBe('db-tcp-sb-1');
        expect(tcpSbRes?.snapDebounceId).toBe('db-tcp-sb-1');
        expect(tcpSbRes?.hasFinishedOnKey).toBe(true);
        expect(tcpSbRes?.finishedOn).toBeUndefined();
        expect(await tcpQueue.getJobState(tcpJob1.id)).toBe('completed');
        await tcpSbWorker.stop();

        let tcpFwRes: Record<string, unknown> | undefined;
        const tcpFileWorker = new Worker(tcpQName, procPath, {
          embedded: false,
          connection: tcpConn,
          concurrency: 1,
        });
        try {
          tcpFileWorker.on('completed', (_j, res) => {
            tcpFwRes = res as Record<string, unknown>;
          });
          const tcpJob2 = await tcpQueue.add(
            'debounced-tcp-fw',
            { x: 4 },
            { debounce: { id: 'db-tcp-fw-2', ttl: 5_000 } }
          );
          const dl2 = Date.now() + 10_000;
          while (tcpFwRes === undefined && Date.now() < dl2) {
            await Bun.sleep(25);
          }
          expect(tcpFwRes?.debounceId).toBe('db-tcp-fw-2');
          expect(tcpFwRes?.snapDebounceId).toBe('db-tcp-fw-2');
          expect(tcpFwRes?.hasFinishedOnKey).toBe(true);
          expect(tcpFwRes?.finishedOn).toBeUndefined();
          expect(await tcpQueue.getJobState(tcpJob2.id)).toBe('completed');
        } finally {
          await tcpFileWorker.close();
        }
      } finally {
        await tcpSbWorker.stop();
        await tcpQueue.disconnect();
        await tcpBroker.close();
      }
    } finally {
      await worker.stop();
      queue.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
