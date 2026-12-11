/**
 * BullMQ Parity Block 5 — FlowProducerOptions, root-node deduplication/debounce,
 * QueueEvents (autorun/run, job-scoped listeners, added/cleaned/deduplicated/retries-exhausted, off),
 * and QueueEventsProducer (PublishEvent).
 * Covers both embedded/SQLite and real TCP broker modes.
 */
import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import {
  FlowProducer,
  Queue,
  QueueEvents,
  QueueEventsProducer,
  Worker,
  closeAllSharedPools,
  shutdownManager,
} from '../src/client';

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  timeoutMs = 10_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error('Timed out waiting for condition');
}

async function withMode<T>(
  mode: 'embedded' | 'tcp',
  run: (ctx: {
    dbPath: string;
    port: number;
    connOpts: () => {
      embedded: boolean;
      dataPath?: string;
      connection?: { host: string; port: number; poolSize: number };
    };
  }) => Promise<T>
): Promise<T> {
  shutdownManager();
  closeAllSharedPools();
  const dir = mkdtempSync(join(tmpdir(), `bq-b5-fe-${mode}-`));
  const dbPath = join(dir, 'q.db');
  let manager: QueueManager | null = null;
  let server: TcpServer | null = null;
  try {
    if (mode === 'tcp') {
      manager = new QueueManager({ dataPath: dbPath });
      server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    }
    const port = server?.server.port ?? 0;
    return await run({
      dbPath,
      port,
      connOpts: () =>
        mode === 'embedded'
          ? { embedded: true, dataPath: dbPath }
          : { embedded: false, connection: { host: '127.0.0.1', port, poolSize: 1 } },
    });
  } finally {
    server?.stop();
    manager?.shutdown();
    closeAllSharedPools();
    shutdownManager();
    rmSync(dir, { recursive: true, force: true });
  }
}

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`BullMQ Parity Block 5: FlowProducer & QueueEvents (${mode})`, () => {
    test('FlowProducerOptions (prefix, defaultJobOptions) and atomic root-node deduplication without duplicate children', async () => {
      await withMode(mode, async ({ connOpts }) => {
        const flow = new FlowProducer({
          ...connOpts(),
          prefix: 'app:',
          defaultJobOptions: { priority: 5 },
        });
        const parentQ = new Queue('parent-q', { ...connOpts(), prefixKey: 'app:' });
        const childQ = new Queue('child-q', { ...connOpts(), prefixKey: 'app:' });
        try {
          // Reject deduplication on children and replace: true on root
          await expect(
            flow.add({
              name: 'root',
              queueName: 'parent-q',
              data: { a: 1 },
              children: [
                {
                  name: 'child',
                  queueName: 'child-q',
                  data: { b: 1 },
                  opts: { deduplication: { id: 'bad-child' } },
                },
              ],
            })
          ).rejects.toThrow(/root node/i);

          await expect(
            flow.add({
              name: 'root',
              queueName: 'parent-q',
              data: { a: 1 },
              opts: { deduplication: { id: 'bad-replace', replace: true } },
            })
          ).rejects.toThrow(/replace/i);

          // First atomic flow with root deduplication inserts root + 2 children
          const first = await flow.add({
            name: 'root',
            queueName: 'parent-q',
            data: { run: 1 },
            opts: { deduplication: { id: 'flow-dedup-1', ttl: 30_000 } },
            children: [
              { name: 'c1', queueName: 'child-q', data: { n: 1 } },
              { name: 'c2', queueName: 'child-q', data: { n: 2 } },
            ],
          });
          expect(first.job.priority).toBe(5);
          expect(first.children?.length).toBe(2);
          expect(await childQ.getPrioritizedCount()).toBe(2);

          // Second flow with same root deduplication inserts ZERO duplicate children and returns existing root
          const second = await flow.add({
            name: 'root',
            queueName: 'parent-q',
            data: { run: 2 },
            opts: { deduplication: { id: 'flow-dedup-1', ttl: 30_000 } },
            children: [
              { name: 'c3', queueName: 'child-q', data: { n: 3 } },
              { name: 'c4', queueName: 'child-q', data: { n: 4 } },
            ],
          });
          expect(second.job.id).toBe(first.job.id);
          expect(await childQ.getPrioritizedCount()).toBe(2);

          // getFlow respects prefix
          const loaded = await flow.getFlow({ id: first.job.id, queueName: 'parent-q' });
          expect(loaded?.job.id).toBe(first.job.id);
          expect(loaded?.children?.length).toBe(2);
        } finally {
          await flow.close();
          await parentQ.disconnect();
          await childQ.disconnect();
        }
      });
    });

    test('QueueEvents autorun=false/run(), job-scoped listeners, added/cleaned/deduplicated/retries-exhausted, off(), and QueueEventsProducer', async () => {
      await withMode(mode, async ({ connOpts }) => {
        const qName = 'b5-events';
        const queue = new Queue<{ fail?: boolean }>(qName, {
          ...connOpts(),
          autoBatch: { enabled: false },
        });
        const events = new QueueEvents(qName, { ...connOpts(), autorun: false });
        const producer = new QueueEventsProducer(qName, connOpts());
        let worker: Worker<{ fail?: boolean }> | null = null;
        try {
          const addedEvents: Array<{ jobId: string; name: string }> = [];
          const cleanedEvents: Array<{ count: string }> = [];
          const dedupEvents: Array<{ jobId: string; deduplicationId: string }> = [];
          const exhaustedEvents: Array<{ jobId: string; attemptsMade: string }> = [];
          const customEvents: Array<Record<string, unknown>> = [];
          const customScoped: Array<Record<string, unknown>> = [];
          const scopedCompleted: string[] = [];

          const onAdded = (ev: { jobId: string; name: string }) => addedEvents.push(ev);
          events.on('added', onAdded);
          events.on('cleaned', (ev) => cleanedEvents.push(ev));
          events.on('deduplicated', (ev) =>
            dedupEvents.push({ jobId: ev.jobId, deduplicationId: ev.deduplicationId })
          );
          events.on('retries-exhausted', (ev) => exhaustedEvents.push(ev));
          events.on('custom-ping', (ev: Record<string, unknown>) => customEvents.push(ev));
          events.on('custom-ping:job-xyz', (ev: Record<string, unknown>) => customScoped.push(ev));

          // autorun: false -> adding a job BEFORE run() does NOT fire listeners
          await queue.add('before-run', {});
          await Bun.sleep(40);
          expect(addedEvents.length).toBe(0);

          // Start via run(); calling run() a second time throws
          await events.run();
          await expect(events.run()).rejects.toThrow('Queue Events is already running.');

          // added + deduplicated events
          const j1 = await queue.add('send-email', {}, { deduplication: { id: 'ev-dedup' } });
          await queue.add('send-email', {}, { deduplication: { id: 'ev-dedup' } });

          await waitUntil(() => addedEvents.length >= 1 && dedupEvents.length >= 1);
          expect(addedEvents.some((e) => e.jobId === j1.id && e.name === 'send-email')).toBe(true);
          expect(
            dedupEvents.some((e) => e.jobId === j1.id && e.deduplicationId === 'ev-dedup')
          ).toBe(true);

          // typed off() stops receiving added
          const addedCountBeforeOff = addedEvents.length;
          events.off('added', onAdded);

          // job-scoped listener `${event}:${jobId}` + retries-exhausted only on terminal fail
          const okJob = await queue.add('ok-task', {});
          events.on(`completed:${okJob.id}`, (ev: { jobId: string }) => {
            scopedCompleted.push(ev.jobId);
          });
          const failJob = await queue.add(
            'fail-task',
            { fail: true },
            { attempts: 2, backoff: { type: 'fixed', delay: 10 } }
          );

          worker = new Worker<{ fail?: boolean }>(
            qName,
            async (job) => {
              if (job.data.fail) throw new Error('always fails');
              return 'done';
            },
            connOpts()
          );
          await worker.waitUntilReady();

          await waitUntil(() => scopedCompleted.includes(okJob.id) && exhaustedEvents.length >= 1);
          expect(addedEvents.length).toBe(addedCountBeforeOff);
          expect(exhaustedEvents).toEqual([{ jobId: failJob.id, attemptsMade: '2' }]);

          // cleaned event
          const cleanedIds = await queue.cleanAsync(0, 100, 'completed');
          expect(cleanedIds.length).toBeGreaterThanOrEqual(1);
          await waitUntil(() => cleanedEvents.length >= 1);
          expect(Number(cleanedEvents[0].count)).toBe(cleanedIds.length);

          // QueueEventsProducer custom event + job-scoped custom event
          await producer.publishEvent({ eventName: 'custom-ping', jobId: 'job-xyz', value: 42 });
          await waitUntil(() => customEvents.length === 1 && customScoped.length === 1);
          expect(customEvents[0].value).toBe(42);
          expect(customScoped[0].jobId).toBe('job-xyz');
        } finally {
          await worker?.close(true).catch(() => {});
          events.close();
          await producer.close();
          await queue.disconnect();
        }
      });
    });
  });
}
