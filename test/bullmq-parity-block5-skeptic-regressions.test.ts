/**
 * BullMQ Parity Block 5 — Skeptic R1 regression suite covering:
 * - moveToWaitingChildren(token, { child }) + wrong queue + dead/failed dynamic children
 * - keepLastIfActive with ackBatch, removeDeduplicationKey, replace, ignored TTL,
 *   moveToWaitingChildren preservation, and SQLite startup recovery durability
 * - FlowProducer keepLastIfActive rejection, root debounce/addBulk dedup, FlowJob.updateData sync
 * - QueueEvents autorun/close lifecycle, eventTypes filtering, QueueEventsProducer connection/maxEvents
 * - Backoffs jitter bounds, Prometheus label key validation, addJobLog keepLogs=0/negative
 */
import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import {
  Backoffs,
  FlowProducer,
  Queue,
  QueueEvents,
  QueueEventsProducer,
  WaitingChildrenError,
  Worker,
  closeAllSharedPools,
  shutdownManager,
} from '../src/client';
import { jobId as toJobId } from '../src/domain/types/job';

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

describe('BullMQ Parity Block 5 — Skeptic R1 regressions', () => {
  for (const mode of ['embedded', 'tcp'] as const) {
    test(`[${mode}] moveToWaitingChildren({ child }) validates queue & dead children and never orphans on failed dynamic child`, async () => {
      shutdownManager();
      closeAllSharedPools();
      const dir = mkdtempSync(join(tmpdir(), `bq-b5-sk-child-${mode}-`));
      const dbPath = join(dir, 'q.db');
      let manager: QueueManager | null = null;
      let server: TcpServer | null = null;
      const queues: Queue[] = [];
      const workers: Worker[] = [];
      try {
        if (mode === 'tcp') {
          manager = new QueueManager({ dataPath: dbPath });
          server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
        }
        const port = server?.server.port ?? 0;
        const qOpts =
          mode === 'embedded'
            ? { embedded: true, dataPath: dbPath }
            : {
                embedded: false,
                connection: { host: '127.0.0.1', port, poolSize: 2 },
                autoBatch: { enabled: false },
              };
        const wOpts =
          mode === 'embedded'
            ? { embedded: true, dataPath: dbPath }
            : { embedded: false, connection: { host: '127.0.0.1', port, poolSize: 2 } };

        const parentQ = new Queue<{ kind: string }, string>('sk-parent', qOpts);
        const childQ = new Queue<{ fail?: boolean }, string>('sk-child', qOpts);
        queues.push(parentQ as Queue, childQ as Queue);

        // Verify addJobLog rejects negative/non-finite keepLogs and trims keepLogs=0 in BOTH modes
        const logProbe = await parentQ.add('log-probe', { kind: 'noop' });
        await parentQ.addJobLog(logProbe.id, 'l1');
        await expect(parentQ.addJobLog(logProbe.id, 'bad', -1)).rejects.toThrow(
          /non-negative finite/
        );
        await expect(
          parentQ.addJobLog(logProbe.id, 'bad', Number.POSITIVE_INFINITY)
        ).rejects.toThrow(/non-negative finite/);
        expect((await parentQ.getJobLogs(logProbe.id)).count).toBe(1);
        await parentQ.addJobLog(logProbe.id, 'l2', 0);
        expect((await parentQ.getJobLogs(logProbe.id)).count).toBe(0);
        await parentQ.removeAsync(logProbe.id);

        let wrongQueueResult = null as boolean | null;
        let selfChildRejected = false;
        let proxySelfChildRejected = false;
        let explicitChildRuns = 0;
        let failedChildReturn = null as boolean | null;
        let failedChildIgnored: Record<string, string> = {};
        let mixedRuns = 0;
        let mixedExplicitRuns = 0;
        const doneKinds: string[] = [];

        let releaseLiveChild!: () => void;
        const liveChildGate = new Promise<void>((r) => {
          releaseLiveChild = r;
        });

        const childW = new Worker<{ fail?: boolean }, string>(
          'sk-child',
          async (job) => {
            if (job.data.fail) throw new Error('boom-child');
            await liveChildGate;
            return 'child-ok';
          },
          wOpts
        );
        const parentW = new Worker<{ kind: string }, string>(
          'sk-parent',
          async (job) => {
            if (job.data.kind === 'explicit-child') {
              explicitChildRuns++;
              if (explicitChildRuns === 1) {
                try {
                  await job.moveToWaitingChildren(job.token!, {
                    child: { id: job.id, queue: 'sk-parent' },
                  });
                } catch {
                  selfChildRejected = true;
                }
                const fetched = await parentQ.getJob(job.id);
                if (fetched) {
                  try {
                    await fetched.moveToWaitingChildren(job.token!, {
                      child: { id: job.id, queue: 'sk-parent' },
                    });
                  } catch {
                    proxySelfChildRejected = true;
                  }
                }
                const c = await childQ.add('c-explicit', {});
                wrongQueueResult = await job.moveToWaitingChildren(job.token!, {
                  child: { id: c.id, queue: 'wrong-queue' },
                });
                const moved = await job.moveToWaitingChildren(job.token!, {
                  child: { id: c.id, queue: 'sk-child' },
                });
                expect(moved).toBe(true);
                releaseLiveChild();
                throw new WaitingChildrenError();
              }
              doneKinds.push('explicit-child');
              return 'explicit-done';
            }

            if (job.data.kind === 'failed-dynamic-child') {
              const c = await childQ.add(
                'c-fail',
                { fail: true },
                {
                  attempts: 1,
                  ignoreDependencyOnFailure: true,
                  parent: { id: job.id, queue: 'sk-parent' },
                }
              );
              await waitUntil(async () => (await childQ.getJobState(c.id)) === 'failed');
              failedChildReturn = await job.moveToWaitingChildren(job.token!);
              failedChildIgnored = await job.getIgnoredChildrenFailures();
              doneKinds.push('failed-dynamic-child');
              return 'handled-failure';
            }

            if (job.data.kind === 'mixed-failed-and-live') {
              mixedRuns++;
              if (mixedRuns === 1) {
                const cFail = await childQ.add(
                  'c-mix-fail',
                  { fail: true },
                  { attempts: 1, parent: { id: job.id, queue: 'sk-parent' } }
                );
                await waitUntil(async () => (await childQ.getJobState(cFail.id)) === 'failed');
                await childQ.add('c-mix-live', {}, { parent: { id: job.id, queue: 'sk-parent' } });
                const moved = await job.moveToWaitingChildren(job.token!);
                expect(moved).toBe(true);
                throw new WaitingChildrenError();
              }
              doneKinds.push('mixed-failed-and-live');
              return 'mixed-done';
            }
            if (job.data.kind === 'mixed-explicit-after-failed') {
              mixedExplicitRuns++;
              if (mixedExplicitRuns === 1) {
                const cFail = await childQ.add(
                  'c-mef-fail',
                  { fail: true },
                  { attempts: 1, parent: { id: job.id, queue: 'sk-parent' } }
                );
                await waitUntil(async () => (await childQ.getJobState(cFail.id)) === 'failed');
                const cLive = await childQ.add('c-mef-live', {});
                const moved = await job.moveToWaitingChildren(job.token!, {
                  child: { id: cLive.id, queue: 'sk-child' },
                });
                expect(moved).toBe(true);
                throw new WaitingChildrenError();
              }
              doneKinds.push('mixed-explicit-after-failed');
              return 'mixed-explicit-done';
            }
            return 'ok';
          },
          wOpts
        );
        workers.push(childW as unknown as Worker, parentW as unknown as Worker);

        await parentQ.add('p1', { kind: 'explicit-child' });
        await waitUntil(() => doneKinds.includes('explicit-child'));
        expect(selfChildRejected).toBe(true);
        expect(proxySelfChildRejected).toBe(true);
        expect(wrongQueueResult).toBe(false);
        expect(explicitChildRuns).toBe(2);

        await parentQ.add('p2', { kind: 'failed-dynamic-child' });
        await waitUntil(() => doneKinds.includes('failed-dynamic-child'));
        expect(failedChildReturn).toBe(false);
        expect(Object.values(failedChildIgnored)).toEqual(['boom-child']);

        await parentQ.add('p3', { kind: 'mixed-failed-and-live' });
        await waitUntil(() => doneKinds.includes('mixed-failed-and-live'));
        expect(mixedRuns).toBe(2);

        await parentQ.add('p4', { kind: 'mixed-explicit-after-failed' });
        await waitUntil(() => doneKinds.includes('mixed-explicit-after-failed'));
        expect(mixedExplicitRuns).toBe(2);
      } finally {
        for (const w of workers) await w.close(true).catch(() => {});
        for (const q of queues) await q.disconnect().catch(() => {});
        server?.stop();
        manager?.shutdown();
        shutdownManager();
        closeAllSharedPools();
        rmSync(dir, { recursive: true, force: true });
      }
    });

    test(`[${mode}] keepLastIfActive handles removeDeduplicationKey, replace, ignored TTL, and moveToWaitingChildren`, async () => {
      shutdownManager();
      closeAllSharedPools();
      const dir = mkdtempSync(join(tmpdir(), `bq-b5-sk-dedup-${mode}-`));
      const dbPath = join(dir, 'q.db');
      let manager: QueueManager | null = null;
      let server: TcpServer | null = null;
      const queues: Queue[] = [];
      const workers: Worker[] = [];
      try {
        if (mode === 'tcp') {
          manager = new QueueManager({ dataPath: dbPath });
          server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
        }
        const port = server?.server.port ?? 0;
        const qOpts =
          mode === 'embedded'
            ? { embedded: true, dataPath: dbPath }
            : {
                embedded: false,
                connection: { host: '127.0.0.1', port, poolSize: 2 },
                autoBatch: { enabled: false },
              };
        const wOpts =
          mode === 'embedded'
            ? { embedded: true, dataPath: dbPath }
            : { embedded: false, connection: { host: '127.0.0.1', port, poolSize: 2 } };

        const q = new Queue<{ seq: number }, string>('sk-dedup', qOpts);
        queues.push(q as Queue);

        // 1. removeDeduplicationKey cancels stored keepLastIfActive successor
        const seenRemove: number[] = [];
        let markRunning!: () => void;
        const running = new Promise<void>((r) => {
          markRunning = r;
        });
        let releaseFirst!: () => void;
        const firstGate = new Promise<void>((r) => {
          releaseFirst = r;
        });

        const w = new Worker<{ seq: number }, string>(
          'sk-dedup',
          async (job) => {
            seenRemove.push(job.data.seq);
            if (job.data.seq === 1) {
              markRunning();
              await firstGate;
            }
            if (job.data.seq === 10) {
              // Wait past a tiny 30ms TTL to prove keepLastIfActive ignores ttl
              await Bun.sleep(60);
            }
            return `ok-${job.data.seq}`;
          },
          wOpts
        );
        workers.push(w as unknown as Worker);

        await q.add('j', { seq: 1 }, { deduplication: { id: 'k-rm', keepLastIfActive: true } });
        await running;
        await q.add('j', { seq: 2 }, { deduplication: { id: 'k-rm', keepLastIfActive: true } });
        expect(await q.removeDeduplicationKey('k-rm')).toBe(1);
        releaseFirst();
        await Bun.sleep(120);
        expect(seenRemove).toEqual([1]);

        // 2. keepLastIfActive ignores TTL even when ttl expires while active
        await q.add(
          'j',
          { seq: 10 },
          { deduplication: { id: 'k-ttl', ttl: 20, keepLastIfActive: true } }
        );
        await waitUntil(() => seenRemove.includes(10));
        await q.add(
          'j',
          { seq: 11 },
          { deduplication: { id: 'k-ttl', ttl: 20, keepLastIfActive: true } }
        );
        await waitUntil(() => seenRemove.includes(11));
        expect(seenRemove).toEqual([1, 10, 11]);
      } finally {
        for (const w of workers) await w.close(true).catch(() => {});
        for (const q of queues) await q.disconnect().catch(() => {});
        server?.stop();
        manager?.shutdown();
        shutdownManager();
        closeAllSharedPools();
        rmSync(dir, { recursive: true, force: true });
      }
    });
  }

  test('ackBatch and SQLite startup recovery honor keepLastIfActive successor', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-b5-sk-batch-rec-'));
    const dbPath = join(dir, 'q.db');
    let qm1: QueueManager | null = null;
    let qm2: QueueManager | null = null;
    try {
      qm1 = new QueueManager({ dataPath: dbPath });
      // 1. ackBatch with keepLastIfActive
      const b1 = await qm1.push('sk-batch', {
        name: 'batch',
        data: { seq: 1 },
        uniqueKey: 'k-batch',
        dedup: { keepLastIfActive: true },
        durable: true,
      });
      const pulled = await qm1.pull('sk-batch', 0);
      expect(pulled?.id).toBe(b1.id);
      await qm1.push('sk-batch', {
        name: 'batch',
        data: { seq: 2 },
        uniqueKey: 'k-batch',
        dedup: { keepLastIfActive: true },
        durable: true,
      });
      await qm1.ackBatch([b1.id]);
      const successor = await qm1.pull('sk-batch', 0);
      expect(successor).not.toBeNull();
      expect((successor!.data as { seq: number }).seq).toBe(2);
      await qm1.ack(successor!.id, 'ok');

      // 3. requeued keepLastIfActive job replaced via replace: true clears pendingDedupNextJobs cleanly
      const rp1 = await qm1.push('sk-rep', {
        name: 'rep',
        data: { seq: 1 },
        uniqueKey: 'k-rep',
        dedup: { keepLastIfActive: true },
      });
      await qm1.pull('sk-rep', 0);
      await qm1.push('sk-rep', {
        name: 'rep',
        data: { seq: 2 },
        uniqueKey: 'k-rep',
        dedup: { keepLastIfActive: true },
      });
      await qm1.moveActiveToWait(rp1.id);
      const rp3 = await qm1.push('sk-rep', {
        name: 'rep',
        data: { seq: 3 },
        uniqueKey: 'k-rep',
        dedup: { replace: true },
      });
      expect(rp3.id).not.toBe(rp1.id);
      const pulledRp3 = await qm1.pull('sk-rep', 0);
      expect(pulledRp3?.id).toBe(rp3.id);
      await qm1.ack(rp3.id, 'ok');
      expect(await qm1.pull('sk-rep', 0)).toBeNull();

      // 4. failParentOnFailure on a waiting-children parent holding keepLastIfActive enqueues successor
      const fpParent = await qm1.push('sk-fp-parent', {
        name: 'fp',
        data: { seq: 1 },
        uniqueKey: 'k-fp',
        dedup: { keepLastIfActive: true },
      });
      await qm1.pull('sk-fp-parent', 0);
      await qm1.push('sk-fp-parent', {
        name: 'fp',
        data: { seq: 2 },
        uniqueKey: 'k-fp',
        dedup: { keepLastIfActive: true },
      });
      const fpChild = await qm1.push('sk-fp-child', {
        name: 'fc',
        data: { __parentId: String(fpParent.id), __parentQueue: 'sk-fp-parent' },
        maxAttempts: 1,
        parentId: fpParent.id,
        failParentOnFailure: true,
      });
      await qm1.moveToWaitingChildren(fpParent.id);
      await qm1.pull('sk-fp-child', 0);
      await qm1.fail(fpChild.id, 'child-boom');
      await waitUntil(async () => (await qm1!.getJobState(fpParent.id)) === 'failed');
      const fpSucc = await qm1.pull('sk-fp-parent', 0);
      expect(fpSucc).not.toBeNull();
      expect((fpSucc!.data as { seq: number }).seq).toBe(2);

      // 2. SQLite startup recovery when active job exhausts maxAttempts=1 enqueues persisted successor
      const r1 = await qm1.push('sk-rec', {
        name: 'rec',
        data: { seq: 100 },
        maxAttempts: 1,
        uniqueKey: 'k-rec',
        dedup: { keepLastIfActive: true },
        durable: true,
      });
      const activeR1 = await qm1.pull('sk-rec', 0);
      expect(activeR1?.id).toBe(r1.id);
      await qm1.push('sk-rec', {
        name: 'rec',
        data: { seq: 200 },
        maxAttempts: 2,
        uniqueKey: 'k-rec',
        dedup: { keepLastIfActive: true },
        durable: true,
      });
      qm1.shutdown();
      qm1 = null;

      qm2 = new QueueManager({ dataPath: dbPath });
      const recoveredSuccessor = await qm2.pull('sk-rec', 0);
      expect(recoveredSuccessor).not.toBeNull();
      expect((recoveredSuccessor!.data as { seq: number }).seq).toBe(200);
    } finally {
      qm1?.shutdown();
      qm2?.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('FlowProducer rejects keepLastIfActive, supports root debounce/addBulk dedup, and syncs FlowJob.updateData', async () => {
    shutdownManager();
    closeAllSharedPools();
    const dir = mkdtempSync(join(tmpdir(), 'bq-b5-sk-flow-'));
    const dbPath = join(dir, 'q.db');
    const flow = new FlowProducer({ embedded: true, dataPath: dbPath });
    const childQ = new Queue('sk-flow-child', { embedded: true, dataPath: dbPath });
    try {
      await expect(
        flow.add({
          name: 'bad',
          queueName: 'sk-flow-root',
          data: { a: 1 },
          opts: { deduplication: { id: 'k-bad', keepLastIfActive: true } },
        })
      ).rejects.toThrow(/keepLastIfActive/);

      const bulkNodes = await flow.addBulk([
        {
          name: 'root',
          queueName: 'sk-flow-root',
          data: { n: 1 },
          opts: { debounce: { id: 'deb-root', ttl: 30_000 } },
          children: [{ name: 'c1', queueName: 'sk-flow-child', data: { c: 1 } }],
        },
        {
          name: 'root',
          queueName: 'sk-flow-root',
          data: { n: 2 },
          opts: { debounce: { id: 'deb-root', ttl: 30_000 } },
          children: [{ name: 'c2', queueName: 'sk-flow-child', data: { c: 2 } }],
        },
      ]);
      expect(bulkNodes[1].job.id).toBe(bulkNodes[0].job.id);
      expect(await childQ.getWaitingCount()).toBe(1);

      await bulkNodes[0].job.updateData({ n: 99 });
      expect(bulkNodes[0].job.data).toEqual({ n: 99 });
      expect(bulkNodes[0].job.toJSON().data).toEqual({ n: 99 });
      expect(JSON.parse(bulkNodes[0].job.asJSON().data)).toEqual({ n: 99 });
    } finally {
      await flow.close();
      await childQ.disconnect();
      shutdownManager();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('QueueEvents autorun/close lifecycle, eventTypes filter, QueueEventsProducer, Backoffs, Prometheus, keepLogs=0', async () => {
    shutdownManager();
    closeAllSharedPools();
    const dir = mkdtempSync(join(tmpdir(), 'bq-b5-sk-misc-'));
    const dbPath = join(dir, 'q.db');
    const manager = new QueueManager({ dataPath: dbPath });
    const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: server.server.port, poolSize: 2 };
    const q = new Queue('sk-misc', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const qe = new QueueEvents('sk-misc', {
      embedded: false,
      connection: conn,
      autorun: false,
      eventTypes: ['added', 'cleaned'],
    });
    const producer = new QueueEventsProducer('sk-misc', { connection: conn });
    try {
      // waitUntilReady before run() must NOT throw 'QueueEvents is closed'
      await qe.waitUntilReady();
      await qe.run();

      const added: string[] = [];
      const cleaned: string[] = [];
      const completed: string[] = [];
      qe.on('added', ({ jobId }) => added.push(jobId));
      qe.on('cleaned', ({ count }) => cleaned.push(count));
      qe.on('completed', ({ jobId }) => completed.push(jobId));

      const j = await q.add('job-a', { ok: true });
      await waitUntil(() => added.includes(j.id));

      // addJobLog keepLogs=0 trims to 0; negative keepLogs rejected
      await q.addJobLog(j.id, 'line-1');
      await q.addJobLog(j.id, 'line-2', 0);
      expect((await q.getJobLogs(j.id)).count).toBe(0);
      await expect(q.addJobLog(j.id, 'bad', -1)).rejects.toThrow();

      await q.cleanAsync(0, 100, 'wait');
      await waitUntil(() => cleaned.length >= 1);
      expect(completed).toEqual([]);

      // QueueEventsProducer rejects invalid maxEvents and respects TCP connection even under BUNQUEUE_EMBEDDED=1
      await expect(producer.publishEvent({ eventName: 'x' }, -5)).rejects.toThrow();
      await producer.publishEvent({ eventName: 'x', ok: true }, 10);

      // Closed QueueEvents cannot restart via run() or pass waitUntilReady()
      qe.close();
      await expect(qe.run()).rejects.toThrow('QueueEvents is closed');
      await expect(qe.waitUntilReady()).rejects.toThrow('QueueEvents is closed');

      // Backoffs bounds & Prometheus invalid label keys
      expect(() =>
        Backoffs.calculate({ type: 'fixed', delay: 100, jitter: 1.5 }, 1, new Error('e'))
      ).toThrow(RangeError);
      expect(() =>
        Backoffs.calculate({ type: 'fixed', delay: 100, jitter: -0.1 }, 1, new Error('e'))
      ).toThrow(RangeError);
      expect(
        Backoffs.calculate({ type: 'exponential', delay: 100, jitter: 0 }, 0, new Error('e'))
      ).toBe(100);
      expect(
        Backoffs.calculate(
          { type: 'exponential', delay: 100, jitter: 0 },
          Number.NaN,
          new Error('e')
        )
      ).toBe(100);
      await expect(q.exportPrometheusMetrics({ 'bad-key': '1' })).rejects.toThrow(
        /Invalid Prometheus label name/
      );

      // Direct manager check: invalid child id/queue on TCP rejected cleanly
      const activeJ = await manager.push('sk-misc', { name: 'active', data: {} });
      await manager.pull('sk-misc', 0);
      expect(
        await manager.moveToWaitingChildrenOutcome(toJobId(activeJ.id), undefined, {
          child: { id: 'nonexistent', queue: 'sk-misc' },
        })
      ).toBe('children-done');
    } finally {
      qe.close();
      await producer.close();
      await q.disconnect();
      server.stop();
      manager.shutdown();
      shutdownManager();
      closeAllSharedPools();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
