/**
 * BullMQ Parity Block 4:
 * Runtime `class Job` + static methods (`PRIORITY_LIMIT`, `fromId`, `fromJSON`,
 * `create`, `createBulk`, `addJobLog`) and `instanceof Job` across all job factories.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { Job, Queue } from '../src/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import {
  type CoreE2eHarness,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
} from './docs-guide-support';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

let harness: CoreE2eHarness | null = null;

afterEach(async () => {
  await closeHarness(harness);
  harness = null;
});

for (const mode of MODES) {
  describe(`BullMQ runtime class Job & statics [${mode}]`, () => {
    test('Job.PRIORITY_LIMIT equals 2^21 and every job factory yields instanceof Job', async () => {
      expect(Job.PRIORITY_LIMIT).toBe(2_097_152);
      harness = await startHarness('job-class-instanceof', mode);
      const queue = harness.queue<{ step: number }, string, 'work' | 'bulk'>('job-class-q');

      const added = await queue.add('work', { step: 1 }, { durable: true });
      expect(added).toBeInstanceOf(Job);

      const bulk = await queue.addBulk([
        { name: 'bulk', data: { step: 2 }, opts: { durable: true } },
      ]);
      expect(bulk[0]).toBeInstanceOf(Job);

      const fetched = await queue.getJob(added.id);
      expect(fetched).toBeInstanceOf(Job);

      const listed = await queue.getJobsAsync({ state: 'waiting' });
      expect(listed.length).toBeGreaterThanOrEqual(2);
      for (const item of listed) expect(item).toBeInstanceOf(Job);

      const flow = harness.flow();
      const node = await flow.add<{ step: number }, string, 'flow-root'>({
        name: 'flow-root',
        queueName: queue.name,
        data: { step: 3 },
        opts: { durable: true },
      });
      expect(node.job).toBeInstanceOf(Job);

      let workerSawInstance = false;
      const worker = harness.worker<{ step: number }, string, 'work' | 'bulk' | 'flow-root'>(
        queue.name,
        async (job) => {
          if (job instanceof Job) workerSawInstance = true;
          return `done-${job.data.step}`;
        },
        { concurrency: 1 }
      );
      await waitForState(queue, added.id, 'completed', 10_000);
      await worker.close();
      expect(workerSawInstance).toBe(true);
    }, 20_000);

    test('Job.create, Job.createBulk, Job.fromId, and Job.addJobLog operate live on queue', async () => {
      harness = await startHarness('job-class-statics', mode);
      const queue = harness.queue<{ n: number }, number, 'single' | 'batch'>('job-statics-q');

      const created = await Job.create(queue, 'single', { n: 10 }, { durable: true });
      expect(created).toBeInstanceOf(Job);
      expect(created.name).toBe('single');
      expect(created.data).toEqual({ n: 10 });

      const bulk = await Job.createBulk(queue, [
        { name: 'batch', data: { n: 11 }, opts: { durable: true } },
        { name: 'batch', data: { n: 12 }, opts: { durable: true } },
      ]);
      expect(bulk).toHaveLength(2);
      expect(bulk[0]).toBeInstanceOf(Job);
      expect(bulk[1]).toBeInstanceOf(Job);

      const found = await Job.fromId(queue, created.id);
      expect(found).toBeInstanceOf(Job);
      expect(found?.id).toBe(created.id);
      expect(found?.data).toEqual({ n: 10 });

      expect(await Job.fromId(queue, 'does-not-exist-id')).toBeUndefined();
      expect(await Job.fromId(queue, '')).toBeUndefined();

      await Job.addJobLog(queue, created.id, 'static log row');
      const logs = await queue.getJobLogs(created.id);
      expect(logs.logs.some((line) => line.includes('static log row'))).toBe(true);
    }, 20_000);

    test('Job.fromJSON rehydrates asJSON/toJSON/short-aliases and wires live queue methods', async () => {
      harness = await startHarness('job-class-fromjson', mode);
      const queue = harness.queue<{ msg: string }, { ok: boolean }, 'rehydrate'>('job-fromjson-q');

      const original = await queue.add(
        'rehydrate',
        { msg: 'hello' },
        { priority: 7, durable: true }
      );
      const raw = original.asJSON();
      const rehydrated = Job.fromJSON<{ msg: string }, { ok: boolean }, 'rehydrate'>(queue, raw);
      expect(rehydrated).toBeInstanceOf(Job);
      expect(rehydrated.id).toBe(original.id);
      expect(rehydrated.name).toBe('rehydrate');
      expect(rehydrated.data).toEqual({ msg: 'hello' });
      expect(rehydrated.queueName).toBe(queue.name);
      expect(await rehydrated.getState()).toBe('prioritized');

      await rehydrated.updateData({ msg: 'updated' });
      expect((await queue.getJob(original.id))?.data).toEqual({ msg: 'updated' });

      await rehydrated.log('fromjson log');
      expect(
        (await queue.getJobLogs(original.id)).logs.some((l) => l.includes('fromjson log'))
      ).toBe(true);

      // Rehydrate BullMQ Redis short aliases with explicit jobId override
      const aliased = Job.fromJSON(
        queue,
        {
          name: 'rehydrate',
          data: JSON.stringify({ msg: 'short' }),
          opts: JSON.stringify({ attempts: 4 }),
          atm: '2',
          ats: '3',
          stc: '1',
          rjk: 'rep-key',
          deid: 'dedup-1',
          pb: 'worker-a',
          returnvalue: JSON.stringify({ ok: true }),
          stacktrace: JSON.stringify(['Error: boom']),
        },
        'override-id-42'
      );
      expect(aliased.id).toBe('override-id-42');
      expect(aliased.attemptsMade).toBe(2);
      expect(aliased.attemptsStarted).toBe(3);
      expect(aliased.stalledCounter).toBe(1);
      expect(aliased.repeatJobKey).toBe('rep-key');
      expect(aliased.deduplicationId).toBe('dedup-1');
      expect(aliased.processedBy).toBe('worker-a');
      expect(aliased.returnvalue).toEqual({ ok: true });
      expect(aliased.stacktrace).toEqual(['Error: boom']);

      await rehydrated.remove();
      expect(await queue.getJobState(original.id)).toBe('unknown');

      // Live bound receiver checks (SEVERE #1: getChildrenValues, removeDeduplicationKey, waitUntilFinished)
      const dedupJob = await queue.add(
        'rehydrate',
        { msg: 'with-dedup' },
        { deduplication: { id: 'dedup-live-key' }, durable: true }
      );
      const rehydratedDedup = Job.fromJSON(queue, dedupJob.asJSON());
      expect(rehydratedDedup.deduplicationId).toBe('dedup-live-key');
      expect(await rehydratedDedup.getChildrenValues()).toEqual({});
      expect(await rehydratedDedup.removeDeduplicationKey()).toBe(true);
      await expect(rehydratedDedup.waitUntilFinished(undefined, 25)).rejects.toThrow();

      // updateProgress error-order & NaN normalization against real TCP broker + RealTcpFaultProxy
      const progressQm = new QueueManager();
      const progressServer = createTcpServer(progressQm, { hostname: '127.0.0.1', port: 0 });
      const progressProxy = new RealTcpFaultProxy({
        upstreamPort: progressServer.server.port,
        onRequest: (cmd) =>
          cmd === 'Progress' ? { reply: { ok: false, error: 'progress rejected' } } : 'forward',
      });
      const failingQueue = new Queue('job-progress-fail-q', {
        embedded: false,
        connection: { host: '127.0.0.1', port: progressProxy.port, poolSize: 1 },
        autoBatch: { enabled: false },
      });
      try {
        const addedForFail = await failingQueue.add('t', {});
        const errJob = Job.fromJSON(failingQueue, addedForFail.asJSON());
        errJob.progress = 10;
        await expect(errJob.updateProgress(77)).rejects.toThrow('progress rejected');
        expect(errJob.progress).toBe(10);
      } finally {
        await failingQueue.close();
        progressProxy.stop();
        progressServer.stop();
        progressQm.shutdown();
      }

      const nanTarget = await queue.add('rehydrate', { msg: 'nan-progress' }, { durable: true });
      const nanJob = Job.fromJSON(queue, nanTarget.asJSON());
      nanJob.progress = 42;
      await nanJob.updateProgress(Number.NaN);
      expect(nanJob.progress).toBe(0);

      // Input validation & __proto__ stripping
      expect(() => Job.fromJSON(queue, null as never)).toThrow(TypeError);
      expect(() => Job.fromJSON(queue, [] as never)).toThrow(TypeError);
      const arrOptsJob = Job.fromJSON(queue, { name: 'rehydrate', opts: '[1,2]' });
      expect(arrOptsJob.opts).toEqual({});
      const protoJob = Job.fromJSON(queue, {
        name: 'rehydrate',
        opts: '{"__proto__":{"polluted":true},"attempts":2}',
      });
      expect(Object.hasOwn(protoJob.opts, '__proto__')).toBe(false);
      expect(protoJob.opts.attempts).toBe(2);
    }, 20_000);
  });
}
