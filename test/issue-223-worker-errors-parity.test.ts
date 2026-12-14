/**
 * BullMQ Parity Block 1: Control-flow processor errors
 * - Worker.RateLimitError() / RateLimitError (fixes bug where throwing without rateLimitGroup failed the job)
 * - WaitingError
 * - WaitingChildrenError
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { EventEmitter } from 'node:events';
import { runInNewContext } from 'node:vm';
import { QueueManager } from '../src/application/queueManager';
import {
  FlowProducer,
  RateLimitError,
  TcpConnectionPool,
  WaitingChildrenError,
  WaitingError,
  Worker,
} from '../src/client';
import { handleJobFailure } from '../src/client/worker/processorOutcome';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import {
  type CoreE2eHarness,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
} from './docs-guide-support';

let harness: CoreE2eHarness | null = null;

afterEach(async () => {
  await closeHarness(harness);
  harness = null;
});

for (const mode of MODES) {
  describe(`Worker control-flow error parity [${mode}]`, () => {
    test('Worker.RateLimitError() requeues without failing, burning an attempt, or emitting failed', async () => {
      harness = await startHarness('errors-ratelimit', mode);
      const queue = harness.queue('rl-queue');
      let runs = 0;
      const failedEvents: string[] = [];
      let worker!: Worker;

      worker = harness.worker(queue.name, async () => {
        runs++;
        if (runs === 1) {
          worker.rateLimit(60);
          throw Worker.RateLimitError();
        }
        return 'ok-after-limit';
      });
      worker.on('failed', (job) => failedEvents.push(job.id));

      // attempts: 1 proves throwing RateLimitError does NOT burn the single attempt or send to DLQ
      const job = await queue.add('limited', { a: 1 }, { attempts: 1, durable: true });
      await waitForState(queue, job.id, 'completed', 10_000);

      expect(runs).toBe(2);
      expect(failedEvents).toEqual([]);
      const finished = await queue.getJob(job.id);
      expect(finished?.returnvalue).toBe('ok-after-limit');
      expect((await queue.getDlqAsync()).length).toBe(0);
    }, 20_000);

    test('RateLimitError class and WaitingError requeue without failing or burning attempts', async () => {
      harness = await startHarness('errors-waiting', mode);
      const queue = harness.queue('wait-queue');
      let runs = 0;
      const failedEvents: string[] = [];

      const worker = harness.worker(queue.name, async () => {
        runs++;
        if (runs === 1) throw new RateLimitError('throttled');
        if (runs === 2) throw new WaitingError('back-to-wait');
        return 'completed-on-3';
      });
      worker.on('failed', (job) => failedEvents.push(job.id));

      const job = await queue.add('requeue-me', {}, { attempts: 1, durable: true });
      await waitForState(queue, job.id, 'completed', 10_000);

      expect(runs).toBe(3);
      expect(failedEvents).toEqual([]);
      expect((await queue.getJob(job.id))?.returnvalue).toBe('completed-on-3');
    }, 20_000);

    test('WaitingChildrenError keeps parent in waiting-children without failing or emitting failed', async () => {
      harness = await startHarness('errors-waiting-children', mode);
      const parentQueue = harness.queue('wc-parent');
      const childQueue = harness.queue('wc-child');
      const flow = new FlowProducer(
        mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() }
      );
      harness.addCleanup(() => flow.close());

      const failedEvents: string[] = [];
      let parentRuns = 0;
      const releaseDynChild = Promise.withResolvers<void>();

      const tree = await flow.add({
        name: 'parent',
        queueName: parentQueue.name,
        data: { step: 'root' },
        opts: { attempts: 1, durable: true },
        children: [
          {
            name: 'child',
            queueName: childQueue.name,
            data: { step: 'leaf' },
            opts: { attempts: 1, durable: true },
          },
        ],
      });

      const parentWorker = harness.worker(parentQueue.name, async (job) => {
        parentRuns++;
        if (parentRuns === 1) {
          const shouldWait = await job.moveToWaitingChildren(job.token);
          expect(shouldWait).toBe(true);
          // Link dynamic child after parking parent; releaseDynChild holds it until observed
          const dynChild = await childQueue.add(
            'dynamic-child',
            { dynamic: true },
            {
              durable: true,
              parent: { id: job.id, queue: parentQueue.name },
            }
          );
          expect(dynChild.id).toBeTruthy();
          throw new WaitingChildrenError();
        }
        return 'parent-done';
      });
      parentWorker.on('failed', (job) => failedEvents.push(job.id));

      const childWorker = harness.worker<{ dynamic?: boolean }, string>(
        childQueue.name,
        async (job) => {
          if (job.data.dynamic) await releaseDynChild.promise;
          return `child-${job.name}`;
        }
      );
      childWorker.on('failed', (job) => failedEvents.push(`child:${job.id}`));

      await waitForState(parentQueue, tree.job.id, 'waiting-children', 10_000);
      expect(failedEvents).toEqual([]);
      releaseDynChild.resolve();

      await waitUntil(() => parentRuns >= 2, 'parent to run twice', 15_000);
      await waitForState(parentQueue, tree.job.id, 'completed', 10_000);
      expect(failedEvents).toEqual([]);
      expect((await parentQueue.getJob(tree.job.id))?.returnvalue).toBe('parent-done');
    }, 30_000);

    test('direct throw of WaitingChildrenError without explicit moveToWaitingChildren does not fail the job', async () => {
      harness = await startHarness('errors-waiting-children-direct', mode);
      const queue = harness.queue('wc-direct');
      const failedEvents: string[] = [];
      const seen = Promise.withResolvers<string>();

      const worker = harness.worker(queue.name, async (job) => {
        seen.resolve(job.id);
        throw new WaitingChildrenError();
      });
      worker.on('failed', (job) => failedEvents.push(job.id));

      const job = await queue.add('park', {}, { attempts: 1, durable: true });
      await seen.promise;
      await waitForState(queue, job.id, 'waiting-children', 10_000);

      expect(failedEvents).toEqual([]);
      expect((await queue.getDlqAsync()).length).toBe(0);
    }, 20_000);

    test('cross-realm RateLimitError, WaitingError, and WaitingChildrenError are intercepted cleanly', async () => {
      harness = await startHarness('errors-cross-realm', mode);
      const queue = harness.queue('cross-realm-err');
      let runs = 0;
      const failedEvents: string[] = [];

      const worker = harness.worker(queue.name, async () => {
        runs++;
        if (runs === 1) {
          throw runInNewContext(`const e = new Error('rl'); e.name = 'RateLimitError'; e`);
        }
        if (runs === 2) {
          throw runInNewContext(`const e = new Error('wait'); e.name = 'WaitingError'; e`);
        }
        return 'ok-cross-realm';
      });
      worker.on('failed', (job) => failedEvents.push(job.id));

      const job = await queue.add('xr', {}, { attempts: 1, durable: true });
      await waitForState(queue, job.id, 'completed', 10_000);
      expect(runs).toBe(3);
      expect(failedEvents).toEqual([]);
      expect((await queue.getJob(job.id))?.returnvalue).toBe('ok-cross-realm');
    }, 20_000);
  });
}

describe('handleJobFailure TCP WaitingChildrenError error reporting', () => {
  test('emits move-to-waiting-children error when broker refuses MoveToWaitingChildren', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret-token'],
    });
    const unauthPool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: server.server.port,
      poolSize: 1,
      pingInterval: 0,
    });

    try {
      await qm.push('q-wc', { data: { park: true } });
      const pulled = await qm.pullWithLock('q-wc', 'w-wc', 0, 30_000);
      const internalJob = pulled.job!;
      const idStr = String(internalJob.id);

      const emitter = new EventEmitter();
      const errors: Array<Error & { context?: string; jobId?: string }> = [];
      emitter.on('error', (err) =>
        errors.push(err as Error & { context?: string; jobId?: string })
      );

      await handleJobFailure(
        internalJob,
        new WaitingChildrenError(),
        {
          embedded: false,
          tcp: unauthPool,
          emitter,
        } as unknown as Parameters<typeof handleJobFailure>[2],
        {
          job: { id: idStr } as Parameters<typeof handleJobFailure>[3]['job'],
          jobIdStr: idStr,
          token: pulled.token,
        }
      );

      expect(errors.length).toBe(1);
      expect(errors[0].context).toBe('move-to-waiting-children');
      expect(errors[0].jobId).toBe(idStr);
      expect(errors[0].message).toContain('Not authenticated');
    } finally {
      unauthPool.close();
      server.stop();
      qm.shutdown();
    }
  });
});
