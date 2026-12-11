/**
 * BullMQ Parity Block 4:
 * `Queue extends EventEmitter` with typed `QueueEventMap` events (`waiting`, `paused`,
 * `resumed`, `removed`, `progress`, `cleaned`, `error`) and listener cleanup on `close()`.
 */
import { EventEmitter } from 'node:events';
import { afterEach, describe, expect, test } from 'bun:test';
import { Bunqueue, Queue } from '../src/client';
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
  describe(`BullMQ Queue extends EventEmitter [${mode}]`, () => {
    test('emits waiting, paused, resumed, progress, removed, cleaned and clears listeners on close()', async () => {
      harness = await startHarness('queue-ee-events', mode);
      const queue = harness.queue<{ n: number }, string, 'item'>('q-ee-events');
      expect(queue).toBeInstanceOf(EventEmitter);

      const waitingIds: string[] = [];
      let pausedCount = 0;
      let resumedCount = 0;
      const removedIds: string[] = [];
      const progressEvents: Array<{ id: string; progress: number | object }> = [];
      const cleanedEvents: Array<{ ids: string[]; type: string }> = [];

      queue.on('waiting', (job) => waitingIds.push(job.id));
      queue.on('paused', () => pausedCount++);
      queue.on('resumed', () => resumedCount++);
      queue.on('removed', (id) => removedIds.push(id));
      queue.on('progress', (id, progress) => progressEvents.push({ id, progress }));
      queue.on('cleaned', (ids, type) => cleanedEvents.push({ ids, type }));

      const job1 = await queue.add('item', { n: 1 }, { durable: true });
      expect(waitingIds).toEqual([job1.id]);

      const bulkAdded = await queue.addBulk([
        { name: 'item', data: { n: 10 }, opts: { durable: true } },
        { name: 'item', data: { n: 11 }, opts: { durable: true } },
      ]);
      expect(waitingIds).toEqual([job1.id, bulkAdded[0].id, bulkAdded[1].id]);
      await queue.removeAsync(bulkAdded[0].id);
      await queue.removeAsync(bulkAdded[1].id);
      removedIds.length = 0;

      await queue.pauseAsync();
      await queue.resumeAsync();
      queue.pause();
      queue.resume();
      expect(pausedCount).toBe(2);
      expect(resumedCount).toBe(2);

      await queue.updateJobProgress(job1.id, 42);
      expect(progressEvents).toEqual([{ id: job1.id, progress: 42 }]);

      await queue.removeAsync(job1.id);
      expect(removedIds).toEqual([job1.id]);

      const job2 = await queue.add('item', { n: 2 }, { durable: true });
      const worker = harness.worker(queue.name, async () => 'done', { concurrency: 1 });
      await waitForState(queue, job2.id, 'completed', 10_000);
      await worker.close();

      const cleaned = await queue.cleanAsync(0, 100, 'completed');
      expect(cleaned).toContain(job2.id);
      expect(cleanedEvents.some((e) => e.ids.includes(job2.id) && e.type === 'completed')).toBe(
        true
      );

      queue.close();
      expect(queue.listenerCount('waiting')).toBe(0);
      expect(queue.listenerCount('paused')).toBe(0);
      expect(queue.listenerCount('cleaned')).toBe(0);
    }, 20_000);

    test('throwing Queue listeners never reject committed mutations or desync Bunqueue.pause()', async () => {
      harness = await startHarness('queue-ee-throwing-listener', mode);
      const queue = harness.queue<{ n: number }, string, 'item'>('q-ee-throw');
      const capturedErrors: Error[] = [];
      queue.on('error', (err) => capturedErrors.push(err));
      queue.on('waiting', () => {
        throw new Error('waiting-listener-boom');
      });
      queue.on('paused', () => {
        throw new Error('paused-listener-boom');
      });

      const added = await queue.add('item', { n: 1 }, { durable: true });
      expect(added.id).toBeTruthy();
      await queue.pauseAsync();
      await queue.resumeAsync();
      expect(capturedErrors.some((e) => e.message.includes('waiting-listener-boom'))).toBe(true);
      expect(capturedErrors.some((e) => e.message.includes('paused-listener-boom'))).toBe(true);

      const wOpts = harness.workerOptions();
      const app = new Bunqueue<{ v: number }, number>(`q-ee-pause-throw-${mode}-${Date.now()}`, {
        embedded: wOpts.embedded,
        dataPath: wOpts.dataPath,
        connection: wOpts.connection,
        processor: async (job) => job.data.v,
      });
      try {
        app.queue.on('error', () => {});
        app.queue.on('paused', () => {
          throw new Error('simple-paused-boom');
        });
        await app.pauseAsync();
        expect(app.worker.isPaused()).toBe(true);
      } finally {
        await app.close();
      }
    }, 20_000);

    test('preserves Bunqueue Simple Mode background error routing to worker', async () => {
      harness = await startHarness('queue-ee-simple', mode);
      const wOpts = harness.workerOptions();
      const app = new Bunqueue<{ v: number }, number>(`q-ee-simple-${mode}-${Date.now()}`, {
        embedded: wOpts.embedded,
        dataPath: wOpts.dataPath,
        connection: wOpts.connection,
        processor: async (job) => job.data.v * 2,
      });
      try {
        expect(app.queue).toBeInstanceOf(EventEmitter);
        const added = await app.add('calc', { v: 21 }, { durable: true });
        await waitUntil(
          async () => (await app.queue.getJobState(added.id)) === 'completed',
          'Bunqueue job completed',
          10_000
        );
      } finally {
        await app.close();
      }
    }, 20_000);
  });

  if (mode === 'tcp') {
    test('routes background command failures to Queue error listener when attached [tcp]', async () => {
      const deadQueue = new Queue('q-ee-dead', {
        embedded: false,
        connection: {
          host: '127.0.0.1',
          port: 1,
          connectTimeout: 200,
          commandTimeout: 300,
          autoReconnect: false,
          maxReconnectAttempts: 0,
        },
        autoBatch: { enabled: false },
      });
      const errors: Error[] = [];
      deadQueue.on('error', (err) => errors.push(err));
      try {
        deadQueue.pause();
        await waitUntil(() => errors.length > 0, 'Queue error listener received failure', 5_000);
        expect(errors[0].name).toBe('BackgroundCommandError');
      } finally {
        deadQueue.close();
      }
    }, 15_000);
  }
}
