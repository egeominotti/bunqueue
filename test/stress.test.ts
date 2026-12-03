/**
 * Stress Tests for bunqueue
 * Heavy load testing for production stability
 */

import { describe, test, expect, beforeEach, afterEach } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';

function createTempDb(): { dataPath: string; cleanup: () => void } {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-stress-'));
  return {
    dataPath: join(dir, 'stress.db'),
    cleanup: () => rmSync(dir, { recursive: true, force: true }),
  };
}

describe('Stress Tests', () => {
  describe('1. High Volume Push', () => {
    test('handles 250 sequential pushes', async () => {
      const db = createTempDb();
      const manager = new QueueManager({ dataPath: db.dataPath });
      try {
        for (let i = 0; i < 250; i++) {
          await manager.push('stress-queue', { data: { index: i } });
        }

        const stats = manager.getStats();
        expect(stats.waiting).toBe(250);
      } finally {
        manager.shutdown();
        db.cleanup();
      }
    });

    test('handles 150 parallel pushes', async () => {
      const db = createTempDb();
      const manager = new QueueManager({ dataPath: db.dataPath });
      try {
        const promises = Array(150)
          .fill(null)
          .map((_, i) => manager.push('parallel-queue', { data: { index: i } }));
        await Promise.all(promises);

        const stats = manager.getStats();
        expect(stats.waiting).toBe(150);
      } finally {
        manager.shutdown();
        db.cleanup();
      }
    });
  });

  describe('2. High Volume Processing', () => {
    test('processes 150 jobs end-to-end', async () => {
      const db = createTempDb();
      const manager = new QueueManager({ dataPath: db.dataPath });
      try {
        for (let i = 0; i < 150; i++) {
          await manager.push('process-queue', { data: { index: i } });
        }

        let processed = 0;
        while (processed < 150) {
          const job = await manager.pull('process-queue', 0);
          if (job) {
            await manager.ack(job.id, { result: 'done' });
            processed++;
          }
        }

        const stats = manager.getStats();
        expect(stats.completed).toBe(150);
        expect(stats.waiting).toBe(0);
        expect(stats.active).toBe(0);
      } finally {
        manager.shutdown();
        db.cleanup();
      }
    });
  });

  describe('3. Multiple Queues', () => {
    test('handles 5 queues with 40 jobs each', async () => {
      const db = createTempDb();
      const manager = new QueueManager({ dataPath: db.dataPath });
      try {
        const QUEUE_COUNT = 5;
        const JOBS_PER_QUEUE = 40;

        for (let q = 0; q < QUEUE_COUNT; q++) {
          for (let j = 0; j < JOBS_PER_QUEUE; j++) {
            await manager.push(`multi-queue-${q}`, { data: { queue: q, job: j } });
          }
        }

        let stats = manager.getStats();
        expect(stats.waiting).toBe(QUEUE_COUNT * JOBS_PER_QUEUE);

        let totalProcessed = 0;
        for (let q = 0; q < QUEUE_COUNT; q++) {
          for (let j = 0; j < JOBS_PER_QUEUE; j++) {
            const job = await manager.pull(`multi-queue-${q}`, 0);
            if (job) {
              await manager.ack(job.id, {});
              totalProcessed++;
            }
          }
        }

        expect(totalProcessed).toBe(QUEUE_COUNT * JOBS_PER_QUEUE);
        stats = manager.getStats();
        expect(stats.completed).toBe(QUEUE_COUNT * JOBS_PER_QUEUE);
      } finally {
        manager.shutdown();
        db.cleanup();
      }
    });
  });

  describe('4. Concurrent Workers Simulation', () => {
    test('simulates 5 workers processing concurrently', async () => {
      const db = createTempDb();
      const manager = new QueueManager({ dataPath: db.dataPath });
      try {
        const TOTAL_JOBS = 100;
        const WORKER_COUNT = 5;

        for (let i = 0; i < TOTAL_JOBS; i++) {
          await manager.push('worker-queue', { data: { index: i } });
        }

        const processedByWorker: number[] = Array(WORKER_COUNT).fill(0);
        const workerPromises = Array(WORKER_COUNT)
          .fill(null)
          .map(async (_, workerId) => {
            while (true) {
              const job = await manager.pull('worker-queue', 0);
              if (!job) break;
              await Bun.sleep(Math.random() * 2);
              await manager.ack(job.id, { worker: workerId });
              processedByWorker[workerId]++;
            }
          });

        await Promise.all(workerPromises);

        const totalProcessed = processedByWorker.reduce((a, b) => a + b, 0);
        expect(totalProcessed).toBe(TOTAL_JOBS);
        for (let i = 0; i < WORKER_COUNT; i++) {
          expect(processedByWorker[i]).toBeGreaterThan(0);
        }
      } finally {
        manager.shutdown();
        db.cleanup();
      }
    });
  });

  describe('5. Priority Under Load', () => {
    test('maintains priority order under load', async () => {
      const db = createTempDb();
      const manager = new QueueManager({ dataPath: db.dataPath });
      try {
        for (let i = 0; i < 100; i++) {
          const priority = i % 3 === 0 ? 10 : i % 3 === 1 ? 5 : 1;
          await manager.push('priority-stress-queue', {
            data: { index: i, priority },
            priority,
          });
        }

        let lastPriority = Infinity;
        let orderCorrect = true;
        for (let i = 0; i < 100; i++) {
          const job = await manager.pull('priority-stress-queue', 0);
          if (job) {
            const currentPriority = (job.data as { priority: number }).priority;
            if (currentPriority > lastPriority) orderCorrect = false;
            lastPriority = currentPriority;
            await manager.ack(job.id, {});
          }
        }

        expect(orderCorrect).toBe(true);
      } finally {
        manager.shutdown();
        db.cleanup();
      }
    });
  });

  describe('6. Failure Recovery', () => {
    test('handles rapid fail/retry cycles', async () => {
      const db = createTempDb();
      const manager = new QueueManager({ dataPath: db.dataPath });
      try {
        for (let i = 0; i < 50; i++) {
          await manager.push('fail-queue', {
            data: { index: i },
            maxAttempts: 3,
            backoff: 1,
          });
        }

        for (let round = 0; round < 5; round++) {
          await Bun.sleep(20);
          while (true) {
            const job = await manager.pull('fail-queue', 0);
            if (!job) break;
            if (Math.random() < 0.5) {
              await manager.fail(job.id, 'Random failure');
            } else {
              await manager.ack(job.id, { success: true });
            }
          }
        }

        const stats = manager.getStats();
        expect(stats.completed + stats.dlq).toBe(50);
      } finally {
        manager.shutdown();
        db.cleanup();
      }
    });
  });

  describe('7. Delayed Jobs Under Load', () => {
    test('handles many delayed jobs correctly', async () => {
      const db = createTempDb();
      const manager = new QueueManager({ dataPath: db.dataPath });
      try {
        for (let i = 0; i < 100; i++) {
          const delay = i % 2 === 0 ? 0 : 60_000;
          await manager.push('delayed-stress-queue', {
            data: { index: i, delayed: delay > 0 },
            delay,
          });
        }

        let stats = manager.getStats();
        expect(stats.waiting).toBe(50);
        expect(stats.delayed).toBe(50);

        let processed = 0;
        while (true) {
          const job = await manager.pull('delayed-stress-queue', 0);
          if (!job) break;
          await manager.ack(job.id, {});
          processed++;
        }
        expect(processed).toBe(50);

        // Promote the delayed half deterministically; processing speed must not
        // decide whether they leak into the first phase under CI load.
        expect(await manager.promoteJobs('delayed-stress-queue', 50)).toBe(50);

        while (true) {
          const job = await manager.pull('delayed-stress-queue', 0);
          if (!job) break;
          await manager.ack(job.id, {});
          processed++;
        }

        expect(processed).toBe(100);
        stats = manager.getStats();
        expect(stats.completed).toBe(100);
      } finally {
        manager.shutdown();
        db.cleanup();
      }
    });
  });

  describe('8. Persistence Under Load', () => {
    test('persists and recovers under load', async () => {
      const db = createTempDb();
      try {
        // Phase 1: Create and fill
        let manager = new QueueManager({ dataPath: db.dataPath });
        for (let i = 0; i < 200; i++) {
          await manager.push('persist-stress-queue', { data: { index: i } });
        }
        let stats = manager.getStats();
        expect(stats.waiting).toBe(200);
        manager.shutdown();

        // Phase 2: Recover and partial process
        manager = new QueueManager({ dataPath: db.dataPath });
        stats = manager.getStats();
        expect(stats.waiting).toBe(200);

        for (let i = 0; i < 100; i++) {
          const job = await manager.pull('persist-stress-queue', 0);
          if (job) await manager.ack(job.id, {});
        }
        stats = manager.getStats();
        expect(stats.completed).toBe(100);
        expect(stats.waiting).toBe(100);
        manager.shutdown();

        // Phase 3: Recover again and finish
        manager = new QueueManager({ dataPath: db.dataPath });
        stats = manager.getStats();
        expect(stats.waiting).toBe(100);

        for (let i = 0; i < 100; i++) {
          const job = await manager.pull('persist-stress-queue', 0);
          if (job) await manager.ack(job.id, {});
        }
        stats = manager.getStats();
        // 100 recovered from Phase 2 + 100 freshly acked in Phase 3 (issue #84 fix).
        expect(stats.completed).toBe(200);
        manager.shutdown();
      } finally {
        db.cleanup();
      }
    });
  });

  describe('9. Edge Cases', () => {
    let manager: QueueManager;
    let db: ReturnType<typeof createTempDb>;

    beforeEach(() => {
      db = createTempDb();
      manager = new QueueManager({ dataPath: db.dataPath });
    });

    afterEach(() => {
      manager.shutdown();
      db.cleanup();
    });

    test('handles very long queue names', async () => {
      const longName = 'q'.repeat(200);
      const job = await manager.push(longName, { data: { test: true } });
      expect(job).toBeDefined();

      const pulled = await manager.pull(longName, 0);
      expect(pulled).toBeDefined();
    });

    test('handles special characters in queue names', async () => {
      const specialNames = [
        'queue-with-dash',
        'queue_with_underscore',
        'queue.with.dot',
        'queue:with:colon',
      ];

      for (const name of specialNames) {
        const job = await manager.push(name, { data: { queue: name } });
        expect(job).toBeDefined();

        const pulled = await manager.pull(name, 0);
        expect(pulled).toBeDefined();
        await manager.ack(pulled!.id, {});
      }
    });

    test('handles null and undefined in job data', async () => {
      const job1 = await manager.push('null-queue', { data: null });
      const job2 = await manager.push('null-queue', {
        data: { value: null, nested: { deep: null } },
      });

      expect(job1).toBeDefined();
      expect(job2).toBeDefined();

      const pulled1 = await manager.pull('null-queue', 0);
      const pulled2 = await manager.pull('null-queue', 0);

      expect(pulled1!.data).toBeNull();
      expect((pulled2!.data as any).value).toBeNull();
    });

    test('handles empty strings in job data', async () => {
      const job = await manager.push('empty-string-queue', {
        data: { name: '', nested: { value: '' } },
      });

      const pulled = await manager.pull('empty-string-queue', 0);
      expect(pulled?.id).toBe(job.id);
      expect((pulled!.data as any).name).toBe('');
    });

    test('handles deeply nested objects', async () => {
      const deepObject: any = { level: 0 };
      let current = deepObject;
      for (let i = 1; i <= 50; i++) {
        current.nested = { level: i };
        current = current.nested;
      }

      const job = await manager.push('deep-queue', { data: deepObject });
      const pulled = await manager.pull('deep-queue', 0);
      expect(pulled?.id).toBe(job.id);

      let depth = 0;
      let obj = pulled!.data as any;
      while (obj?.nested) {
        depth++;
        obj = obj.nested;
      }
      expect(depth).toBe(50);
    });
  });
});
