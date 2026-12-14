import { describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import type { QueueJobCounts } from '../src/application/queueStatsAggregator';
import { QueueCountsScheduler } from '../src/infrastructure/server/queueCountsScheduler';

describe('QueueCountsScheduler', () => {
  test('coalesces repeated events and aggregates all pending queues once', async () => {
    const manager = new QueueManager();
    const emitted: Array<{ queue: string; counts: QueueJobCounts }> = [];
    const scheduler = new QueueCountsScheduler(manager, (queue, counts) => {
      emitted.push({ queue, counts });
    });

    try {
      await manager.push('queue-a', { data: { n: 1 } });
      await manager.push('queue-a', { data: { n: 2 } });
      await manager.push('queue-a', { data: { n: 3 }, delay: 60_000 });
      await manager.push('queue-b', { data: { n: 4 } });

      for (let i = 0; i < 1_000; i++) scheduler.schedule('queue-a');
      scheduler.schedule('queue-b');
      await Bun.sleep(40);

      expect(emitted.map((entry) => entry.queue)).toEqual(['queue-a', 'queue-b']);
      expect(emitted[0].counts).toMatchObject({
        waiting: 2,
        delayed: 1,
        active: 0,
        completed: 0,
        failed: 0,
      });
      expect(emitted[1].counts).toMatchObject({
        waiting: 1,
        delayed: 0,
        active: 0,
        completed: 0,
        failed: 0,
      });

      // Stopping clears pending queues without emitting.
      scheduler.schedule('queue-a');
      scheduler.stop();
      await Bun.sleep(30);
      expect(emitted).toHaveLength(2);
    } finally {
      scheduler.stop();
      manager.shutdown();
    }
  });
});
