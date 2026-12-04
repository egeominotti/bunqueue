import { describe, expect, test } from 'bun:test';
import { CronScheduler } from '../src/infrastructure/scheduler/cronScheduler';

describe('6-field sub-48s cron schedule must not be falsely skipped as overlap', () => {
  test('fires consecutive 10-second 6-field cron runs without false 48s overlap skip', async () => {
    const scheduler = new CronScheduler();
    const pushed: Array<{ queue: string; data: unknown }> = [];
    scheduler.setPushCallback(async (queue, input) => {
      pushed.push({ queue, data: input.data });
    });

    const origNow = Date.now;
    let fakeNow = Date.UTC(2026, 5, 1, 12, 0, 0);
    Date.now = () => fakeNow;

    try {
      const cron = scheduler.add({
        name: 'every-10s',
        queue: 'cron-10s-q',
        data: { kind: 'ten-sec' },
        schedule: '*/10 * * * * *',
      });
      // Advance through 4 consecutive 10-second boundaries (12:00:10, 12:00:20, 12:00:30, 12:00:40)
      const internal = scheduler as unknown as { tick: () => Promise<void> };
      for (let step = 1; step <= 4; step++) {
        fakeNow = Date.UTC(2026, 5, 1, 12, 0, step * 10);
        await internal.tick();
      }

      expect(cron.schedule).toBe('*/10 * * * * *');
      expect(pushed).toHaveLength(4);
    } finally {
      Date.now = origNow;
      scheduler.stop();
    }
  });
});
