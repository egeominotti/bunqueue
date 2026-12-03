import { describe, test, expect, beforeEach, afterEach } from 'bun:test';
import type { QueueManager } from '../src/application/queueManager';
import { raceConditionsFixture } from './support/race-conditions-fixture';

describe('Race Condition Concurrency Volume', () => {
  let qm: QueueManager;

  const fixture = raceConditionsFixture();
  beforeEach(async () => {
    qm = await fixture.create();
  });
  afterEach(() => fixture.close());

  test('200 concurrent push operations', async () => {
    const COUNT = 200;
    const pushes = Array.from({ length: COUNT }, (_, i) => qm.push('bench-push', { data: { i } }));
    await Promise.all(pushes);

    const stats = qm.getStats();
    expect(stats.waiting).toBe(COUNT);
  });

  test('100 concurrent pull operations', async () => {
    const COUNT = 100;
    for (let i = 0; i < COUNT; i++) {
      await qm.push('bench-pull', { data: { i } });
    }

    const pulls = Array.from({ length: COUNT }, () => qm.pull('bench-pull', 0));
    const results = await Promise.all(pulls);
    const pulled = results.filter((r) => r !== null).length;

    expect(pulled).toBe(COUNT);
  });

  test('mixed concurrent operations (push/pull/ack)', async () => {
    const ITERATIONS = 100;
    const operations: Promise<unknown>[] = [];

    for (let i = 0; i < ITERATIONS; i++) {
      operations.push(qm.push('bench-mixed', { data: { i } }));
      operations.push(
        qm.pull('bench-mixed', 0).then(async (job) => {
          if (job) {
            await qm.ack(job.id, {});
            return true;
          }
          return false;
        })
      );
    }

    await Promise.all(operations);

    while (true) {
      const job = await qm.pull('bench-mixed', 0);
      if (!job) break;
      await qm.ack(job.id, {});
    }

    const stats = qm.getStats();
    expect(stats.waiting).toBe(0);
    expect(stats.active).toBe(0);
  });

  test('client disconnect/release under load', async () => {
    const CLIENTS = 10;
    const JOBS_PER_CLIENT = 20;

    for (let c = 0; c < CLIENTS; c++) {
      for (let j = 0; j < JOBS_PER_CLIENT; j++) {
        await qm.push('bench-release', { data: { c, j } });
      }
    }

    for (let c = 0; c < CLIENTS; c++) {
      for (let j = 0; j < JOBS_PER_CLIENT; j++) {
        const job = await qm.pull('bench-release', 0);
        if (job) qm.registerClientJob(`client-${c}`, job.id);
      }
    }

    const releases = Array.from({ length: CLIENTS }, (_, c) => qm.releaseClientJobs(`client-${c}`));
    const results = await Promise.all(releases);
    const totalReleased = results.reduce((a, b) => a + b, 0);

    expect(totalReleased).toBe(CLIENTS * JOBS_PER_CLIENT);
  });
});
