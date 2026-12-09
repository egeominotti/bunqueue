/**
 * Unit tests for legacy `RateGate` O(1) weighted budget accounting,
 * oversize admission on empty windows, per-group isolation, and `Bunqueue` forwarding.
 */

import { describe, expect, test } from 'bun:test';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { RateGate } from '../src/bunqueue/rate-gate.js';
import { Job } from '../src/job.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const noop = async () => 'ok';

describe('legacy RateGate weighted budget accounting', () => {
  test('enforces weighted budget in O(1) space and admits oversize jobs on empty window', async () => {
    const gate = new RateGate({ max: 100_000, duration: 120 });
    try {
      const t0 = performance.now();
      await gate.acquire('g', undefined, 60_000);
      await gate.acquire('g', undefined, 40_000);
      expect(performance.now() - t0).toBeLessThan(30);

      const tBlocked = performance.now();
      await gate.acquire('g', undefined, 10_000);
      expect(performance.now() - tBlocked).toBeGreaterThanOrEqual(85);

      const tOver = performance.now();
      await gate.acquire('g', undefined, 10_000_000);
      expect(performance.now() - tOver).toBeGreaterThanOrEqual(85);
      expect(performance.now() - tOver).toBeLessThan(400);

      const win = (
        gate as unknown as { windows: Map<string, { timestamps: number[] }> }
      ).windows.get('g');
      expect(win?.timestamps.length).toBeLessThanOrEqual(2);

      const tTail = performance.now();
      await gate.acquire('g', undefined, 1);
      expect(performance.now() - tTail).toBeGreaterThanOrEqual(85);
    } finally {
      gate.destroy();
    }
  });

  test('isolates weighted budgets per groupKey and passes job.weight from Bunqueue', async () => {
    const gate = new RateGate({ max: 1000, duration: 150, groupKey: 'tenant' });
    try {
      await gate.acquire(gate.groupFor({ tenant: 'a' }), undefined, 900);
      const tB = performance.now();
      await gate.acquire(gate.groupFor({ tenant: 'b' }), undefined, 900);
      expect(performance.now() - tB).toBeLessThan(30);
    } finally {
      gate.destroy();
    }

    const app = new Bunqueue('weighted-rg', {
      processor: noop,
      rateLimit: { max: 1000, duration: 120 },
      autorun: false,
    });
    const runJob = (j: Job<unknown>) =>
      (app as unknown as { processJob(job: Job<unknown>): Promise<unknown> }).processJob(j);
    try {
      await runJob(new Job({ id: 'w1', queue: 'weighted-rg', name: 'op', data: {}, weight: 700 }));
      const tSecond = performance.now();
      const second = runJob(
        new Job({ id: 'w2', queue: 'weighted-rg', name: 'op', data: {}, weight: 500 })
      );
      let settled = false;
      void second.then(() => (settled = true));
      await sleep(30);
      expect(settled).toBe(false);
      await second;
      expect(performance.now() - tSecond).toBeGreaterThanOrEqual(85);
    } finally {
      await app.close(true);
    }
  });
});
