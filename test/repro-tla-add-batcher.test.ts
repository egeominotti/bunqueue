/**
 * Reproduce-first regressions for TLA-2 (SdkAddBatcher.tla):
 * - Overlapping flushes prematurely flip `flushing = false` while a sibling flush is still active.
 * - `waitForInFlight()` returns before flushes triggered during an active wait finish.
 * - `flushOnce()` resolves with `undefined` instead of rejecting when `flushCb` returns a short array.
 */

import { describe, expect, test } from 'bun:test';
import { AddBatcher } from '../src/client/queue/addBatcher';
import type { Job } from '../src/client/types';

describe('TLA-2: AddBatcher concurrent flush & short-response safety', () => {
  test('overlapping flushes keep flushing active until all complete and waitForInFlight drains cascading flushes', async () => {
    const resolvers: Array<(jobs: Job<unknown>[]) => void> = [];
    const batcher = new AddBatcher<unknown>({ maxSize: 1, maxDelayMs: 50 }, (jobs) => {
      return new Promise<Job<unknown>[]>((resolve) => {
        resolvers.push((out) => resolve(out));
        void jobs;
      });
    });

    // Enqueue j1 (starts flush #1) and j2 (maxSize=1 starts overlapping flush #2)
    const p1 = batcher.enqueue('a', { i: 1 });
    const p2 = batcher.enqueue('b', { i: 2 });
    expect(resolvers.length).toBe(2);

    // Finish flush #1 while flush #2 is STILL in flight:
    // internal flushing state MUST remain true (activeFlushes === 1) until flush #2 finishes!
    resolvers[0]([{ id: '1' } as Job<unknown>]);
    await p1;

    // Now enqueue j3 while flush #2 is STILL in flight with maxSize=5? Use a second batcher with maxSize=2
    // to directly observe whether j3 triggers an immediate unbatched flush (proving flushing flipped false!).
    let flushCalls = 0;
    const r2: Array<() => void> = [];
    const b2 = new AddBatcher<unknown>({ maxSize: 2, maxDelayMs: 100 }, (jobs) => {
      flushCalls += 1;
      const snapshot = jobs.map((_, idx) => ({ id: `${flushCalls}-${idx}` }) as Job<unknown>);
      return new Promise<Job<unknown>[]>((resolve) => {
        r2.push(() => resolve(snapshot));
      });
    });

    const a1 = b2.enqueue('x', 1); // flush #1 (size 1, !flushing)
    const a2 = b2.enqueue('x', 2);
    const a3 = b2.enqueue('x', 3); // hits maxSize=2 -> overlapping flush #2
    expect(flushCalls).toBe(2);

    // Complete flush #1 while flush #2 is STILL pending, and let flush #1's finally run
    r2[0]();
    await a1;
    await Promise.resolve();

    // Enqueue a4 (only 1 item < maxSize=2): because flush #2 is STILL active,
    // a4 MUST buffer instead of starting flush #3 immediately!
    const a4 = b2.enqueue('x', 4);
    expect(flushCalls).toBe(2);

    // Complete flush #2 and also verify waitForInFlight() waits for any flush spawned while waiting
    let spawnedDuringWait = false;
    const waitPromise = b2.waitForInFlight().then(() => {
      expect(spawnedDuringWait).toBe(true);
    });
    r2[1]();
    await Promise.all([a2, a3]);
    // Flush #2's while-loop drains a4 as flush #3 before exiting!
    spawnedDuringWait = true;
    r2[2]?.();
    await Promise.all([a4, waitPromise]);

    resolvers[1]([{ id: '2' } as Job<unknown>]);
    await p2;
    batcher.stop();
    b2.stop();
  });

  test('flushOnce rejects callers instead of resolving undefined on short broker response', async () => {
    let releaseFirst!: () => void;
    let callNum = 0;
    const batcher = new AddBatcher<unknown>({ maxSize: 2, maxDelayMs: 50 }, async () => {
      callNum += 1;
      if (callNum === 1) {
        await new Promise<void>((r) => {
          releaseFirst = r;
        });
        return [{ id: 'first' } as Job<unknown>];
      }
      // Short response for the 2-item batch [p1, p2]
      return [{ id: 'only-one' } as Job<unknown>];
    });
    const p0 = batcher.enqueue('seed', 0);
    const p1 = batcher.enqueue('a', 1);
    const p2 = batcher.enqueue('b', 2);
    releaseFirst();
    expect((await p0).id).toBe('first');
    await expect(p1).rejects.toThrow(/mismatch|short|expected 2/i);
    await expect(p2).rejects.toThrow(/mismatch|short|expected 2/i);
    batcher.stop();
  });
});
