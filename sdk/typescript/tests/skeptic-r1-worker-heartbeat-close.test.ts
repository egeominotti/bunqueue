/**
 * Focused RED -> GREEN regressions for Skeptic R1 MINOR #12 (TypeScript SDK):
 * - Manually transitioned deliveries (`moveToDelayed`, `changeDelay`, etc.) are
 *   excluded from `JobHeartbeatB` and `Heartbeat.activeJobs` immediately while
 *   the processor is still running.
 * - Processor self-close detaches `closingPromise` safely with `.catch(() => {})`
 *   so an error during `performClose()` never triggers an unhandled rejection
 *   when no external caller awaits `close()`.
 */

import { describe, expect, test } from 'bun:test';
import { serializeCommand } from '../src/serialization.js';
import { Worker } from '../src/worker.js';
import { sendWorkerHeartbeat } from '../src/worker-heartbeat.js';
import type { ActiveDelivery } from '../src/worker-types.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
type Cmd = Record<string, unknown>;
type CallFn = (cmd: Cmd, t?: number) => Promise<Cmd>;

function stubWorker(w: Worker, fn: CallFn): Cmd[] {
  const sent: Cmd[] = [];
  (w.connection as unknown as { call: CallFn }).call = async (c, t) => {
    serializeCommand(c as { cmd: string }, '1');
    sent.push(c);
    return fn(c, t);
  };
  return sent;
}

describe('Skeptic R1 MINOR #12: external-transition heartbeat filter & self-close rejection safety', () => {
  test('sendWorkerHeartbeat omits handledExternally deliveries from JobHeartbeatB and activeJobs', async () => {
    const calls: Cmd[] = [];
    const deliveries = new Set<ActiveDelivery>([
      { id: 'j-ext', token: 't-ext', cancelled: false, handledExternally: true },
      { id: 'j-live', token: 't-live', cancelled: false, handledExternally: false },
    ]);

    await sendWorkerHeartbeat({
      workerId: 'w-ext-filter',
      activeDeliveries: deliveries,
      isStopped: () => false,
      getProcessed: () => 0,
      getFailed: () => 0,
      safeCall: async (cmd) => {
        calls.push(cmd);
        return true;
      },
    });

    const hb = calls.find((c) => c.cmd === 'Heartbeat');
    const jhb = calls.find((c) => c.cmd === 'JobHeartbeatB');
    expect(hb?.activeJobs).toBe(1);
    expect(jhb?.ids).toEqual(['j-live']);
    expect(jhb?.tokens).toEqual(['t-live']);

    // When every delivery is handledExternally, JobHeartbeatB is skipped completely.
    calls.length = 0;
    await sendWorkerHeartbeat({
      workerId: 'w-ext-only',
      activeDeliveries: new Set<ActiveDelivery>([
        { id: 'j-ext', token: 't-ext', cancelled: false, handledExternally: true },
      ]),
      isStopped: () => false,
      getProcessed: () => 0,
      getFailed: () => 0,
      safeCall: async (cmd) => {
        calls.push(cmd);
        return true;
      },
    });
    expect(calls.find((c) => c.cmd === 'Heartbeat')?.activeJobs).toBe(0);
    expect(calls.filter((c) => c.cmd === 'JobHeartbeatB')).toHaveLength(0);
  });

  test('Worker omits moveToDelayed and changeDelay jobs from JobHeartbeatB while processor still awaits', async () => {
    let pulled = false;
    let releaseAll!: () => void;
    const hold = new Promise<void>((r) => (releaseAll = r));
    const readyFlags = new Set<string>();
    let markReady!: () => void;
    const allReady = new Promise<void>((r) => (markReady = r));

    const recordReady = (id: string) => {
      readyFlags.add(id);
      if (readyFlags.size === 3) markReady();
    };

    let capture = false;
    const capturedJobHbIds: string[][] = [];
    const capturedActiveJobs: number[] = [];

    const w = new Worker(
      'ext-hb-live',
      async (job) => {
        if (job.id === 'j-delay') {
          await job.moveToDelayed(5000);
          recordReady(job.id);
          await hold;
          return 'ignored-delay';
        }
        if (job.id === 'j-chg') {
          await job.changeDelay(5000);
          recordReady(job.id);
          await hold;
          return 'ignored-chg';
        }
        recordReady(job.id);
        await hold;
        return 'ok-live';
      },
      { autorun: false, concurrency: 3, heartbeatIntervalS: 0.015, pollTimeoutMs: 0 }
    );

    const sent = stubWorker(w, async (c) => {
      if (capture && c.cmd === 'JobHeartbeatB') {
        capturedJobHbIds.push([...(c.ids as string[])]);
      }
      if (capture && c.cmd === 'Heartbeat') {
        capturedActiveJobs.push(Number(c.activeJobs));
      }
      if (c.cmd === 'PULLB' && !pulled) {
        pulled = true;
        return {
          ok: true,
          jobs: [
            { id: 'j-delay', queue: 'ext-hb-live', data: {} },
            { id: 'j-chg', queue: 'ext-hb-live', data: {} },
            { id: 'j-live', queue: 'ext-hb-live', data: {} },
          ],
          tokens: ['t-delay', 't-chg', 't-live'],
        };
      }
      if (c.cmd === 'PULLB') return { ok: true, jobs: [], tokens: [] };
      return { ok: true };
    });

    w.run();
    await w.waitUntilReady();
    await allReady;

    capture = true;
    await sleep(75);
    capture = false;

    releaseAll();
    await w.close(false);

    expect(capturedJobHbIds.length).toBeGreaterThan(0);
    for (const batch of capturedJobHbIds) {
      expect(batch).toEqual(['j-live']);
    }
    expect(capturedActiveJobs.length).toBeGreaterThan(0);
    for (const count of capturedActiveJobs) {
      expect(count).toBe(1);
    }
    expect(sent.filter((c) => c.cmd === 'ACK').map((c) => c.id)).toEqual(['j-live']);
  });

  test('processor self-close without external close() awaiter causes no unhandled rejection', async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on('unhandledRejection', onUnhandled);

    try {
      let pulled = false;
      let selfClosed!: () => void;
      const doneSelfClose = new Promise<void>((r) => (selfClosed = r));

      const w = new Worker(
        'self-close-safe',
        async () => {
          await w.close(false);
          selfClosed();
          return 'ok';
        },
        { autorun: false, heartbeatIntervalS: 0, pollTimeoutMs: 0 }
      );

      stubWorker(w, async (c) => {
        if (c.cmd === 'PULLB' && !pulled) {
          pulled = true;
          return {
            ok: true,
            jobs: [{ id: 'j-self', queue: 'self-close-safe', data: {} }],
            tokens: ['t-self'],
          };
        }
        return c.cmd === 'PULLB' ? { ok: true, jobs: [], tokens: [] } : { ok: true };
      });
      (w.connection as unknown as { close: () => void }).close = () => {
        throw new Error('simulated close teardown failure');
      };

      w.run();
      await w.waitUntilReady();
      await doneSelfClose;
      // Allow performClose() to finish and reject while no external caller awaits close().
      await sleep(80);

      expect(unhandled).toHaveLength(0);
      // An external caller that later awaits close() must still observe the real rejection.
      await expect(w.close(false)).rejects.toThrow('simulated close teardown failure');
    } finally {
      process.off('unhandledRejection', onUnhandled);
    }
  });
});
