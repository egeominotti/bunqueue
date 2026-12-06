/**
 * RED -> GREEN regressions for TypeScript SDK production-grade v2 Findings #11 & #12:
 * - #11: Job.changeDelay() suppresses auto-ACK when bound to a worker token.
 * - #12: AckBatcher evidence/auth fallback guards, 10k maxSize/JobHeartbeatB chunking,
 *        Heartbeat Worker-not-found reregister.
 */

import { describe, expect, test } from 'bun:test';
import { AckBatcher } from '../src/ack-batcher.js';
import type { Connection } from '../src/connection.js';
import { AuthError, CommandError } from '../src/errors.js';
import { serializeCommand } from '../src/serialization.js';
import { resolveWorkerOptions } from '../src/validation.js';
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

describe('Prod v2 #11 & #12: Job.changeDelay, AckBatcher & JobHeartbeatB hardening', () => {
  test('#11: Job.changeDelay() suppresses auto-ACK on worker-bound job', async () => {
    let pulled = false;
    const w = new Worker(
      'chg-delay',
      async (job) => {
        await job.changeDelay(5000);
        return 'should-not-ack';
      },
      { autorun: false, heartbeatIntervalS: 0, pollTimeoutMs: 0 }
    );
    const sent = stubWorker(w, async (c) => {
      if (c.cmd === 'PULLB' && !pulled) {
        pulled = true;
        return { ok: true, jobs: [{ id: 'jd1', queue: 'chg-delay', data: {} }], tokens: ['td1'] };
      }
      return c.cmd === 'PULLB' ? { ok: true, jobs: [], tokens: [] } : { ok: true };
    });
    w.run();
    await w.waitUntilReady();
    await sleep(40);
    await w.close(false);
    expect(sent.some((c) => c.cmd === 'ChangeDelay' && c.id === 'jd1' && c.token === 'td1')).toBe(
      true
    );
    expect(sent.filter((c) => c.cmd === 'ACK')).toHaveLength(0);
  });

  test('#12a/b: AckBatcher skips fallback on malformed evidence & auth errors, keeps fallback on per-job lock token error', async () => {
    const cmds1: string[] = [];
    const c1 = {
      isClosed: false,
      async call(cmd: Cmd) {
        cmds1.push(String(cmd.cmd));
        return { ok: true, data: { ignoredIndices: [999] } };
      },
    } as unknown as Connection;
    const b1 = new AckBatcher(c1, 10, 50);
    const errs1: unknown[] = [];
    b1.add({ id: 'a', token: 'ta', result: 1, onSettled: (e) => errs1.push(e) });
    b1.add({ id: 'b', token: 'tb', result: 2, onSettled: (e) => errs1.push(e) });
    await b1.flushAll();
    expect(cmds1).toEqual(['ACKB']);
    expect(errs1.every((e) => e instanceof CommandError)).toBe(true);

    for (const authErr of [new AuthError('denied'), new CommandError('Not authenticated')]) {
      const cmds2: string[] = [];
      const c2 = {
        isClosed: false,
        async call(cmd: Cmd) {
          cmds2.push(String(cmd.cmd));
          throw authErr;
        },
      } as unknown as Connection;
      const b2 = new AckBatcher(c2, 10, 50);
      b2.add({ id: 'a', token: 'ta', result: 1, onSettled: () => {} });
      b2.add({ id: 'b', token: 'tb', result: 2, onSettled: () => {} });
      await b2.flushAll();
      expect(cmds2).toEqual(['ACKB']);
    }

    // Per-job Invalid lock token MUST still isolate siblings via individual ACK fallback.
    const cmds3: string[] = [];
    const c3 = {
      isClosed: false,
      async call(cmd: Cmd) {
        cmds3.push(`${cmd.cmd}:${cmd.id ?? ''}`);
        if (cmd.cmd === 'ACKB') throw new CommandError('Invalid lock token');
        if (cmd.cmd === 'ACK' && cmd.id === 'bad') throw new CommandError('Invalid lock token');
        return { ok: true };
      },
    } as unknown as Connection;
    const b3 = new AckBatcher(c3, 10, 50);
    const results3: Record<string, boolean | undefined> = {};
    b3.add({ id: 'ok', token: 't1', result: 1, onSettled: (_e, a) => (results3.ok = a) });
    b3.add({ id: 'bad', token: 't2', result: 2, onSettled: (_e, a) => (results3.bad = a) });
    await b3.flushAll();
    expect(cmds3).toEqual(['ACKB:', 'ACK:ok', 'ACK:bad']);
    expect(results3).toEqual({ ok: true, bad: undefined });
  });

  test('#12c/d: clamps ackBatch.maxSize to 10k, chunks JobHeartbeatB, and flags reregister on Heartbeat Worker not found', async () => {
    expect(
      resolveWorkerOptions({ ackBatch: { enabled: true, maxSize: 25_000 } }).ackBatch?.maxSize
    ).toBe(10_000);
    const deliveries = new Set<ActiveDelivery>();
    for (let i = 0; i < 10_005; i++) {
      deliveries.add({ id: `j-${i}`, token: `t-${i}`, cancelled: false, handledExternally: false });
    }
    const hbBatches: number[] = [];
    let reregistered = false;
    await sendWorkerHeartbeat({
      workerId: 'w-chunk',
      activeDeliveries: deliveries,
      isStopped: () => false,
      getProcessed: () => 0,
      getFailed: () => 0,
      safeCall: async (cmd, onError) => {
        if (cmd.cmd === 'Heartbeat') {
          onError?.(new CommandError('Worker not found'));
          return false;
        }
        if (cmd.cmd === 'JobHeartbeatB') hbBatches.push((cmd.ids as string[]).length);
        return true;
      },
      onWorkerNotFound: () => {
        reregistered = true;
      },
    });
    expect(hbBatches).toEqual([10_000, 5]);
    expect(reregistered).toBe(true);
  });
});
