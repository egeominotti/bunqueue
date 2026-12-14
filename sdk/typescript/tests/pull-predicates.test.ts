/**
 * Unit tests for pull predicates (`minWaitMs`, `minWaiting`, #219) on legacy
 * `Worker` and Simple Mode `Bunqueue`: validation, `PULLB` wire framing, and forwarding.
 */

import { describe, expect, test } from 'bun:test';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { Worker } from '../src/worker.js';
import { buildPullCommand, type WorkerOptions } from '../src/worker-types.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const noop = async () => 'ok';

async function waitFor(check: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitFor timed out');
    await sleep(15);
  }
}

describe('legacy Worker pull predicates: validation & wire framing', () => {
  const make = (opts: WorkerOptions) => new Worker('pred', noop, { autorun: false, ...opts });

  test('defaults to 0 and accepts 0 or positive safe integers', () => {
    const def = make({});
    expect(def.minWaitMs).toBe(0);
    expect(def.minWaiting).toBe(0);

    const zero = make({ minWaitMs: 0, minWaiting: 0 });
    expect(zero.minWaitMs).toBe(0);
    expect(zero.minWaiting).toBe(0);

    const valid = make({ minWaitMs: 250, minWaiting: 3 });
    expect(valid.minWaitMs).toBe(250);
    expect(valid.minWaiting).toBe(3);

    const max = make({
      minWaitMs: Number.MAX_SAFE_INTEGER,
      minWaiting: Number.MAX_SAFE_INTEGER,
    });
    expect(max.minWaitMs).toBe(Number.MAX_SAFE_INTEGER);
    expect(max.minWaiting).toBe(Number.MAX_SAFE_INTEGER);
  });

  test('rejects invalid minWaitMs and minWaiting with TypeError or RangeError', () => {
    for (const field of ['minWaitMs', 'minWaiting'] as const) {
      for (const bad of ['5', null, true, {}]) {
        expect(() => make({ [field]: bad as unknown as number })).toThrow(TypeError);
      }
      for (const bad of [
        -1,
        Number.NaN,
        Number.POSITIVE_INFINITY,
        Number.NEGATIVE_INFINITY,
        1.5,
        Number.MAX_SAFE_INTEGER + 1,
      ]) {
        expect(() => make({ [field]: bad })).toThrow(RangeError);
      }
    }
  });

  test('buildPullCommand omits keys when 0/unset and includes them when > 0', () => {
    const baseCmd = buildPullCommand(make({}), 4);
    expect('minWaitMs' in baseCmd).toBe(false);
    expect('minWaiting' in baseCmd).toBe(false);

    const zeroCmd = buildPullCommand(make({ minWaitMs: 0, minWaiting: 0 }), 4);
    expect('minWaitMs' in zeroCmd).toBe(false);
    expect('minWaiting' in zeroCmd).toBe(false);

    const bothCmd = buildPullCommand(make({ minWaitMs: 500, minWaiting: 3 }), 4);
    expect(bothCmd.minWaitMs).toBe(500);
    expect(bothCmd.minWaiting).toBe(3);

    const onlyWait = buildPullCommand(make({ minWaitMs: 120, minWaiting: 0 }), 4);
    expect(onlyWait.minWaitMs).toBe(120);
    expect('minWaiting' in onlyWait).toBe(false);

    const onlyDepth = buildPullCommand(make({ minWaitMs: 0, minWaiting: 5 }), 4);
    expect('minWaitMs' in onlyDepth).toBe(false);
    expect(onlyDepth.minWaiting).toBe(5);
  });

  test('live Worker pull loop sends predicates on PULLB when > 0 and omits when 0', async () => {
    const brokerPort = await getSharedBrokerPort();
    const capture = async (opts: WorkerOptions) => {
      const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
      const worker = new Worker(uniqueQueue('pred-live'), noop, {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        pollTimeoutMs: 0,
        heartbeatIntervalS: 0,
        ...opts,
      });
      worker.run();
      try {
        await waitFor(() => proxy.commands.some((c) => c.cmd === 'PULLB'));
        return proxy.commands.find((c) => c.cmd === 'PULLB')!.payload;
      } finally {
        await worker.close(true);
        await proxy.close();
      }
    };

    const withPreds = await capture({ minWaitMs: 400, minWaiting: 2 });
    expect(withPreds.minWaitMs).toBe(400);
    expect(withPreds.minWaiting).toBe(2);

    const withoutPreds = await capture({});
    expect('minWaitMs' in withoutPreds).toBe(false);
    expect('minWaiting' in withoutPreds).toBe(false);
  });
});

describe('legacy Bunqueue pull predicates forwarding', () => {
  test('forwards minWaitMs and minWaiting to internal Worker and rejects invalid values', async () => {
    const app = new Bunqueue('simple-pred', {
      processor: noop,
      autorun: false,
      minWaitMs: 350,
      minWaiting: 4,
    });
    try {
      expect(app.worker.minWaitMs).toBe(350);
      expect(app.worker.minWaiting).toBe(4);
      const cmd = buildPullCommand(app.worker, 2);
      expect(cmd.minWaitMs).toBe(350);
      expect(cmd.minWaiting).toBe(4);
    } finally {
      await app.close(true);
    }

    expect(
      () => new Bunqueue('bad-pred', { processor: noop, autorun: false, minWaitMs: -1 })
    ).toThrow(RangeError);
    expect(
      () => new Bunqueue('bad-pred', { processor: noop, autorun: false, minWaiting: '5' as never })
    ).toThrow(TypeError);
  });
});
