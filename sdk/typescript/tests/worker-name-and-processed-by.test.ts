/**
 * Unit and wire-framing tests for `Job.processedBy`, `WorkerOptions.name`
 * validation/trimming, `PULLB.workerName` framing, and `BunqueueOptions.workerName`.
 */

import { describe, expect, test } from 'bun:test';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { buildPullCommand, buildRegisterCommand, type WorkerOptions } from '../src/worker-types.js';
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

describe('legacy Job.processedBy', () => {
  test('returns undefined when absent or null, and returns string when set', () => {
    expect(new Job({ id: '1', queue: 'q', data: {} }).processedBy).toBeUndefined();
    expect(
      new Job({ id: '2', queue: 'q', data: {}, processedBy: undefined }).processedBy
    ).toBeUndefined();
    expect(
      new Job({ id: '3', queue: 'q', data: {}, processedBy: null }).processedBy
    ).toBeUndefined();
    for (const bad of ['', 42, true, {}]) {
      expect(
        new Job({ id: 'bad', queue: 'q', data: {}, processedBy: bad }).processedBy
      ).toBeUndefined();
    }
    expect(
      new Job({ id: '4', queue: 'q', data: {}, processedBy: 'worker-alpha' }).processedBy
    ).toBe('worker-alpha');
  });
});

describe('legacy Worker name validation & wire framing', () => {
  const make = (opts: WorkerOptions) => new Worker('name-unit', noop, { autorun: false, ...opts });

  test('defaults to workerId when omitted and trims valid names up to 256 chars', () => {
    const unnamed = make({});
    expect(unnamed.customName).toBeUndefined();
    expect(unnamed.name).toBe(unnamed.workerId);

    const explicitUndef = make({ name: undefined });
    expect(explicitUndef.customName).toBeUndefined();
    expect(explicitUndef.name).toBe(explicitUndef.workerId);

    const trimmed = make({ name: '  billing-worker-1  ' });
    expect(trimmed.customName).toBe('billing-worker-1');
    expect(trimmed.name).toBe('billing-worker-1');

    const maxLen = 'w'.repeat(256);
    expect(make({ name: maxLen }).name).toBe(maxLen);
    expect(make({ name: `  ${maxLen}  ` }).name).toBe(maxLen);
  });

  test('rejects non-string names with TypeError and empty/whitespace/NUL/>256 with RangeError', () => {
    const expectedMsg = 'Worker: name must be a non-empty string (max 256 chars)';

    for (const bad of [null, 42, true, false, {}, ['worker']]) {
      expect(() => make({ name: bad as unknown as string })).toThrow(TypeError);
      expect(() => make({ name: bad as unknown as string })).toThrow(expectedMsg);
    }

    for (const bad of ['', '   ', '\t\n ', 'bad\0name', '\0', '  a\0b  ', 'x'.repeat(257)]) {
      expect(() => make({ name: bad })).toThrow(RangeError);
      expect(() => make({ name: bad })).toThrow(expectedMsg);
    }
  });

  test('buildPullCommand omits workerName when unnamed and emits trimmed workerName when named', () => {
    const unnamed = make({});
    const unnamedPull = buildPullCommand(unnamed, 4);
    expect('workerName' in unnamedPull).toBe(false);
    expect(unnamedPull.owner).toBe(unnamed.workerId);
    expect(buildRegisterCommand(unnamed).name).toBe(unnamed.workerId);

    const named = make({ name: '  gpu-node-7  ' });
    const namedPull = buildPullCommand(named, 4);
    expect(namedPull.workerName).toBe('gpu-node-7');
    expect(namedPull.owner).toBe(named.workerId);
    expect(buildRegisterCommand(named).name).toBe('gpu-node-7');

    const directSameAsId = buildPullCommand(
      { queue: 'q', pollTimeoutMs: 0, workerId: 'w-1', name: 'w-1', lockTtlMs: 30_000 },
      4
    );
    expect('workerName' in directSameAsId).toBe(false);

    const directCustom = buildPullCommand(
      { queue: 'q', pollTimeoutMs: 0, workerId: 'w-1', name: 'alpha', lockTtlMs: 30_000 },
      4
    );
    expect(directCustom.workerName).toBe('alpha');
  });

  test('live Worker loop sends workerName on RegisterWorker and PULLB only when named', async () => {
    const brokerPort = await getSharedBrokerPort();
    const capture = async (opts: WorkerOptions, verifyProcessedBy = false) => {
      const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
      const qName = uniqueQueue('worker-name');
      const queue = new Queue(qName, { host: '127.0.0.1', port: brokerPort });
      const worker = new Worker(qName, noop, {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        pollTimeoutMs: 50,
        heartbeatIntervalS: 0,
        ...opts,
      });
      worker.run();
      try {
        await worker.waitUntilReady();
        let processedBy: string | undefined;
        if (verifyProcessedBy) {
          const added = await queue.add('check-processed-by', { ok: true });
          await queue.waitForJob(added.id, 3000);
          processedBy = (await queue.getJob(added.id))?.processedBy;
        }
        await waitFor(
          () =>
            proxy.commands.some((c) => c.cmd === 'RegisterWorker') &&
            proxy.commands.some((c) => c.cmd === 'PULLB')
        );
        const register = proxy.commands.find((c) => c.cmd === 'RegisterWorker')!.payload;
        const pull = proxy.commands.find((c) => c.cmd === 'PULLB')!.payload;
        return { register, pull, workerId: worker.workerId, processedBy };
      } finally {
        await worker.close(true);
        queue.close();
        await proxy.close();
      }
    };

    const named = await capture({ name: '  live-worker  ' }, true);
    expect(named.register.name).toBe('live-worker');
    expect(named.pull.workerName).toBe('live-worker');
    expect(named.pull.owner).toBe(named.workerId);
    expect(named.processedBy).toBe('live-worker');

    const unnamed = await capture({});
    expect(unnamed.register.name).toBe(unnamed.workerId);
    expect('workerName' in unnamed.pull).toBe(false);
    expect(unnamed.pull.owner).toBe(unnamed.workerId);
  });
});

describe('legacy Bunqueue workerName forwarding & validation', () => {
  test('forwards trimmed workerName, omits when unset, and rejects invalid values', async () => {
    const named = new Bunqueue('simple-named', {
      processor: noop,
      autorun: false,
      workerName: '  simple-alpha  ',
    });
    try {
      expect(named.worker.name).toBe('simple-alpha');
      expect(named.worker.customName).toBe('simple-alpha');
      expect(buildPullCommand(named.worker, 2).workerName).toBe('simple-alpha');
    } finally {
      await named.close(true);
    }

    const unnamed = new Bunqueue('simple-unnamed', {
      processor: noop,
      autorun: false,
    });
    try {
      expect(unnamed.worker.customName).toBeUndefined();
      expect('workerName' in buildPullCommand(unnamed.worker, 2)).toBe(false);
    } finally {
      await unnamed.close(true);
    }

    expect(
      () =>
        new Bunqueue('bad-name', {
          processor: noop,
          autorun: false,
          workerName: 123 as unknown as string,
        })
    ).toThrow(TypeError);
    for (const bad of ['', '   ', 'bad\0worker', 'y'.repeat(257)]) {
      expect(
        () => new Bunqueue('bad-name', { processor: noop, autorun: false, workerName: bad })
      ).toThrow(RangeError);
    }
  });
});
