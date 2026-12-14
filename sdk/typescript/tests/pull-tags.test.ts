/**
 * Unit and wire-framing tests for worker capability/tag routing (`tags`) on
 * legacy `Worker` / `Bunqueue` and compiled canonical `bunqueue-client`.
 */

import { describe, expect, test } from 'bun:test';
import { Bunqueue as CanonicalBunqueue, Worker as CanonicalWorker } from '../dist/index.js';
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

describe('legacy Worker capability tags: validation & wire framing', () => {
  const make = (opts: WorkerOptions) => new Worker('tags-unit', noop, { autorun: false, ...opts });

  test('defaults to undefined, normalizes empty [], deduplicates, and isolates caller array', () => {
    expect(make({}).tags).toBeUndefined();
    expect(make({ tags: [] }).tags).toBeUndefined();

    const input = ['gpu:h100', 'region:eu', 'gpu:h100', 'model:llama3', 'region:eu'];
    const worker = make({ tags: input });
    expect(worker.tags).toEqual(['gpu:h100', 'region:eu', 'model:llama3']);

    input.push('mutated');
    expect(worker.tags).toEqual(['gpu:h100', 'region:eu', 'model:llama3']);

    const maxCount = Array.from({ length: 64 }, (_, i) => `tag:${i}`);
    expect(make({ tags: maxCount }).tags).toHaveLength(64);

    const maxLen = 'a'.repeat(256);
    expect(make({ tags: [maxLen] }).tags).toEqual([maxLen]);
  });

  test('rejects invalid tags with TypeError or RangeError', () => {
    for (const bad of ['gpu:h100', null, 42, true, {}, new Set(['gpu:h100'])]) {
      expect(() => make({ tags: bad as unknown as string[] })).toThrow(TypeError);
    }
    const sparse = new Array<string>(2);
    sparse[0] = 'gpu:h100';
    for (const bad of [[123], [null], [undefined], ['ok', {}], sparse]) {
      expect(() => make({ tags: bad as unknown as string[] })).toThrow(TypeError);
    }
    for (const bad of [
      [''],
      ['gpu:h100', ''],
      ['x'.repeat(257)],
      ['gpu\0h100'],
      Array.from({ length: 65 }, (_, i) => `tag:${i}`),
      Array.from({ length: 65 }, () => 'dup'),
    ]) {
      expect(() => make({ tags: bad })).toThrow(RangeError);
    }
  });

  test('buildPullCommand omits tags when unset/empty and sends deduplicated tags when non-empty', () => {
    const unsetCmd = buildPullCommand(make({}), 4);
    expect('tags' in unsetCmd).toBe(false);

    const emptyCmd = buildPullCommand(make({ tags: [] }), 4);
    expect('tags' in emptyCmd).toBe(false);

    const directEmpty = buildPullCommand(
      { queue: 'q', pollTimeoutMs: 0, workerId: 'w', lockTtlMs: 30_000, tags: [] },
      4
    );
    expect('tags' in directEmpty).toBe(false);

    const tagged = make({
      tags: ['gpu:h100', 'region:eu', 'gpu:h100'],
      minWaitMs: 250,
      minWaiting: 2,
    });
    const taggedCmd = buildPullCommand(tagged, 4);
    expect(taggedCmd.tags).toEqual(['gpu:h100', 'region:eu']);
    expect(taggedCmd.minWaitMs).toBe(250);
    expect(taggedCmd.minWaiting).toBe(2);
  });

  test('live Worker pull loop sends deduplicated tags on PULLB and omits when empty/unset', async () => {
    const brokerPort = await getSharedBrokerPort();
    const capture = async (opts: WorkerOptions) => {
      const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
      const worker = new Worker(uniqueQueue('pull-tags'), noop, {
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
        await waitFor(() => proxy.commands.some((c) => c.cmd === 'PULLB'));
        const pull = proxy.commands.find((c) => c.cmd === 'PULLB');
        if (!pull) throw new Error('expected PULLB command');
        return pull.payload;
      } finally {
        await worker.close(true);
        await proxy.close();
      }
    };

    const withTags = await capture({ tags: ['gpu:h100', 'region:eu', 'gpu:h100'] });
    expect(withTags.tags).toEqual(['gpu:h100', 'region:eu']);

    const withEmpty = await capture({ tags: [] });
    expect('tags' in withEmpty).toBe(false);

    const withoutTags = await capture({});
    expect('tags' in withoutTags).toBe(false);
  });
});

describe('legacy Bunqueue and compiled canonical tags forwarding & validation', () => {
  test('legacy Bunqueue forwards deduplicated tags, normalizes [], and rejects invalid tags', async () => {
    const app = new Bunqueue('simple-tags', {
      processor: noop,
      autorun: false,
      tags: ['gpu:a100', 'region:us', 'gpu:a100'],
    });
    try {
      expect(app.worker.tags).toEqual(['gpu:a100', 'region:us']);
      expect(buildPullCommand(app.worker, 2).tags).toEqual(['gpu:a100', 'region:us']);
    } finally {
      await app.close(true);
    }

    const empty = new Bunqueue('simple-tags-empty', {
      processor: noop,
      autorun: false,
      tags: [],
    });
    try {
      expect(empty.worker.tags).toBeUndefined();
      expect('tags' in buildPullCommand(empty.worker, 2)).toBe(false);
    } finally {
      await empty.close(true);
    }

    expect(
      () => new Bunqueue('bad-tags', { processor: noop, autorun: false, tags: 'gpu' as never })
    ).toThrow(TypeError);
    expect(() => new Bunqueue('bad-tags', { processor: noop, autorun: false, tags: [''] })).toThrow(
      RangeError
    );
    expect(
      () => new Bunqueue('bad-tags', { processor: noop, autorun: false, tags: ['bad\0tag'] })
    ).toThrow(RangeError);
  });

  test('compiled canonical Worker & Bunqueue validate tags at construction', async () => {
    const brokerPort = await getSharedBrokerPort();
    const connection = { host: '127.0.0.1', port: brokerPort, poolSize: 1 };
    const worker = new CanonicalWorker('canon-tags-unit', noop, {
      embedded: false,
      autorun: false,
      connection,
      tags: ['gpu:h100', 'gpu:h100'],
    });
    await worker.close(true);

    const emptyWorker = new CanonicalWorker('canon-tags-empty', noop, {
      embedded: false,
      autorun: false,
      connection,
      tags: [],
    });
    await emptyWorker.close(true);

    const app = new CanonicalBunqueue('canon-simple-tags', {
      embedded: false,
      autorun: false,
      connection,
      processor: noop,
      tags: ['gpu:h100'],
    });
    await app.close(true);

    expect(
      () =>
        new CanonicalWorker('canon-bad', noop, {
          embedded: false,
          autorun: false,
          connection,
          tags: 'gpu' as never,
        })
    ).toThrow(TypeError);
    expect(
      () =>
        new CanonicalWorker('canon-bad', noop, {
          embedded: false,
          autorun: false,
          connection,
          tags: ['bad\0tag'],
        })
    ).toThrow(RangeError);
    expect(
      () =>
        new CanonicalBunqueue('canon-bad', {
          embedded: false,
          autorun: false,
          connection,
          processor: noop,
          tags: Array.from({ length: 65 }, (_, i) => `t${i}`),
        })
    ).toThrow(RangeError);
  });
});
