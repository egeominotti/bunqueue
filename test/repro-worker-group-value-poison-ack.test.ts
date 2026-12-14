/**
 * A producer-supplied `limiter.groupKey` value whose string conversion throws
 * (for example `{ toString: 'x' }`, valid JSON and msgpack) must never turn a
 * successful job into a FAIL. Before the fix, the dynamic ACK ceiling read the
 * group value of every buffered delivery; the throw escaped `AckBatcher.queue()`
 * after the ACK was already buffered, so the worker sent FAIL for a job that
 * succeeded, stranded the ACK without a timer, and made the `concurrency`
 * setter throw while the poison job stayed buffered.
 */

import { describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { createJob, generateJobId, type Job as InternalJob } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { TcpClient } from '../src/client/tcpClient';
import { Worker } from '../src/client/worker';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { countImmediatelyStartableAckDeliveries } from '../src/client/worker/ackFrontier';
import { WORKER_CONSTANTS } from '../src/client/worker/constants';
import { GroupConcurrencyLimiter } from '../src/client/worker/groupConcurrency';
import { closeAllSharedPools } from '../src/client/tcpPool';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

function jobWith(data: unknown): InternalJob {
  return createJob(generateJobId(), 'poison-group', { data });
}

/** Real broker with a transparent TCP proxy recording ACK/ACKB/FAIL dispositions. */
function startRealBroker() {
  const acked: string[] = [];
  const failed: string[] = [];
  const qm = new QueueManager();
  const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd, payload) => {
      if (cmd === 'ACKB') {
        acked.push(...(payload.ids as string[]));
      } else if (cmd === 'ACK') {
        acked.push(String(payload.id));
      } else if (cmd === 'FAIL') {
        failed.push(String(payload.id));
      }
      return 'forward';
    },
  });
  return {
    qm,
    server,
    proxy,
    port: proxy.port,
    acked,
    failed,
    close() {
      proxy.stop();
      server.stop();
      qm.shutdown();
    },
  };
}

function createWorker(
  queueName: string,
  port: number,
  concurrency: number,
  processor: (id: string) => unknown
) {
  const worker = new Worker(queueName, async (job) => processor(String(job.id)), {
    embedded: false,
    autorun: false,
    concurrency,
    batchSize: 10,
    skipStalledCheck: true,
    limiter: { groupKey: 'g', max: 1, duration: 1_000 },
    connection: { host: '127.0.0.1', port, poolSize: 1, pingInterval: 0, commandTimeout: 2_000 },
  });
  const events: string[] = [];
  worker.on('error', (error) => events.push(`error ${error.message}`));
  worker.on('completed', (job) => events.push(`completed ${job.id}`));
  worker.on('failed', (job, error) => events.push(`failed ${job.id} ${error.message}`));
  return { worker, events };
}

async function waitFor(condition: () => boolean, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition() && Date.now() < deadline) await Bun.sleep(10);
}

describe('worker group value poison', () => {
  test('a poison group value in the buffer does not FAIL a successful job', async () => {
    const queueName = `poison-group-${Bun.randomUUIDv7()}`;
    const broker = startRealBroker();
    const good = await broker.qm.push(queueName, { data: { g: 'a' } });
    const poison = await broker.qm.push(queueName, { data: { g: { toString: 'x' } } });
    const goodId = String(good.id);
    const poisonId = String(poison.id);
    const { worker, events } = createWorker(queueName, broker.port, 2, () => ({ ok: true }));
    let goodState: string | undefined;
    let poisonState: string | undefined;
    try {
      worker.run();
      await waitFor(() => broker.failed.length > 0 || broker.acked.length === 2, 3_000);
      await waitFor(() => broker.qm.getQueueJobCounts(queueName).completed === 2, 1_000);
      goodState = await broker.qm.getJobState(good.id);
      poisonState = await broker.qm.getJobState(poison.id);
    } finally {
      await worker.close(true);
      broker.close();
      closeAllSharedPools();
    }

    expect({ failed: broker.failed, acked: [...broker.acked].sort() }).toEqual({
      failed: [],
      acked: [goodId, poisonId].sort(),
    });
    expect(goodState).toBe('completed');
    expect(poisonState).toBe('completed');
    expect(events.filter((event) => !event.startsWith('completed'))).toEqual([]);
    expect(events).toContain(`completed ${goodId}`);
    expect(events).toContain(`completed ${poisonId}`);
  });

  test('the concurrency setter does not throw while a poison job is buffered', async () => {
    const queueName = `poison-group-${Bun.randomUUIDv7()}`;
    const blockGate = Promise.withResolvers<undefined>();
    const blockRunning = Promise.withResolvers<undefined>();
    const broker = startRealBroker();
    const fast = await broker.qm.push(queueName, { data: { g: 'b' } });
    const block = await broker.qm.push(queueName, { data: { g: { toString: 'x' } } });
    const poison = await broker.qm.push(queueName, { data: { g: { toString: 'y' } } });
    const fastId = String(fast.id);
    const blockId = String(block.id);
    const poisonId = String(poison.id);

    // Keep the first ACK pending so the setter must evaluate the ACK ceiling
    // while poison is still buffered behind block's group.
    const constants = WORKER_CONSTANTS as { DEFAULT_ACK_INTERVAL: number };
    const originalInterval = constants.DEFAULT_ACK_INTERVAL;
    constants.DEFAULT_ACK_INTERVAL = 5_000;
    let created: ReturnType<typeof createWorker>;
    try {
      created = createWorker(queueName, broker.port, 3, async (id) => {
        if (id === blockId) {
          blockRunning.resolve(undefined);
          await blockGate.promise;
        }
        return { ok: true };
      });
    } finally {
      constants.DEFAULT_ACK_INTERVAL = originalInterval;
    }
    const { worker, events } = created;
    const internals = worker as unknown as { ackBatcher: { hasPending(): boolean } };

    let setterError: unknown = null;
    let pendingDuringSetter = false;
    try {
      worker.run();
      await Promise.race([blockRunning.promise, Bun.sleep(1_000)]);
      await waitFor(() => internals.ackBatcher.hasPending(), 1_000);
      pendingDuringSetter = internals.ackBatcher.hasPending();
      try {
        worker.concurrency = 5;
      } catch (error) {
        setterError = error;
      }
      blockGate.resolve(undefined);
      await waitFor(() => broker.failed.length > 0 || broker.acked.length === 3, 3_000);
    } finally {
      blockGate.resolve(undefined);
      await worker.close(true);
      broker.close();
      closeAllSharedPools();
    }

    expect(setterError).toBeNull();
    expect(pendingDuringSetter).toBe(true);
    expect({ failed: broker.failed, acked: [...broker.acked].sort() }).toEqual({
      failed: [],
      acked: [blockId, fastId, poisonId].sort(),
    });
    expect(events.filter((event) => !event.startsWith('completed'))).toEqual([]);
  });

  test('AckBatcher keeps a queued ACK when the dynamic ceiling throws', async () => {
    const queueName = `poison-ack-batcher-${Bun.randomUUIDv7()}`;
    const broker = startRealBroker();
    const pushed = await broker.qm.push(queueName, { data: { ok: true } });
    const pulled = await broker.qm.pullWithLock(queueName, 'ack-batcher-worker');
    expect(pulled.job).not.toBeNull();
    expect(pulled.token).not.toBeNull();
    const realJobId = String(pulled.job!.id);
    const realToken = pulled.token!;

    const tcp = new TcpClient({
      host: '127.0.0.1',
      port: broker.port,
      pingInterval: 0,
      commandTimeout: 2_000,
    });
    const reported: Error[] = [];
    const batcher = new AckBatcher({
      batchSize: 10,
      interval: 20,
      embedded: false,
      maxBatchSize: () => {
        throw new TypeError('ceiling exploded');
      },
      onThresholdError: (error) => reported.push(error),
    });
    batcher.setTcp(tcp);

    try {
      await tcp.connect();
      const acked = batcher.queue(realJobId, { ok: true }, realToken);
      expect(() => batcher.notifyCapacityChanged()).not.toThrow();
      expect(await acked).toBe(true);
      const ackbCommands = broker.proxy.commands.filter((c) => c.cmd === 'ACKB');
      expect(ackbCommands.map((c) => [c.cmd, c.payload.ids, c.payload.tokens])).toEqual([
        ['ACKB', [realJobId], [realToken]],
      ]);
      expect(await broker.qm.getJobState(pushed.id)).toBe('completed');
      expect(reported.length).toBeGreaterThan(0);
      expect(reported.every((error) => error.message === 'ceiling exploded')).toBe(true);
    } finally {
      batcher.stop();
      tcp.close();
      broker.close();
    }
  });
});

describe('GroupConcurrencyLimiter.getGroupValue', () => {
  const limiter = new GroupConcurrencyLimiter('g', 1);

  test('keeps existing keys for ordinary values', () => {
    const cases: Array<[unknown, string | null]> = [
      ['tenant-a', 'tenant-a'],
      ['', ''],
      [42, '42'],
      [1.5, '1.5'],
      [-0, '0'],
      [Number.NaN, 'NaN'],
      [true, 'true'],
      [false, 'false'],
      [10n, '10'],
      [{ tenant: 1 }, '[object Object]'],
      [[1, 'b'], '1,b'],
      [{ toString: () => 'custom' }, 'custom'],
      [null, null],
      [undefined, null],
    ];
    for (const [value, expected] of cases) {
      expect(limiter.getGroupValue(jobWith({ g: value }))).toBe(expected);
    }
    expect(limiter.getGroupValue(jobWith({ other: 'x' }))).toBeNull();
    expect(limiter.getGroupValue(jobWith(null))).toBeNull();
    expect(limiter.getGroupValue(jobWith('scalar'))).toBeNull();
  });

  test('never throws for hostile values and stays deterministic', () => {
    const revoked = Proxy.revocable({}, {});
    revoked.revoke();
    const fail = (): never => {
      throw new Error('hostile');
    };
    const hostile: unknown[] = [
      { toString: 'x' },
      { toString: 'x', valueOf: 'y' },
      { toString: () => ({}), valueOf: () => ({}) },
      { toString: fail },
      Object.create(null),
      Symbol('group'),
      [{ toString: 'x' }],
      revoked.proxy,
      Object.defineProperty({ toString: 'x' }, Symbol.toStringTag, { get: fail }),
    ];
    for (const value of hostile) {
      const job = jobWith({ g: value });
      const first = limiter.getGroupValue(job);
      expect(typeof first).toBe('string');
      expect(limiter.getGroupValue(job)).toBe(first);
      expect(() => limiter.canProcess(job)).not.toThrow();
    }
    const throwingData = new Proxy({}, { get: fail });
    expect(typeof limiter.getGroupValue(jobWith(throwingData))).toBe('string');
  });

  test('hostile values balance group counts and stay ACK-frontier safe', () => {
    const tracker = new GroupConcurrencyLimiter('g', 1);
    const poison = jobWith({ g: { toString: 'x' } });
    const reservation = tracker.reserve(poison);
    expect(tracker.canProcess(poison)).toBe(false);
    const group = tracker.getGroupValue(poison) as string;
    expect(tracker.getGroupCount(group)).toBe(1);
    tracker.release(reservation);
    expect(tracker.getGroupCount(group)).toBe(0);
    expect(tracker.canProcess(poison)).toBe(true);

    const count = countImmediatelyStartableAckDeliveries({
      activeExecutions: 0,
      concurrency: 4,
      running: true,
      closing: false,
      nativeBatch: false,
      rateSlots: Number.POSITIVE_INFINITY,
      deliveries: [
        { generation: 1, job: poison },
        { generation: 2, job: jobWith({ g: Symbol('s') }) },
        { generation: 3, job: jobWith({ g: 'a' }) },
      ],
      head: 0,
      isCurrent: () => true,
      groupLimiter: tracker,
    });
    expect(count).toBe(3);
  });
});
