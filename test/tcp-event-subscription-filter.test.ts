/**
 * `SubscribeEvents` optional `eventTypes` filter: shape validation, pure fan-out helpers,
 * real TCP broker fan-out over Bun.connect sockets (unfiltered vs filtered subscribers,
 * re-subscribe replacing the filter, unsubscribe clearing it), and a real TCP Worker
 * that subscribes for `stalled` only.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import type { JobEvent } from '../src/domain/types/queue';
import { QueueManager } from '../src/application/queueManager';
import { Queue, QueueEvents, Worker } from '../src/client';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import {
  acceptsEventType,
  framesFor,
  joinFrames,
  validateEventTypes,
  wantedEventTypes,
} from '../src/infrastructure/server/tcp/eventFanout';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';

interface RawTcpSubscriber {
  events: JobEvent[];
  sendCommand: (cmd: Record<string, unknown>) => Promise<Record<string, unknown>>;
  close: () => void;
}

async function connectRawSubscriber(port: number): Promise<RawTcpSubscriber> {
  const parser = new FrameParser();
  const events: JobEvent[] = [];
  const pendingReplies = new Map<string, (resp: Record<string, unknown>) => void>();

  const socket = await Bun.connect({
    hostname: '127.0.0.1',
    port,
    socket: {
      data(_sock, chunk) {
        for (const frame of parser.addData(new Uint8Array(chunk))) {
          const decoded = decodeMessagePack<Record<string, unknown>>(frame);
          if (decoded.type === 'event' && decoded.event && typeof decoded.event === 'object') {
            events.push(decoded.event as JobEvent);
            continue;
          }
          const reqId = typeof decoded.reqId === 'string' ? decoded.reqId : '';
          const resolver = pendingReplies.get(reqId);
          if (resolver) {
            pendingReplies.delete(reqId);
            resolver(decoded);
          }
        }
      },
      open() {},
      close() {},
      error() {},
    },
  });

  let reqCounter = 0;
  const sendCommand = (cmd: Record<string, unknown>): Promise<Record<string, unknown>> => {
    const reqId = `sub-req-${++reqCounter}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pendingReplies.delete(reqId);
        reject(new Error(`TCP command timeout: ${String(cmd.cmd)}`));
      }, 2_000);
      pendingReplies.set(reqId, (resp) => {
        clearTimeout(timer);
        resolve(resp);
      });
      socket.write(FrameParser.frame(encodeMessagePack({ ...cmd, reqId })));
    });
  };

  return {
    events,
    sendCommand,
    close: () => socket.end(),
  };
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 2_000,
  label = 'condition'
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await Bun.sleep(10);
  }
  throw new Error(`Timed out waiting for ${label}`);
}

describe('eventTypes validation and pure fan-out helpers', () => {
  test('accepts absent, null and 1..32 names of 1..64 characters', () => {
    expect(validateEventTypes(undefined)).toBeNull();
    expect(validateEventTypes(null)).toBeNull();
    expect(validateEventTypes(['stalled'])).toBeNull();
    expect(validateEventTypes(Array.from({ length: 32 }, (_, i) => `t${i}`))).toBeNull();
    expect(validateEventTypes(['x'.repeat(64)])).toBeNull();
  });

  test('refuses every other shape', () => {
    for (const value of [
      [],
      Array.from({ length: 33 }, (_, i) => `t${i}`),
      [''],
      ['x'.repeat(65)],
      7,
      'stalled',
      [['stalled']],
      [1],
      { 0: 'stalled', length: 1 },
    ]) {
      expect(validateEventTypes(value)).toBeString();
    }
  });

  test('wantedEventTypes, acceptsEventType, and framesFor select only matching frames in order', () => {
    const stalledOnly = { data: { eventTypes: new Set(['stalled']) } };
    const failedOnly = { data: { eventTypes: new Set(['failed']) } };
    const unfiltered = { data: { eventTypes: null } };

    const union = wantedEventTypes([stalledOnly, failedOnly]);
    expect(union).toEqual(new Set(['stalled', 'failed']));
    expect(acceptsEventType(union, 'stalled')).toBe(true);
    expect(acceptsEventType(union, 'completed')).toBe(false);
    expect(wantedEventTypes([stalledOnly, unfiltered])).toBeNull();
    expect(acceptsEventType(null, 'pulled')).toBe(true);

    const f1 = new Uint8Array([1, 2]);
    const f2 = new Uint8Array([3, 4]);
    const f3 = new Uint8Array([5, 6]);
    const encoded = { frames: [f1, f2, f3], types: ['pulled', 'stalled', 'stalled'] };
    expect(Array.from(framesFor(encoded, new Set(['stalled']))!)).toEqual([3, 4, 5, 6]);
    expect(framesFor(encoded, new Set(['drained']))).toBeNull();
    expect(Array.from(joinFrames([f1, f2]))).toEqual([1, 2, 3, 4]);
  });
});

describe('real TCP broker fan-out with eventTypes', () => {
  const cleanups: Array<() => unknown> = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  test('unfiltered and filtered TCP subscribers receive exact expected batch and single events', async () => {
    const qm = new QueueManager();
    const server: TcpServer = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    cleanups.push(
      () => qm.shutdown(),
      () => server.stop()
    );
    const port = server.server.port;

    const unfilteredA = await connectRawSubscriber(port);
    const unfilteredB = await connectRawSubscriber(port);
    const completedOnly = await connectRawSubscriber(port);
    const stalledOnly = await connectRawSubscriber(port);
    cleanups.push(
      () => unfilteredA.close(),
      () => unfilteredB.close(),
      () => completedOnly.close(),
      () => stalledOnly.close()
    );

    expect((await unfilteredA.sendCommand({ cmd: 'SubscribeEvents', queue: 'q' })).ok).toBe(true);
    expect((await unfilteredB.sendCommand({ cmd: 'SubscribeEvents', queue: 'q' })).ok).toBe(true);
    expect(
      (
        await completedOnly.sendCommand({
          cmd: 'SubscribeEvents',
          queue: 'q',
          eventTypes: ['completed'],
        })
      ).ok
    ).toBe(true);
    expect(
      (
        await stalledOnly.sendCommand({
          cmd: 'SubscribeEvents',
          queue: 'q',
          eventTypes: ['stalled'],
        })
      ).ok
    ).toBe(true);

    // Trigger batch pushed -> batch pulled -> batch completed (>=5 jobs exercises batch fan-out)
    const ids = await qm.pushBatch(
      'q',
      Array.from({ length: 5 }, (_, i) => ({ data: { i } }))
    );
    const pulled = await qm.pullBatch('q', 5);
    expect(pulled).toHaveLength(5);
    await qm.ackBatch(pulled.map((j) => j.id));

    // Also trigger single-event path (push + pull + fail)
    const single = await qm.push('q', { data: { single: true }, maxAttempts: 1 });
    const pulledSingle = await qm.pull('q', 0);
    expect(pulledSingle?.id).toBe(single.id);
    await qm.fail(single.id, 'boom');

    await waitUntil(() => unfilteredA.events.length >= 18, 2_000, 'unfilteredA events');
    await waitUntil(() => unfilteredB.events.length >= 18, 2_000, 'unfilteredB events');
    await waitUntil(() => completedOnly.events.length >= 5, 2_000, 'completedOnly events');

    // Ping stalledOnly to flush TCP ordering before asserting 0 frames received
    expect((await stalledOnly.sendCommand({ cmd: 'Ping' })).ok).toBe(true);

    expect(unfilteredA.events.map((e) => `${e.eventType}:${String(e.jobId)}`)).toEqual(
      unfilteredB.events.map((e) => `${e.eventType}:${String(e.jobId)}`)
    );
    const expectedCompleted = unfilteredA.events
      .filter((e) => e.eventType === 'completed')
      .map((e) => `${e.eventType}:${String(e.jobId)}`);
    expect(completedOnly.events.map((e) => `${e.eventType}:${String(e.jobId)}`)).toEqual(
      expectedCompleted
    );
    expect(new Set(completedOnly.events.map((e) => e.jobId))).toEqual(new Set(ids));
    expect(stalledOnly.events).toHaveLength(0);
  });

  test('re-subscribing replaces the filter, null clears it, and unsubscribing stops delivery', async () => {
    const qm = new QueueManager();
    const server: TcpServer = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    cleanups.push(
      () => qm.shutdown(),
      () => server.stop()
    );

    const sub = await connectRawSubscriber(server.server.port);
    cleanups.push(() => sub.close());

    // Invalid eventTypes rejected over real TCP wire
    const invalid = await sub.sendCommand({
      cmd: 'SubscribeEvents',
      queue: 'q',
      eventTypes: [],
    });
    expect(invalid.ok).toBe(false);

    // Subscribe to completed only, then replace filter with pulled only
    expect(
      (await sub.sendCommand({ cmd: 'SubscribeEvents', queue: 'q', eventTypes: ['completed'] })).ok
    ).toBe(true);
    expect(
      (await sub.sendCommand({ cmd: 'SubscribeEvents', queue: 'q', eventTypes: ['pulled'] })).ok
    ).toBe(true);

    const j1 = await qm.push('q', { data: { n: 1 } });
    const p1 = await qm.pull('q', 0);
    await qm.ack(p1!.id);
    await waitUntil(() => sub.events.length >= 1, 2_000, 'pulled event');
    expect((await sub.sendCommand({ cmd: 'Ping' })).ok).toBe(true);
    expect(sub.events.map((e) => `${e.eventType}:${String(e.jobId)}`)).toEqual([
      `pulled:${String(j1.id)}`,
    ]);

    // Replace with null filter -> receives pushed, pulled, and completed
    sub.events.length = 0;
    expect(
      (await sub.sendCommand({ cmd: 'SubscribeEvents', queue: 'q', eventTypes: null })).ok
    ).toBe(true);
    const j2 = await qm.push('q', { data: { n: 2 } });
    const p2 = await qm.pull('q', 0);
    await qm.ack(p2!.id);
    await waitUntil(() => sub.events.length >= 3, 2_000, 'unfiltered lifecycle events');
    expect(sub.events.map((e) => `${e.eventType}:${String(e.jobId)}`)).toEqual([
      `pushed:${String(j2.id)}`,
      `pulled:${String(j2.id)}`,
      `completed:${String(j2.id)}`,
    ]);

    // Unsubscribe clears filter and stops delivery
    sub.events.length = 0;
    expect((await sub.sendCommand({ cmd: 'UnsubscribeEvents', queue: 'q' })).ok).toBe(true);
    const j3 = await qm.push('q', { data: { n: 3 } });
    await qm.pull('q', 0);
    await qm.ack(j3.id);
    expect((await sub.sendCommand({ cmd: 'Ping' })).ok).toBe(true);
    expect(sub.events).toHaveLength(0);
  });
});

describe('TCP Worker subscribes for stalled only', () => {
  const cleanups: Array<() => unknown> = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  test('the worker event connection receives no pulled or completed frames', async () => {
    const qm = new QueueManager();
    const server: TcpServer = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    cleanups.push(
      () => qm.shutdown(),
      () => server.stop()
    );
    const connection = { host: '127.0.0.1', port: server.server.port };
    const name = `event-filter-${process.pid}`;

    const listener = new QueueEvents(name, { embedded: false, connection });
    cleanups.push(() => listener.close());
    await listener.waitUntilReady();
    let completedSeen = 0;
    listener.on('completed', () => completedSeen++);

    let processed = 0;
    const worker = new Worker(name, () => ++processed, {
      embedded: false,
      connection,
      concurrency: 10,
    });
    cleanups.push(() => worker.close(true));
    await worker.waitUntilReady();
    const subscription = (
      worker as unknown as {
        stalledSubscription: { client: { on: (e: string, fn: () => void) => void } };
      }
    ).stalledSubscription;
    let workerFrames = 0;
    subscription.client.on('queueEvent', () => workerFrames++);

    const queue = new Queue(name, { embedded: false, connection });
    cleanups.push(() => queue.close());
    await queue.addBulk(Array.from({ length: 50 }, (_, i) => ({ name: 'j', data: { i } })));
    const deadline = Date.now() + 5_000;
    while ((processed < 50 || completedSeen < 50) && Date.now() < deadline) await Bun.sleep(20);

    expect(processed).toBe(50);
    expect(completedSeen).toBe(50); // an unfiltered subscriber still sees everything
    expect(workerFrames).toBe(0);
  });
});
