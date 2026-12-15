/**
 * QueueEvents 'groups:paused' and 'groups:resumed' across Embedded and TCP modes:
 * - State-change emission (once per transition)
 * - Idempotent repeat pauseGroup/resumeGroup and never-paused resume emit ZERO duplicates
 * - Numeric groupId normalized to string in event payloads
 * - Server-side and client-side eventTypes: ['groups:paused', 'groups:resumed'] filtering
 * - Queue isolation, once()/off(), and raw TCP wire frame inspection
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import {
  Queue,
  QueueEvents,
  closeAllSharedPools,
  shutdownManager,
  type GroupsPausedEvent,
  type GroupsResumedEvent,
} from '../src/client';
import { EventType, type JobEvent } from '../src/domain/types/queue';
import { createHttpServer, type HttpServer } from '../src/infrastructure/server/http';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 3_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(10);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

async function withMode<T>(
  mode: 'embedded' | 'tcp',
  run: (ctx: {
    port: number;
    connOpts: () => {
      embedded: boolean;
      dataPath?: string;
      connection?: { host: string; port: number; pingInterval: number; poolSize: number };
    };
  }) => Promise<T>
): Promise<T> {
  shutdownManager();
  closeAllSharedPools();
  const dir = mkdtempSync(join(tmpdir(), `bq-v7-ge-${mode}-`));
  const dbPath = join(dir, 'q.db');
  let manager: QueueManager | null = null;
  let server: TcpServer | null = null;
  try {
    if (mode === 'tcp') {
      manager = new QueueManager({ dataPath: dbPath });
      server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    }
    const port = server?.server.port ?? 0;
    return await run({
      port,
      connOpts: () =>
        mode === 'embedded'
          ? { embedded: true, dataPath: dbPath }
          : {
              embedded: false,
              connection: { host: '127.0.0.1', port, pingInterval: 0, poolSize: 1 },
            },
    });
  } finally {
    server?.stop();
    manager?.shutdown();
    closeAllSharedPools();
    shutdownManager();
    rmSync(dir, { recursive: true, force: true });
  }
}

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`QueueEvents groups:paused and groups:resumed (${mode})`, () => {
    test('emits once per state transition and emits zero duplicates on idempotent calls', async () => {
      await withMode(mode, async ({ connOpts }) => {
        let queue: Queue | undefined;
        let events: QueueEvents | undefined;
        try {
          queue = new Queue('ge-lifecycle', {
            ...connOpts(),
            autoBatch: { enabled: false },
          });
          events = new QueueEvents('ge-lifecycle', connOpts());
          await events.waitUntilReady();

          const paused: Array<{ data: GroupsPausedEvent; id?: string }> = [];
          const resumed: Array<{ data: GroupsResumedEvent; id?: string }> = [];
          events.on('groups:paused', (data, id) => paused.push({ data, id }));
          events.on('groups:resumed', (data, id) => resumed.push({ data, id }));

          // Resuming a never-paused group is a no-op -> false, zero events
          expect(await queue.resumeGroup('never-paused')).toBe(false);
          await Bun.sleep(40);
          expect(resumed).toHaveLength(0);

          // First pause -> true, emits once
          expect(await queue.pauseGroup('g1')).toBe(true);
          await waitUntil(() => paused.length === 1, 'first groups:paused');
          expect(paused[0].data).toEqual({ groupId: 'g1' });
          expect(paused[0].id).toMatch(/^\d+-\d+$/);

          // Repeat pause (idempotent) -> false, zero duplicate events
          expect(await queue.pauseGroup('g1')).toBe(false);
          await Bun.sleep(40);
          expect(paused).toHaveLength(1);

          // First resume -> true, emits once
          expect(await queue.resumeGroup('g1')).toBe(true);
          await waitUntil(() => resumed.length === 1, 'first groups:resumed');
          expect(resumed[0].data).toEqual({ groupId: 'g1' });
          expect(resumed[0].id).toMatch(/^\d+-\d+$/);

          // Repeat resume (idempotent) -> false, zero duplicate events
          expect(await queue.resumeGroup('g1')).toBe(false);
          await Bun.sleep(40);
          expect(resumed).toHaveLength(1);

          // Second distinct transition cycle emits again
          expect(await queue.pauseGroup('g1')).toBe(true);
          expect(await queue.pauseGroup('g2')).toBe(true);
          await waitUntil(() => paused.length === 3, 'subsequent groups:paused');
          expect(paused.map((entry) => entry.data.groupId)).toEqual(['g1', 'g1', 'g2']);
        } finally {
          events?.close();
          await queue?.disconnect();
        }
      });
    });

    test('normalizes numeric groupId to string and deduplicates numeric vs string repeats', async () => {
      await withMode(mode, async ({ connOpts }) => {
        let queue: Queue | undefined;
        let events: QueueEvents | undefined;
        try {
          queue = new Queue('ge-numeric', {
            ...connOpts(),
            autoBatch: { enabled: false },
          });
          events = new QueueEvents('ge-numeric', connOpts());
          await events.waitUntilReady();

          const paused: GroupsPausedEvent[] = [];
          const resumed: GroupsResumedEvent[] = [];
          events.on('groups:paused', (data) => paused.push(data));
          events.on('groups:resumed', (data) => resumed.push(data));

          expect(await queue.pauseGroup(42)).toBe(true);
          await waitUntil(() => paused.length === 1, 'numeric groups:paused');
          expect(paused[0]).toEqual({ groupId: '42' });
          expect(typeof paused[0].groupId).toBe('string');

          // String '42' is the same group -> idempotent false, no duplicate
          expect(await queue.pauseGroup('42')).toBe(false);
          await Bun.sleep(40);
          expect(paused).toHaveLength(1);

          expect(await queue.resumeGroup(42)).toBe(true);
          await waitUntil(() => resumed.length === 1, 'numeric groups:resumed');
          expect(resumed[0]).toEqual({ groupId: '42' });
          expect(typeof resumed[0].groupId).toBe('string');

          expect(await queue.resumeGroup('42')).toBe(false);
          await Bun.sleep(40);
          expect(resumed).toHaveLength(1);
        } finally {
          events?.close();
          await queue?.disconnect();
        }
      });
    });

    test('supports eventTypes filter, queue isolation, once(), and off()', async () => {
      await withMode(mode, async ({ connOpts }) => {
        let queueA: Queue | undefined;
        let queueB: Queue | undefined;
        let filteredA: QueueEvents | undefined;
        let unfilteredB: QueueEvents | undefined;
        try {
          queueA = new Queue('ge-filter-a', {
            ...connOpts(),
            autoBatch: { enabled: false },
          });
          queueB = new Queue('ge-filter-b', {
            ...connOpts(),
            autoBatch: { enabled: false },
          });
          filteredA = new QueueEvents('ge-filter-a', {
            ...connOpts(),
            eventTypes: ['groups:paused', 'groups:resumed'],
          });
          unfilteredB = new QueueEvents('ge-filter-b', connOpts());
          await Promise.all([filteredA.waitUntilReady(), unfilteredB.waitUntilReady()]);

          const groupPausedA: GroupsPausedEvent[] = [];
          const groupResumedA: GroupsResumedEvent[] = [];
          const oncePausedA: GroupsPausedEvent[] = [];
          const leakedOtherEventsA: string[] = [];
          const groupEventsB: string[] = [];

          const onResumed = (data: GroupsResumedEvent) => groupResumedA.push(data);
          filteredA.on('groups:paused', (data) => groupPausedA.push(data));
          filteredA.once('groups:paused', (data) => oncePausedA.push(data));
          filteredA.on('groups:resumed', onResumed);
          filteredA.on('waiting', () => leakedOtherEventsA.push('waiting'));
          filteredA.on('added', () => leakedOtherEventsA.push('added'));
          filteredA.on('paused', () => leakedOtherEventsA.push('paused'));
          filteredA.on('resumed', () => leakedOtherEventsA.push('resumed'));

          unfilteredB.on('groups:paused', (data) => groupEventsB.push(`paused:${data.groupId}`));
          unfilteredB.on('groups:resumed', (data) => groupEventsB.push(`resumed:${data.groupId}`));

          // Unrelated job + whole-queue pause/resume on queue A must be filtered out
          await queueA.add('job', { x: 1 }, { group: { id: 'alpha' } });
          await queueA.pauseAsync();
          await queueA.resumeAsync();
          // Group events on queue B must stay isolated to queue B
          expect(await queueB.pauseGroup('beta')).toBe(true);
          expect(await queueB.resumeGroup('beta')).toBe(true);
          await waitUntil(() => groupEventsB.length === 2, 'queue B group events');
          await Bun.sleep(40);
          expect(groupPausedA).toHaveLength(0);
          expect(groupResumedA).toHaveLength(0);
          expect(leakedOtherEventsA).toHaveLength(0);

          // Group pause/resume on queue A arrives on filteredA only
          expect(await queueA.pauseGroup('alpha')).toBe(true);
          expect(await queueA.resumeGroup('alpha')).toBe(true);
          await waitUntil(
            () => groupPausedA.length === 1 && groupResumedA.length === 1,
            'filtered queue A group events'
          );
          expect(groupPausedA).toEqual([{ groupId: 'alpha' }]);
          expect(oncePausedA).toEqual([{ groupId: 'alpha' }]);
          expect(groupResumedA).toEqual([{ groupId: 'alpha' }]);
          expect(groupEventsB).toEqual(['paused:beta', 'resumed:beta']);

          // off() stops subsequent groups:resumed, once() fired only once
          filteredA.off('groups:resumed', onResumed);
          expect(await queueA.pauseGroup('alpha')).toBe(true);
          expect(await queueA.resumeGroup('alpha')).toBe(true);
          await waitUntil(() => groupPausedA.length === 2, 'second groups:paused after off()');
          await Bun.sleep(40);
          expect(oncePausedA).toHaveLength(1);
          expect(groupResumedA).toHaveLength(1);
          expect(leakedOtherEventsA).toHaveLength(0);
        } finally {
          filteredA?.close();
          unfilteredB?.close();
          await queueA?.disconnect();
          await queueB?.disconnect();
        }
      });
    });
  });
}

describe('TCP raw wire SubscribeEvents filtering for groups:paused', () => {
  const cleanups: Array<() => unknown> = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  test('server sends only groups:paused frames carrying groupId when subscribed to groups:paused', async () => {
    const qm = new QueueManager();
    const server: TcpServer = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    cleanups.push(
      () => server.stop(),
      () => qm.shutdown()
    );

    const parser = new FrameParser();
    const received: JobEvent[] = [];
    const pending = new Map<string, (reply: Record<string, unknown>) => void>();

    const socket = await Bun.connect({
      hostname: '127.0.0.1',
      port: server.server.port,
      socket: {
        data(_sock, chunk) {
          for (const frame of parser.addData(new Uint8Array(chunk))) {
            const decoded = decodeMessagePack<Record<string, unknown>>(frame);
            if (decoded.type === 'event' && decoded.event && typeof decoded.event === 'object') {
              received.push(decoded.event as JobEvent);
              continue;
            }
            const reqId = typeof decoded.reqId === 'string' ? decoded.reqId : '';
            const resolve = pending.get(reqId);
            if (resolve) {
              pending.delete(reqId);
              resolve(decoded);
            }
          }
        },
        open() {},
        close() {},
        error() {},
      },
    });
    cleanups.push(() => socket.end());

    let seq = 0;
    const sendCmd = (cmd: Record<string, unknown>): Promise<Record<string, unknown>> => {
      const reqId = `wire-${++seq}`;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          pending.delete(reqId);
          reject(new Error(`Timeout waiting for ${String(cmd.cmd)}`));
        }, 2_000);
        pending.set(reqId, (reply) => {
          clearTimeout(timer);
          resolve(reply);
        });
        socket.write(FrameParser.frame(encodeMessagePack({ ...cmd, reqId })));
      });
    };

    const subReply = await sendCmd({
      cmd: 'SubscribeEvents',
      queue: 'wire-q',
      eventTypes: ['groups:paused'],
    });
    expect(subReply.ok).toBe(true);

    await qm.push('wire-q', { data: { n: 1 }, groupId: 'wire-g' });
    expect(qm.pauseGroup('wire-q', 'wire-g')).toBe(true);
    expect(qm.pauseGroup('wire-q', 'wire-g')).toBe(false);
    expect(qm.resumeGroup('wire-q', 'wire-g')).toBe(true);

    await waitUntil(() => received.length >= 1, 'raw wire groups:paused frame');
    expect((await sendCmd({ cmd: 'Ping' })).ok).toBe(true);

    expect(received).toHaveLength(1);
    expect(received[0].eventType).toBe(EventType.GroupsPaused);
    expect(received[0].queue).toBe('wire-q');
    expect(received[0].groupId).toBe('wire-g');
  });
});

describe('HTTP SSE and WebSocket forwarding for groups:paused and groups:resumed', () => {
  const cleanups: Array<() => unknown> = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  async function openSseStream(url: string) {
    const controller = new AbortController();
    const res = await fetch(url, { signal: controller.signal });
    expect(res.status).toBe(200);
    expect(res.headers.get('content-type')).toContain('text/event-stream');
    const reader = res.body!.getReader();
    const decoder = new TextDecoder();
    const events: Array<{ event: string; data: Record<string, unknown> }> = [];
    let connected = false;
    let buffer = '';

    const pump = (async () => {
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          const blocks = buffer.split('\n\n');
          buffer = blocks.pop() ?? '';
          for (const block of blocks) {
            let eventName = '';
            let dataRaw = '';
            for (const line of block.split('\n')) {
              if (line.startsWith('event: ')) eventName = line.slice('event: '.length);
              else if (line.startsWith('data: ')) dataRaw = line.slice('data: '.length);
            }
            if (!dataRaw) continue;
            const parsed = JSON.parse(dataRaw) as Record<string, unknown>;
            if (parsed.connected === true) {
              connected = true;
              continue;
            }
            events.push({ event: eventName, data: parsed });
          }
        }
      } catch {
        // Stream aborted during test cleanup.
      }
    })();

    cleanups.push(async () => {
      controller.abort();
      await reader.cancel().catch(() => {});
      await pump;
    });

    await waitUntil(() => connected, `SSE connected: ${url}`);
    return { events };
  }

  async function connectWsClient(url: string) {
    const ws = new WebSocket(url);
    const messages: Array<Record<string, unknown>> = [];
    ws.addEventListener('message', (ev) => {
      const text =
        typeof ev.data === 'string' ? ev.data : new TextDecoder().decode(ev.data as ArrayBuffer);
      messages.push(JSON.parse(text) as Record<string, unknown>);
    });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`WS connect timeout: ${url}`)), 3_000);
      ws.addEventListener(
        'open',
        () => {
          clearTimeout(timer);
          resolve();
        },
        { once: true }
      );
      ws.addEventListener(
        'error',
        () => {
          clearTimeout(timer);
          reject(new Error(`WS connect error: ${url}`));
        },
        { once: true }
      );
    });
    cleanups.push(() => {
      try {
        ws.close();
      } catch {
        // Already closed.
      }
    });
    const sendAndWaitReply = async (cmd: Record<string, unknown>, reqId: string) => {
      ws.send(JSON.stringify({ ...cmd, reqId }));
      await waitUntil(() => messages.some((msg) => msg.reqId === reqId), `WS reply for ${reqId}`);
      return messages.find((msg) => msg.reqId === reqId)!;
    };
    return { ws, messages, sendAndWaitReply };
  }

  test('SSE /events and /events/queues/:queue emit groups:paused and groups:resumed with groupId', async () => {
    const qm = new QueueManager();
    const httpServer: HttpServer = createHttpServer(qm, { hostname: '127.0.0.1', port: 0 });
    cleanups.push(
      () => httpServer.stop(),
      () => qm.shutdown()
    );
    const baseUrl = `http://127.0.0.1:${httpServer.server.port}`;

    const globalStream = await openSseStream(`${baseUrl}/events`);
    const queueStream = await openSseStream(`${baseUrl}/events/queues/sse-q`);

    expect(qm.pauseGroup('other-q', 'other-g')).toBe(true);
    expect(qm.pauseGroup('sse-q', 'sse-g')).toBe(true);
    expect(qm.pauseGroup('sse-q', 'sse-g')).toBe(false);
    expect(qm.resumeGroup('sse-q', 'sse-g')).toBe(true);
    expect(qm.resumeGroup('sse-q', 'sse-g')).toBe(false);

    const isGroupEvent = (entry: { event: string }) =>
      entry.event === 'groups:paused' || entry.event === 'groups:resumed';

    await waitUntil(
      () => globalStream.events.filter(isGroupEvent).length >= 3,
      'global SSE group events'
    );
    await waitUntil(
      () => queueStream.events.filter(isGroupEvent).length >= 2,
      'queue-filtered SSE group events'
    );
    await Bun.sleep(40);

    const globalGroupEvents = globalStream.events.filter(isGroupEvent);
    expect(globalGroupEvents).toHaveLength(3);
    expect(globalGroupEvents.map((e) => [e.event, e.data.queue, e.data.groupId])).toEqual([
      ['groups:paused', 'other-q', 'other-g'],
      ['groups:paused', 'sse-q', 'sse-g'],
      ['groups:resumed', 'sse-q', 'sse-g'],
    ]);

    const queueGroupEvents = queueStream.events.filter(isGroupEvent);
    expect(queueGroupEvents).toHaveLength(2);
    expect(queueGroupEvents[0].event).toBe('groups:paused');
    expect(queueGroupEvents[0].data.queue).toBe('sse-q');
    expect(queueGroupEvents[0].data.groupId).toBe('sse-g');
    expect(queueGroupEvents[1].event).toBe('groups:resumed');
    expect(queueGroupEvents[1].data.queue).toBe('sse-q');
    expect(queueGroupEvents[1].data.groupId).toBe('sse-g');
  });

  test('WebSocket /ws subscriptions for groups:* and groups:paused forward groupId without unrelated events', async () => {
    const qm = new QueueManager();
    const httpServer: HttpServer = createHttpServer(qm, { hostname: '127.0.0.1', port: 0 });
    cleanups.push(
      () => httpServer.stop(),
      () => qm.shutdown()
    );
    const wsUrl = `ws://127.0.0.1:${httpServer.server.port}/ws`;

    const allGroupsClient = await connectWsClient(wsUrl);
    const pausedOnlyClient = await connectWsClient(wsUrl);

    const subAll = await allGroupsClient.sendAndWaitReply(
      { cmd: 'Subscribe', events: ['groups:*'] },
      'sub-all'
    );
    expect(subAll.ok).toBe(true);
    expect(subAll.subscribed).toEqual(['groups:*']);

    const subPaused = await pausedOnlyClient.sendAndWaitReply(
      { cmd: 'Subscribe', events: ['groups:paused'] },
      'sub-paused'
    );
    expect(subPaused.ok).toBe(true);
    expect(subPaused.subscribed).toEqual(['groups:paused']);

    await qm.push('ws-q', { data: { n: 1 }, groupId: 'ws-g' });
    expect(qm.pauseGroup('ws-q', 'ws-g')).toBe(true);
    expect(qm.pauseGroup('ws-q', 'ws-g')).toBe(false);
    expect(qm.resumeGroup('ws-q', 'ws-g')).toBe(true);
    expect(qm.resumeGroup('ws-q', 'ws-g')).toBe(false);

    const isPushEvent = (msg: Record<string, unknown>) => typeof msg.event === 'string';
    await waitUntil(
      () => allGroupsClient.messages.filter(isPushEvent).length >= 2,
      'WS groups:* events'
    );
    await waitUntil(
      () => pausedOnlyClient.messages.filter(isPushEvent).length >= 1,
      'WS groups:paused event'
    );

    // Flush WebSocket ordering on both sockets before asserting exact event lists
    expect((await allGroupsClient.sendAndWaitReply({ cmd: 'Ping' }, 'ping-all')).ok).toBe(true);
    expect((await pausedOnlyClient.sendAndWaitReply({ cmd: 'Ping' }, 'ping-paused')).ok).toBe(true);

    const allEvents = allGroupsClient.messages.filter(isPushEvent);
    expect(allEvents).toHaveLength(2);
    expect(allEvents[0].event).toBe('groups:paused');
    expect(allEvents[0].data).toEqual({ queue: 'ws-q', jobId: '', groupId: 'ws-g' });
    expect(allEvents[1].event).toBe('groups:resumed');
    expect(allEvents[1].data).toEqual({ queue: 'ws-q', jobId: '', groupId: 'ws-g' });

    const pausedEvents = pausedOnlyClient.messages.filter(isPushEvent);
    expect(pausedEvents).toHaveLength(1);
    expect(pausedEvents[0].event).toBe('groups:paused');
    expect(pausedEvents[0].data).toEqual({ queue: 'ws-q', jobId: '', groupId: 'ws-g' });
  });
});
