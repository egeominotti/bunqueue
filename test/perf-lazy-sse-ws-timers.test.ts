/**
 * Regression tests for lazy SSE and WebSocket broadcast timers:
 * - Zero `setInterval` timers armed while 0 clients are connected
 * - Timers arm once on first client connect (4 for SSE, 3 for WS)
 * - Timers clear immediately when last client disconnects (cancel/onClose OR dead-client prune)
 * - Reconnecting re-arms timers cleanly; closeAll()/stopBroadcasts() disables them
 */

import { describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { EventType } from '../src/domain/types/queue';
import { createHttpServer } from '../src/infrastructure/server/http';
import { getRateLimiter } from '../src/infrastructure/server/rateLimiter';
import { SseHandler } from '../src/infrastructure/server/sseHandler';
import { WsHandler, type WsData } from '../src/infrastructure/server/wsHandler';

function trackIntervals() {
  const active = new Set<ReturnType<typeof setInterval>>();
  const origSet = globalThis.setInterval;
  const origClear = globalThis.clearInterval;

  globalThis.setInterval = ((...args: Parameters<typeof setInterval>) => {
    const id = origSet(...args);
    active.add(id);
    return id;
  }) as typeof setInterval;

  globalThis.clearInterval = ((id?: ReturnType<typeof setInterval>) => {
    if (id !== undefined) active.delete(id);
    return origClear(id);
  }) as typeof clearInterval;

  return {
    active,
    restore: () => {
      for (const id of active) origClear(id);
      active.clear();
      globalThis.setInterval = origSet;
      globalThis.clearInterval = origClear;
    },
  };
}

async function openWebSocket(url: string): Promise<{
  ws: WebSocket;
  messages: string[];
  waitForEvent: (
    predicate: (msg: Record<string, unknown>) => boolean,
    timeoutMs?: number
  ) => Promise<Record<string, unknown>>;
}> {
  const messages: string[] = [];
  const waiters: Array<(msg: string) => void> = [];
  const ws = new WebSocket(url);
  ws.addEventListener('message', (ev) => {
    const text =
      typeof ev.data === 'string' ? ev.data : new TextDecoder().decode(ev.data as ArrayBuffer);
    const waiter = waiters.shift();
    if (waiter) waiter(text);
    else messages.push(text);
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
  const nextMessage = (timeoutMs = 2_000): Promise<string> => {
    const buffered = messages.shift();
    if (buffered !== undefined) return Promise.resolve(buffered);
    return new Promise<string>((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = waiters.indexOf(onMsg);
        if (idx >= 0) waiters.splice(idx, 1);
        reject(new Error('WS message timeout'));
      }, timeoutMs);
      const onMsg = (msg: string) => {
        clearTimeout(timer);
        resolve(msg);
      };
      waiters.push(onMsg);
    });
  };
  const waitForEvent = async (
    predicate: (msg: Record<string, unknown>) => boolean,
    timeoutMs = 2_000
  ): Promise<Record<string, unknown>> => {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const raw = await nextMessage(Math.max(50, deadline - Date.now()));
      const parsed = JSON.parse(raw) as Record<string, unknown>;
      if (predicate(parsed)) return parsed;
    }
    throw new Error('Timed out waiting for matching WS message');
  };
  return { ws, messages, waitForEvent };
}

async function waitForCondition(check: () => boolean, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (check()) return;
    await Bun.sleep(10);
  }
  expect(check()).toBe(true);
}

describe('Lazy SSE and WebSocket broadcast timers', () => {
  test('SseHandler arms 0 intervals when idle, 4 on first client, and clears on last disconnect or dead prune', async () => {
    const qm = new QueueManager();
    const sse = new SseHandler();
    const tracker = trackIntervals();
    try {
      sse.startBroadcasts(qm);
      expect(sse.size).toBe(0);
      expect(tracker.active.size).toBe(0);

      // Client 1 connects -> 4 timers armed (heartbeat, stats, health, storage)
      const res1 = sse.createResponse(null, '*');
      const reader1 = res1.body!.getReader();
      await reader1.read();
      expect(sse.size).toBe(1);
      expect(tracker.active.size).toBe(4);

      // Client 2 connects -> still 4 timers (not duplicated)
      const res2 = sse.createResponse(null, '*');
      const reader2 = res2.body!.getReader();
      await reader2.read();
      expect(sse.size).toBe(2);
      expect(tracker.active.size).toBe(4);

      // Client 1 disconnects -> still 4 timers while client 2 stays connected
      await reader1.cancel();
      expect(sse.size).toBe(1);
      expect(tracker.active.size).toBe(4);

      // Client 2 disconnects -> 0 timers remain
      await reader2.cancel();
      expect(sse.size).toBe(0);
      expect(tracker.active.size).toBe(0);

      // Client 3 reconnects -> 4 timers re-armed cleanly
      const res3 = sse.createResponse(null, '*');
      const reader3 = res3.body!.getReader();
      await reader3.read();
      expect(sse.size).toBe(1);
      expect(tracker.active.size).toBe(4);

      // Dead-client pruning during emitEvent clears timers when last client drops
      const [onlyClient] = sse.getClients().values();
      onlyClient.controller.close();
      sse.emitEvent('queue:paused', { queue: 'q1' });
      expect(sse.size).toBe(0);
      expect(tracker.active.size).toBe(0);

      // After closeAll(), new clients do not arm timers until startBroadcasts() is called again
      sse.closeAll();
      const res4 = sse.createResponse(null, '*');
      const reader4 = res4.body!.getReader();
      await reader4.read();
      expect(tracker.active.size).toBe(0);
      await reader4.cancel();
    } finally {
      sse.closeAll();
      tracker.restore();
      qm.shutdown();
    }
  });

  test('createHttpServer and WsHandler arm 0 intervals when idle, 3 on first real WebSocket, and clear on last close', async () => {
    // Initialize the process-wide HTTP rate-limiter singleton before tracking so its
    // 60s cleanup interval is not attributed to WsHandler's 3 lazy broadcast timers.
    getRateLimiter();
    const qm = new QueueManager();
    const tracker = trackIntervals();
    const sockets: WebSocket[] = [];
    const httpServer = createHttpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const wsHandler = new WsHandler();
    let seq = 0;
    const directServer = Bun.serve<WsData>({
      hostname: '127.0.0.1',
      port: 0,
      fetch(req, srv) {
        const upgraded = srv.upgrade(req, {
          data: {
            id: `ws-lazy-${++seq}`,
            authenticated: true,
            queueFilter: null,
            subscriptions: new Set(['*']),
          },
        });
        return upgraded ? undefined : new Response('upgrade failed', { status: 400 });
      },
      websocket: {
        open(socket) {
          wsHandler.onOpen(socket);
        },
        message() {},
        close(socket) {
          wsHandler.onClose(socket);
        },
      },
    });
    try {
      // createHttpServer starts with 0 armed broadcast intervals when idle
      expect(httpServer.getWsClientCount()).toBe(0);
      expect(httpServer.getSseClientCount()).toBe(0);
      expect(tracker.active.size).toBe(0);

      // Connecting real WebSockets to createHttpServer arms 3 timers once and clears on disconnect
      const h1 = await openWebSocket(`ws://127.0.0.1:${httpServer.server.port}/ws`);
      sockets.push(h1.ws);
      await waitForCondition(() => httpServer.getWsClientCount() === 1);
      expect(tracker.active.size).toBe(3);

      const h2 = await openWebSocket(`ws://127.0.0.1:${httpServer.server.port}/ws`);
      sockets.push(h2.ws);
      await waitForCondition(() => httpServer.getWsClientCount() === 2);
      expect(tracker.active.size).toBe(3);

      h1.ws.close();
      await waitForCondition(() => httpServer.getWsClientCount() === 1);
      expect(tracker.active.size).toBe(3);

      h2.ws.close();
      await waitForCondition(() => httpServer.getWsClientCount() === 0);
      expect(tracker.active.size).toBe(0);

      // Direct WsHandler lifecycle with real WebSockets: reconnect + stopBroadcasts()
      wsHandler.startBroadcasts(qm);
      expect(wsHandler.size).toBe(0);
      expect(tracker.active.size).toBe(0);

      const c1 = await openWebSocket(`ws://127.0.0.1:${directServer.port}/ws`);
      sockets.push(c1.ws);
      await waitForCondition(() => wsHandler.size === 1);
      expect(tracker.active.size).toBe(3);

      wsHandler.broadcast({
        eventType: EventType.Pushed,
        queue: 'q1',
        jobId: 'j1',
        timestamp: Date.now(),
      });
      const pushedEvent = await c1.waitForEvent((m) => m.event === 'job:pushed');
      expect(pushedEvent.data).toMatchObject({ queue: 'q1', jobId: 'j1' });

      c1.ws.close();
      await waitForCondition(() => wsHandler.size === 0);
      expect(tracker.active.size).toBe(0);

      // After stopBroadcasts(), new opens do not arm timers
      wsHandler.stopBroadcasts();
      const c2 = await openWebSocket(`ws://127.0.0.1:${directServer.port}/ws`);
      sockets.push(c2.ws);
      await waitForCondition(() => wsHandler.size === 1);
      expect(tracker.active.size).toBe(0);
      c2.ws.close();
      await waitForCondition(() => wsHandler.size === 0);
    } finally {
      for (const sock of sockets) {
        try {
          sock.close();
        } catch {
          // already closed
        }
      }
      wsHandler.stopBroadcasts();
      directServer.stop(true);
      httpServer.stop();
      tracker.restore();
      qm.shutdown();
    }
  });

  test('re-enabling startBroadcasts with a new QueueManager re-binds armed timers cleanly', async () => {
    const qm1 = new QueueManager();
    const qm2 = new QueueManager();
    await qm1.push('qm1-only', { data: { owner: 1 } });
    await qm2.push('qm2-only', { data: { owner: 2, n: 1 } });
    await qm2.push('qm2-only', { data: { owner: 2, n: 2 } });
    await qm2.push('qm2-only', { data: { owner: 2, n: 3 } });

    const ws = new WsHandler();
    const capturedIntervals: Array<{ cb: () => void; ms: number }> = [];
    const origSet = globalThis.setInterval;
    const origClear = globalThis.clearInterval;
    const active = new Set<ReturnType<typeof setInterval>>();

    globalThis.setInterval = ((cb: () => void, ms?: number) => {
      const id = origSet(() => {}, 60_000);
      active.add(id);
      capturedIntervals.push({ cb, ms: ms ?? 0 });
      return id;
    }) as typeof setInterval;
    globalThis.clearInterval = ((id?: ReturnType<typeof setInterval>) => {
      if (id !== undefined) active.delete(id);
      return origClear(id);
    }) as typeof clearInterval;

    let seq = 0;
    const server = Bun.serve<WsData>({
      hostname: '127.0.0.1',
      port: 0,
      fetch(req, srv) {
        const upgraded = srv.upgrade(req, {
          data: {
            id: `ws-rebind-${++seq}`,
            authenticated: true,
            queueFilter: null,
            subscriptions: new Set(['*']),
          },
        });
        return upgraded ? undefined : new Response('upgrade failed', { status: 400 });
      },
      websocket: {
        open(socket) {
          ws.onOpen(socket);
        },
        message() {},
        close(socket) {
          ws.onClose(socket);
        },
      },
    });
    let client: Awaited<ReturnType<typeof openWebSocket>> | null = null;

    try {
      ws.startBroadcasts(qm1);
      client = await openWebSocket(`ws://127.0.0.1:${server.port}/ws`);
      await waitForCondition(() => ws.size === 1);
      expect(active.size).toBe(3);

      // Re-bind while already armed with an active real client -> must disarm old intervals & bind qm2
      capturedIntervals.length = 0;
      ws.startBroadcasts(qm2);
      expect(active.size).toBe(3);
      expect(capturedIntervals.length).toBe(3);

      // Trigger the 30s storage:status and 5s stats:snapshot callbacks and confirm qm2's data arrives
      const storageTick = capturedIntervals.find((entry) => entry.ms === 30000);
      const statsTick = capturedIntervals.find((entry) => entry.ms === 5000);
      expect(storageTick).toBeDefined();
      expect(statsTick).toBeDefined();
      storageTick!.cb();
      const storageEvent = await client.waitForEvent((m) => m.event === 'storage:status');
      const collections = (storageEvent.data as { collections: { jobIndex: number } }).collections;
      expect(collections.jobIndex).toBe(3);

      statsTick!.cb();
      const statsEvent = await client.waitForEvent((m) => m.event === 'stats:snapshot');
      const queues = (statsEvent.data as { queues: Record<string, unknown> }).queues;
      expect(Object.keys(queues)).toEqual(['qm2-only']);
    } finally {
      client?.ws.close();
      ws.stopBroadcasts();
      server.stop(true);
      for (const id of active) origClear(id);
      globalThis.setInterval = origSet;
      globalThis.clearInterval = origClear;
      qm1.shutdown();
      qm2.shutdown();
    }
  });

  test('SseHandler.createResponse does not leak client or timers if start() enqueue throws', () => {
    const qm = new QueueManager();
    const sse = new SseHandler();
    const tracker = trackIntervals();
    const origReadableStream = globalThis.ReadableStream;

    try {
      sse.startBroadcasts(qm);

      // Use a real ReadableStream whose real controller is already closed when start() runs
      globalThis.ReadableStream = class ClosedStartStream<T> extends origReadableStream<T> {
        constructor(source?: UnderlyingDefaultSource<T>, strategy?: QueuingStrategy<T>) {
          super(
            {
              start(controller) {
                controller.close();
                source?.start?.(controller);
              },
              cancel: source?.cancel,
            },
            strategy
          );
        }
      } as typeof ReadableStream;

      // ReadableStream constructor surfaces the synchronous start() throw from closed controller.enqueue()
      expect(() => sse.createResponse(null, '*')).toThrow();
      expect(sse.size).toBe(0);
      expect(tracker.active.size).toBe(0);
    } finally {
      globalThis.ReadableStream = origReadableStream;
      sse.closeAll();
      tracker.restore();
      qm.shutdown();
    }
  });
});
