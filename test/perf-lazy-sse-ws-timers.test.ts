/**
 * Regression tests for lazy SSE and WebSocket broadcast timers:
 * - Zero `setInterval` timers armed while 0 clients are connected
 * - Timers arm once on first client connect (4 for SSE, 3 for WS)
 * - Timers clear immediately when last client disconnects (cancel/onClose OR dead-client prune)
 * - Reconnecting re-arms timers cleanly; closeAll()/stopBroadcasts() disables them
 */

import { describe, expect, test } from 'bun:test';
import type { ServerWebSocket } from 'bun';
import { QueueManager } from '../src/application/queueManager';
import { EventType } from '../src/domain/types/queue';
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

function makeWs(id: string, sendImpl: (msg: string) => void = () => {}): ServerWebSocket<WsData> {
  return {
    data: {
      id,
      authenticated: true,
      queueFilter: null,
      subscriptions: new Set(['*']),
    },
    send: sendImpl,
    getBufferedAmount: () => 0,
  } as unknown as ServerWebSocket<WsData>;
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
      onlyClient.controller.enqueue = () => {
        throw new Error('closed stream');
      };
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

  test('WsHandler arms 0 intervals when idle, 3 on first client, and clears on last close or dead prune', () => {
    const qm = new QueueManager();
    const ws = new WsHandler();
    const tracker = trackIntervals();
    try {
      ws.startBroadcasts(qm);
      expect(ws.size).toBe(0);
      expect(tracker.active.size).toBe(0);

      const s1 = makeWs('ws-1');
      const s2 = makeWs('ws-2');
      ws.onOpen(s1);
      expect(ws.size).toBe(1);
      expect(tracker.active.size).toBe(3);

      ws.onOpen(s2);
      expect(ws.size).toBe(2);
      expect(tracker.active.size).toBe(3);

      ws.onClose(s1);
      expect(ws.size).toBe(1);
      expect(tracker.active.size).toBe(3);

      ws.onClose(s2);
      expect(ws.size).toBe(0);
      expect(tracker.active.size).toBe(0);

      // Reconnect + dead-client pruning via broadcast()
      const s3 = makeWs('ws-3', () => {
        throw new Error('socket closed');
      });
      ws.onOpen(s3);
      expect(tracker.active.size).toBe(3);
      ws.broadcast({
        eventType: EventType.Pushed,
        queue: 'q1',
        jobId: 'j1',
        timestamp: Date.now(),
      });
      expect(ws.size).toBe(0);
      expect(tracker.active.size).toBe(0);

      // After stopBroadcasts(), new opens do not arm timers
      ws.stopBroadcasts();
      const s4 = makeWs('ws-4');
      ws.onOpen(s4);
      expect(tracker.active.size).toBe(0);
      ws.onClose(s4);
    } finally {
      ws.stopBroadcasts();
      tracker.restore();
      qm.shutdown();
    }
  });

  test('re-enabling startBroadcasts with a new QueueManager re-binds armed timers cleanly', () => {
    const qm1 = new QueueManager();
    const qm2 = new QueueManager();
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

    try {
      let qm1HealthCalls = 0;
      let qm2HealthCalls = 0;
      const orig1 = qm1.getStorageStatus.bind(qm1);
      const orig2 = qm2.getStorageStatus.bind(qm2);
      qm1.getStorageStatus = () => {
        qm1HealthCalls++;
        return orig1();
      };
      qm2.getStorageStatus = () => {
        qm2HealthCalls++;
        return orig2();
      };

      ws.startBroadcasts(qm1);
      const s1 = makeWs('ws-rebind');
      ws.onOpen(s1);
      expect(active.size).toBe(3);

      // Re-bind while already armed with an active client -> must disarm old intervals & bind qm2
      capturedIntervals.length = 0;
      ws.startBroadcasts(qm2);
      expect(active.size).toBe(3);
      expect(capturedIntervals.length).toBe(3);

      // Trigger the 30s storage:status callback and confirm only qm2 is queried
      const storageTick = capturedIntervals.find((entry) => entry.ms === 30000);
      expect(storageTick).toBeDefined();
      storageTick!.cb();
      expect(qm1HealthCalls).toBe(0);
      expect(qm2HealthCalls).toBe(1);
    } finally {
      ws.stopBroadcasts();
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

      // Simulate a ReadableStream whose controller.enqueue throws synchronously during start()
      globalThis.ReadableStream = class FailingStartStream<T> extends origReadableStream<T> {
        constructor(source?: UnderlyingDefaultSource<T>, strategy?: QueuingStrategy<T>) {
          super(
            {
              start(controller) {
                const brokenController = {
                  ...controller,
                  enqueue: () => {
                    throw new Error('simulated start enqueue failure');
                  },
                } as unknown as ReadableStreamDefaultController<T>;
                source?.start?.(brokenController);
              },
              cancel: source?.cancel,
            },
            strategy
          );
        }
      } as typeof ReadableStream;

      // ReadableStream constructor surfaces the synchronous start() throw
      expect(() => sse.createResponse(null, '*')).toThrow('simulated start enqueue failure');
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
