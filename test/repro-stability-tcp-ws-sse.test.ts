/**
 * Wave 1 Stability Regressions: TCP, WebSocket, SSE, and wire queue-name guards.
 *
 * Each test exercises the real server/transport path and proves crash-safety,
 * bounded backpressure, and leak-free cleanup without altering business logic.
 */
import { describe, expect, test } from 'bun:test';
import net from 'node:net';
import { encodeBigIntExtBytes } from '../src/shared/msgpack/ext';
import { QueueManager } from '../src/application/queueManager';
import type { EventsManager } from '../src/application/eventsManager';
import { EventType } from '../src/domain/types/queue';
import type { JobId } from '../src/domain/types/job';
import { createHttpServer } from '../src/infrastructure/server/http';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
import { SseHandler } from '../src/infrastructure/server/sseHandler';
import { validateQueueName } from '../src/infrastructure/server/protocol/validation';
import { generatePrometheusMetrics } from '../src/application/metricsExporter';

async function sendRawTcpFrame(
  port: number,
  framedBytes: Uint8Array,
  timeoutMs = 1500
): Promise<Record<string, unknown> | null> {
  return new Promise((resolve, reject) => {
    const parser = new FrameParser();
    let settled = false;
    let activeSocket: { end: () => void } | null = null;
    const finish = (value: Record<string, unknown> | null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(value);
    };
    const timer = setTimeout(() => {
      activeSocket?.end();
      finish(null);
    }, timeoutMs);

    void Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: {
        open(socket) {
          activeSocket = socket;
          socket.write(framedBytes);
        },
        data(socket, chunk) {
          const frames = parser.addData(new Uint8Array(chunk));
          if (frames.length > 0) {
            const decoded = decodeMessagePack<Record<string, unknown>>(frames[0]!);
            finish(decoded);
            socket.end();
          }
        },
        close() {
          finish(null);
        },
        error(_socket, err) {
          if (!settled) {
            settled = true;
            clearTimeout(timer);
            reject(err);
          }
        },
      },
    }).catch((err: unknown) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(err instanceof Error ? err : new Error(String(err)));
      }
    });
  });
}

describe('Wave 1 stability: TCP, WS, SSE and queue-name validation', () => {
  test('TCP server survives unencodable non-string reqId without unhandledRejection', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, {
      port: 0,
      hostname: '127.0.0.1',
      authTokens: ['secret-token'],
    });
    const rejections: unknown[] = [];
    const onRejection = (reason: unknown) => {
      rejections.push(reason);
    };
    process.on('unhandledRejection', onRejection);

    try {
      const encodeWithBigReqId = (cmd: string, queue?: string): Uint8Array => {
        const bigBytes = encodeBigIntExtBytes(1n << 100n);
        const parts: Uint8Array[] = [
          new Uint8Array([queue ? 0x83 : 0x82]),
          encodeMessagePack('cmd'),
          encodeMessagePack(cmd),
        ];
        if (queue) {
          parts.push(encodeMessagePack('queue'), encodeMessagePack(queue));
        }
        parts.push(
          encodeMessagePack('reqId'),
          new Uint8Array([0xc7, bigBytes.byteLength, 0x42]),
          bigBytes
        );
        return Buffer.concat(parts);
      };
      const badPayload = encodeWithBigReqId('Stats');
      const response = await sendRawTcpFrame(server.server.port, FrameParser.frame(badPayload));

      // Allow any async rejection microtasks to surface
      await Bun.sleep(50);

      expect(rejections).toEqual([]);
      expect(response).not.toBeNull();
      expect(response?.ok).toBe(false);
      expect(response?.error).toBe('Not authenticated');
      expect(response?.reqId).toBeUndefined();

      // SubscribeEvents with unencodable reqId also replies cleanly without rejection
      const badSub = encodeWithBigReqId('SubscribeEvents', 'q');
      const subResp = await sendRawTcpFrame(server.server.port, FrameParser.frame(badSub));
      await Bun.sleep(20);
      expect(rejections).toEqual([]);
      expect(subResp?.ok).toBe(false);
      expect(subResp?.error).toBe('Not authenticated');
      expect(subResp?.reqId).toBeUndefined();

      // Broker remains healthy for subsequent legitimate connections
      const authPayload = encodeMessagePack({ cmd: 'Auth', token: 'secret-token', reqId: 'ok-1' });
      const authResp = await sendRawTcpFrame(server.server.port, FrameParser.frame(authPayload));
      expect(authResp?.ok).toBe(true);
      expect(authResp?.reqId).toBe('ok-1');
    } finally {
      process.off('unhandledRejection', onRejection);
      server.stop();
      qm.shutdown();
    }
  });

  test('TCP server releases event bridge on abrupt SubscribeEvents close and aborts connection on write overflow', async () => {
    const qm = new QueueManager();
    const eventsManager = (qm as unknown as { eventsManager: EventsManager }).eventsManager;
    const baselineSubscribers = eventsManager.subscriberCount;
    const server = createTcpServer(qm, {
      port: 0,
      hostname: '127.0.0.1',
      maxWriteQueueBytes: 64 * 1024,
      idleTimeoutMs: 0,
    });

    try {
      // 1. Rapid SubscribeEvents + immediate socket teardown must not leak event bridge
      for (let i = 0; i < 10; i++) {
        const sock = net.connect({ host: '127.0.0.1', port: server.server.port });
        await new Promise<void>((resolve, reject) => {
          sock.once('connect', resolve);
          sock.once('error', reject);
        });
        sock.write(
          Buffer.from(
            FrameParser.frame(
              encodeMessagePack({
                cmd: 'SubscribeEvents',
                queue: 'orders',
                eventTypes: ['completed'],
                reqId: `sub-${i}`,
              })
            )
          )
        );
        sock.destroy();
      }

      const closeDeadline = Date.now() + 2_000;
      while (server.getConnectionCount() > 0 && Date.now() < closeDeadline) {
        await Bun.sleep(10);
      }
      expect(server.getConnectionCount()).toBe(0);
      expect(eventsManager.subscriberCount).toBe(baselineSubscribers);

      // 2. Write-overflow on a stalled reader drops the connection and aborts its signal
      const stalledReader = net.connect({ host: '127.0.0.1', port: server.server.port });
      try {
        await new Promise<void>((resolve, reject) => {
          stalledReader.once('connect', resolve);
          stalledReader.once('error', reject);
        });
        stalledReader.pause();

        const connectDeadline = Date.now() + 2_000;
        while (server.getConnectionCount() === 0 && Date.now() < connectDeadline) {
          await Bun.sleep(10);
        }
        expect(server.getConnectionCount()).toBe(1);
        const serverSock = [...server.connections.values()][0]!;
        const abortSignal = serverSock.data.abortController.signal;
        expect(abortSignal.aborted).toBe(false);

        const bigPayload = { type: 'event', data: 'X'.repeat(32 * 1024) };
        const overflowDeadline = Date.now() + 5_000;
        while (!abortSignal.aborted && Date.now() < overflowDeadline) {
          server.broadcast(bigPayload);
          await Bun.sleep(2);
        }

        expect(abortSignal.aborted).toBe(true);
        const dropDeadline = Date.now() + 2_000;
        while (server.getConnectionCount() > 0 && Date.now() < dropDeadline) {
          await Bun.sleep(10);
        }
        expect(server.getConnectionCount()).toBe(0);
      } finally {
        stalledReader.destroy();
      }
    } finally {
      server.stop();
      qm.shutdown();
    }
  });

  test('WebSocket transport handles abrupt client close mid-command without unhandledRejection', async () => {
    const qm = new QueueManager();
    const server = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const rejections: unknown[] = [];
    const onRejection = (reason: unknown) => {
      rejections.push(reason);
    };
    process.on('unhandledRejection', onRejection);

    try {
      const wsUrl = `ws://127.0.0.1:${server.server.port}/ws`;
      for (let i = 0; i < 5; i++) {
        const ws = new WebSocket(wsUrl);
        await new Promise<void>((resolve, reject) => {
          ws.addEventListener('open', () => resolve(), { once: true });
          ws.addEventListener('error', () => reject(new Error('WS connect failed')), {
            once: true,
          });
        });
        // Pipeline valid command, Subscribe, and invalid JSON then close immediately mid-flight
        ws.send(JSON.stringify({ cmd: 'Ping', reqId: `p-${i}` }));
        ws.send(JSON.stringify({ cmd: 'Subscribe', events: ['job:*'], reqId: `s-${i}` }));
        ws.send('{bad-json');
        ws.close();
      }

      const cleanupDeadline = Date.now() + 2_000;
      while (server.getWsClientCount() > 0 && Date.now() < cleanupDeadline) {
        await Bun.sleep(10);
      }
      await Bun.sleep(30);

      expect(rejections).toEqual([]);
      expect(server.getWsClientCount()).toBe(0);

      // Server remains healthy for subsequent WebSocket clients
      const healthy = new WebSocket(wsUrl);
      try {
        await new Promise<void>((resolve, reject) => {
          healthy.addEventListener('open', () => resolve(), { once: true });
          healthy.addEventListener('error', () => reject(new Error('WS connect failed')), {
            once: true,
          });
        });
        const reply = await new Promise<Record<string, unknown>>((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error('WS ping timeout')), 2_000);
          healthy.addEventListener(
            'message',
            (ev) => {
              clearTimeout(timer);
              resolve(JSON.parse(String(ev.data)) as Record<string, unknown>);
            },
            { once: true }
          );
          healthy.send(JSON.stringify({ cmd: 'Ping', reqId: 'healthy-1' }));
        });
        expect(reply).toMatchObject({ ok: true, reqId: 'healthy-1' });
      } finally {
        healthy.close();
      }
    } finally {
      process.off('unhandledRejection', onRejection);
      server.stop();
      qm.shutdown();
    }
  });

  test('SseHandler bounds queued bytes for stalled consumers instead of growing unboundedly', async () => {
    const sse = new SseHandler();
    try {
      // Open an SSE stream and intentionally never consume its body (stalled client)
      const res = sse.createResponse(null, '*');
      expect(res.status).toBe(200);
      expect(sse.size).toBe(1);

      const largeQueue = 'q'.repeat(200);
      // Broadcast ~2.4 MiB of events (well above 1 MiB high-water mark)
      for (let i = 0; i < 8000; i++) {
        sse.broadcast({
          eventType: EventType.Pushed,
          queue: largeQueue,
          jobId: `job-${i}` as JobId,
          timestamp: i,
        });
      }

      // Backpressure must bound buffered stream bytes (~1 MiB) and count drops
      const client = [...sse.getClients().values()][0]!;
      expect(sse.droppedMessages).toBeGreaterThan(0);

      // Closing a backpressured client must be pruned on heartbeat without inflating droppedMessages
      const droppedBeforeClose = sse.droppedMessages;
      client.controller.close();
      (sse as unknown as { sendHeartbeat: () => void }).sendHeartbeat();
      expect(sse.size).toBe(0);
      expect(sse.droppedMessages).toBe(droppedBeforeClose);

      const bufferedBytes = (await res.arrayBuffer()).byteLength;
      expect(bufferedBytes).toBeLessThan(1_200_000);
    } finally {
      sse.closeAll();
    }
  });

  test('validateQueueName rejects non-string wire values and Prometheus escapeLabel handles them safely', async () => {
    expect(validateQueueName(undefined as unknown as string)).toBe('Queue name is required');
    expect(validateQueueName(null as unknown as string)).toBe('Queue name is required');
    expect(validateQueueName('')).toBe('Queue name is required');
    expect(validateQueueName(123 as unknown as string)).toBe('Queue name must be a string');
    expect(validateQueueName(['emails'] as unknown as string)).toBe('Queue name must be a string');
    expect(validateQueueName({ toString: () => 'ok' } as unknown as string)).toBe(
      'Queue name must be a string'
    );

    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    try {
      const badPush = encodeMessagePack({ cmd: 'PUSH', queue: 123, data: { x: 1 }, reqId: 'q1' });
      const resp = await sendRawTcpFrame(server.server.port, FrameParser.frame(badPush));
      expect(resp?.ok).toBe(false);
      expect(resp?.error).toBe('Queue name must be a string');

      // Defense-in-depth: generatePrometheusMetrics never throws on non-string or null-proto keys
      const qStats = (totalCompleted: bigint, totalFailed: bigint) => ({
        waiting: 0,
        prioritized: 0,
        delayed: 0,
        active: 0,
        dlq: 0,
        totalCompleted,
        totalFailed,
      });
      const nullProto = Object.create(null) as string;
      const metrics = generatePrometheusMetrics(
        qm.getStats(),
        qm.workerManager,
        qm.webhookManager,
        new Map([
          [123 as unknown as string, qStats(1n, 0n)],
          [nullProto, qStats(0n, 1n)],
        ])
      );
      expect(metrics).toContain('queue="123"');
      expect(metrics).toContain('queue="[invalid]"');
    } finally {
      server.stop();
      qm.shutdown();
    }
  });
});
