/**
 * Wave 1 Stability Regressions: WaitJob connection abort cleanup and Cloud sender lifecycle.
 *
 * Verifies disconnected WaitJob callers release immediately, stale WsSender open callbacks
 * cannot resurrect stopped senders, HttpSender preserves snapshot order on failed flushes,
 * and CloudAgent.stop() honors useHttp: false.
 */
import { afterEach, beforeEach, describe, expect, test } from 'bun:test';
import { decodeMessagePack as unpack } from '../src/shared/msgpack';
import { QueueManager } from '../src/application/queueManager';
import { handleWaitJob } from '../src/infrastructure/server/handlers/advanced/jobs';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { HttpSender } from '../src/infrastructure/cloud/httpSender';
import { WsSender } from '../src/infrastructure/cloud/wsSender';
import { CloudAgent } from '../src/infrastructure/cloud/cloudAgent';
import type { CloudConfig, CloudSnapshot } from '../src/infrastructure/cloud/types';

function makeSnapshot(seq: number): CloudSnapshot {
  return {
    instanceId: 'test-inst',
    instanceName: 'test',
    version: '1.0.0',
    hostname: 'localhost',
    pid: 1,
    startedAt: 0,
    timestamp: Date.now(),
    sequenceId: seq,
    stats: {
      waiting: 0,
      delayed: 0,
      active: 0,
      dlq: 0,
      completed: 0,
      totalPushed: '0',
      totalPulled: '0',
      totalCompleted: '0',
      totalFailed: '0',
      uptime: 0,
      cronJobs: 0,
      cronPending: 0,
    },
    throughput: { pushPerSec: 0, pullPerSec: 0, completePerSec: 0, failPerSec: 0 },
    latency: {
      averages: { pushMs: 0, pullMs: 0, ackMs: 0 },
      percentiles: {
        push: { p50: 0, p95: 0, p99: 0 },
        pull: { p50: 0, p95: 0, p99: 0 },
        ack: { p50: 0, p95: 0, p99: 0 },
      },
    },
    memory: { heapUsed: 0, heapTotal: 0, rss: 0, external: 0 },
    collections: {
      jobIndex: 0,
      completedJobs: 0,
      jobResults: 0,
      jobLogs: 0,
      customIdMap: 0,
      jobLocks: 0,
      processingTotal: 0,
      queuedTotal: 0,
      temporalIndexTotal: 0,
      delayedHeapTotal: 0,
    },
    queues: [],
    workers: { total: 0, active: 0, totalProcessed: 0, totalFailed: 0, activeJobs: 0 },
    crons: [],
    storage: { diskFull: false, error: null },
    taskErrors: {},
  } as unknown as CloudSnapshot;
}

function makeCloudConfig(url: string, overrides: Partial<CloudConfig> = {}): CloudConfig {
  return {
    url,
    apiKey: 'dk_test_123',
    signingSecret: null,
    instanceId: 'test-inst',
    instanceName: 'test',
    intervalMs: 15000,
    includeJobData: false,
    redactFields: [],
    eventFilter: [],
    bufferSize: 10,
    circuitBreakerThreshold: 5,
    circuitBreakerResetMs: 60000,
    useWebSocket: false,
    useHttp: true,
    remoteCommands: false,
    dataPath: null,
    ...overrides,
  };
}

describe('Wave 1 stability: WaitJob abort and Cloud sender lifecycle', () => {
  let server: ReturnType<typeof Bun.serve> | null = null;
  let receivedSeqs: number[] = [];
  let statusQueue: number[] = [];

  beforeEach(() => {
    receivedSeqs = [];
    statusQueue = [];
    server = Bun.serve({
      port: 0,
      fetch: async (req) => {
        const raw = Buffer.from(await req.arrayBuffer());
        const encoding = req.headers.get('content-encoding');
        const buf = encoding === 'zstd' ? Buffer.from(await Bun.zstdDecompress(raw)) : raw;
        const body = unpack(buf) as { sequenceId?: number };
        const nextStatus = statusQueue.length > 0 ? statusQueue.shift()! : 200;
        if (nextStatus === 200 && typeof body.sequenceId === 'number') {
          receivedSeqs.push(body.sequenceId);
        }
        return new Response('ok', { status: nextStatus });
      },
    });
  });

  afterEach(() => {
    server?.stop(true);
    server = null;
  });

  test('handleWaitJob unblocks immediately when connectionSignal aborts', async () => {
    const qm = new QueueManager();
    try {
      const job = await qm.push('wait-abort-q', { data: { hello: 'world' } });
      const connAbort = new AbortController();
      const ctx: HandlerContext = {
        queueManager: qm,
        authTokens: new Set(),
        authenticated: true,
        connectionSignal: connAbort.signal,
      };

      const waitPromise = handleWaitJob(
        { cmd: 'WaitJob', id: String(job.id), timeout: 60_000 },
        ctx,
        'w-1'
      );

      setTimeout(() => connAbort.abort(), 30);

      const outcome = await Promise.race([
        waitPromise.then((res) => ({ kind: 'settled' as const, res })),
        Bun.sleep(500).then(() => ({ kind: 'timed-out' as const })),
      ]);

      expect(outcome.kind).toBe('settled');
      if (outcome.kind === 'settled') {
        expect(outcome.res.ok).toBe(true);
        expect((outcome.res as { completed?: boolean }).completed).toBe(false);
      }
    } finally {
      qm.shutdown();
    }
  });

  test('WsSender.stop clears onopen, ignores stale open callbacks, and cancels in-flight async commands', async () => {
    const { encodeMessagePack } = await import('../src/shared/msgpack');
    let activeServerWs: import('bun').ServerWebSocket<unknown> | null = null;
    const wsServer = Bun.serve({
      port: 0,
      fetch(req, srv) {
        if (srv.upgrade(req)) return;
        return new Response('ok');
      },
      websocket: {
        open(ws) {
          activeServerWs = ws;
        },
        message() {},
      },
    });

    const url = `http://127.0.0.1:${wsServer.port}`;
    const sender = new WsSender(
      makeCloudConfig(url, { useWebSocket: true, remoteCommands: true }),
      'test-inst'
    );
    const sender2 = new WsSender(
      makeCloudConfig(url, { useWebSocket: true, remoteCommands: true }),
      'test-inst'
    );

    try {
      // 1. Stopping immediately clears onopen on the real WebSocket and ignores stale open callbacks
      sender.connect();
      const rawWs = Reflect.get(sender, 'ws') as WebSocket;
      const capturedOnOpen = rawWs.onopen;
      expect(typeof capturedOnOpen).toBe('function');

      sender.stop();
      expect(rawWs.onopen).toBeNull();

      capturedOnOpen?.call(rawWs, new Event('open'));
      expect(sender.isConnected()).toBe(false);
      await Bun.sleep(30);
      expect(sender.isConnected()).toBe(false);

      // 2. Real connected WebSocket delivers live zstd+msgpack command, then stop() drops post-stop commands
      const receivedCommands: string[] = [];
      sender2.setCommandHandler((cmd) => {
        receivedCommands.push(cmd.id);
      });
      sender2.connect();
      const connectDeadline = Date.now() + 2_000;
      while ((!sender2.isConnected() || !activeServerWs) && Date.now() < connectDeadline) {
        await Bun.sleep(10);
      }
      expect(sender2.isConnected()).toBe(true);

      const liveCmd = await Bun.zstdCompress(
        encodeMessagePack({ type: 'command', id: 'cmd-live', action: 'queue:list' })
      );
      activeServerWs!.send(liveCmd);
      const liveDeadline = Date.now() + 2_000;
      while (receivedCommands.length === 0 && Date.now() < liveDeadline) {
        await Bun.sleep(10);
      }
      expect(receivedCommands).toEqual(['cmd-live']);

      // Send a compressed command and stop immediately before async decode/dispatch settles
      const postStopCmd = await Bun.zstdCompress(
        encodeMessagePack({ type: 'command', id: 'cmd-after-stop', action: 'queue:list' })
      );
      activeServerWs!.send(postStopCmd);
      sender2.stop();
      await Bun.sleep(40);
      expect(receivedCommands).toEqual(['cmd-live']);
    } finally {
      sender.stop();
      sender2.stop();
      wsServer.stop(true);
    }
  });

  test('HttpSender preserves chronological snapshot order when a buffered flush fails', async () => {
    const sender = new HttpSender(
      makeCloudConfig(`http://127.0.0.1:${server!.port}`, { circuitBreakerThreshold: 10 })
    );

    // Build buffer [1, 2], then fail a flush of [1] while [2] is still buffered.
    statusQueue = [
      500, // send(1): post(1) fails -> buffer [1]
      500, // send(2): flush(1) fails -> buffer [1]
      500, // send(2): post(2) fails -> buffer [1, 2]
      500, // send(3): flush(1) fails -> must stay [1, 2], NOT [2, 1]
      500, // send(3): post(3) fails -> buffer [1, 2, 3]
      200, // send(4): flush(1)
      200, // send(4): flush(2)
      200, // send(4): flush(3)
      200, // send(4): post(4)
    ];

    await sender.send(makeSnapshot(1));
    await sender.send(makeSnapshot(2));
    await sender.send(makeSnapshot(3));
    expect(sender.getBufferSize()).toBe(3);

    await sender.send(makeSnapshot(4));
    expect(sender.getBufferSize()).toBe(0);
    expect(receivedSeqs).toEqual([1, 2, 3, 4]);
  });

  test('CloudAgent.stop does not send HTTP snapshot when useHttp is false', async () => {
    const qm = new QueueManager();
    try {
      const agent = new CloudAgent(
        qm,
        makeCloudConfig(`http://127.0.0.1:${server!.port}`, {
          useHttp: false,
          useWebSocket: false,
        })
      );
      agent.start();
      await agent.stop();
      expect(receivedSeqs).toEqual([]);
    } finally {
      qm.shutdown();
    }
  });
});
