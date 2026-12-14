/**
 * Focused RED -> GREEN regressions for Skeptic R1 MINOR #12 (TypeScript SDK):
 * - Manually transitioned deliveries (`moveToDelayed`, `changeDelay`, etc.) are
 *   excluded from `JobHeartbeatB` and `Heartbeat.activeJobs` immediately while
 *   the processor is still running.
 * - Processor self-close detaches `closingPromise` safely so teardown completes
 *   cleanly without deadlocks or unhandled rejections even when the transport
 *   drops during shutdown.
 */

import { describe, expect, test } from 'bun:test';
import { Connection } from '../src/connection.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { sendWorkerHeartbeat } from '../src/worker-heartbeat.js';
import type { ActiveDelivery } from '../src/worker-types.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitUntil(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await sleep(15);
  }
}

describe('Skeptic R1 MINOR #12: external-transition heartbeat filter & self-close rejection safety', () => {
  test('sendWorkerHeartbeat omits handledExternally deliveries from JobHeartbeatB and activeJobs', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qName = uniqueQueue('hb-ext-unit');
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queue = new Queue(qName, { connection: conn });

    try {
      await queue.add('ext', { kind: 'ext' });
      await queue.add('live', { kind: 'live' });
      await conn.call({
        cmd: 'RegisterWorker',
        workerId: 'w-ext-filter',
        name: 'w-ext-filter',
        queues: [qName],
      });
      const pulled = await conn.call<{
        jobs: Array<{ id: string }>;
        tokens: string[];
      }>({ cmd: 'PULLB', queue: qName, count: 2, owner: 'w-ext-filter', timeout: 2000 });
      expect(pulled.jobs).toHaveLength(2);
      const extId = String(pulled.jobs[0].id);
      const extTok = pulled.tokens[0];
      const liveId = String(pulled.jobs[1].id);
      const liveTok = pulled.tokens[1];

      const deliveries = new Set<ActiveDelivery>([
        { id: extId, token: extTok, cancelled: false, handledExternally: true },
        { id: liveId, token: liveTok, cancelled: false, handledExternally: false },
      ]);

      const mark1 = proxy.commands.length;
      await sendWorkerHeartbeat({
        workerId: 'w-ext-filter',
        activeDeliveries: deliveries,
        isStopped: () => false,
        getProcessed: () => 0,
        getFailed: () => 0,
        safeCall: async (cmd) => {
          await conn.call(cmd);
          return true;
        },
        call: (cmd) => conn.call(cmd),
      });

      const batch1 = proxy.commands.slice(mark1);
      const hb = batch1.find((c) => c.cmd === 'Heartbeat')?.payload;
      const jhb = batch1.find((c) => c.cmd === 'JobHeartbeatB')?.payload;
      expect(hb?.activeJobs).toBe(1);
      expect(jhb?.ids).toEqual([liveId]);
      expect(jhb?.tokens).toEqual([liveTok]);

      // When every delivery is handledExternally, JobHeartbeatB is skipped completely.
      const mark2 = proxy.commands.length;
      await sendWorkerHeartbeat({
        workerId: 'w-ext-filter',
        activeDeliveries: new Set<ActiveDelivery>([
          { id: extId, token: extTok, cancelled: false, handledExternally: true },
        ]),
        isStopped: () => false,
        getProcessed: () => 0,
        getFailed: () => 0,
        safeCall: async (cmd) => {
          await conn.call(cmd);
          return true;
        },
        call: (cmd) => conn.call(cmd),
      });
      const batch2 = proxy.commands.slice(mark2);
      expect(batch2.find((c) => c.cmd === 'Heartbeat')?.payload.activeJobs).toBe(0);
      expect(batch2.filter((c) => c.cmd === 'JobHeartbeatB')).toHaveLength(0);

      await conn.call({ cmd: 'ACK', id: extId, token: extTok });
      await conn.call({ cmd: 'ACK', id: liveId, token: liveTok });
    } finally {
      queue.close();
      conn.close();
      await proxy.close();
    }
  });

  test('Worker omits moveToDelayed and changeDelay jobs from JobHeartbeatB while processor still awaits', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qName = uniqueQueue('ext-hb-live');
    const queue = new Queue<{ kind: string }>(qName, { host: '127.0.0.1', port: brokerPort });

    let releaseAll!: () => void;
    const hold = new Promise<void>((r) => (releaseAll = r));
    const readyFlags = new Set<string>();
    let markReady!: () => void;
    const allReady = new Promise<void>((r) => (markReady = r));

    const recordReady = (id: string) => {
      readyFlags.add(id);
      if (readyFlags.size === 3) markReady();
    };

    const delayJob = await queue.add('delay', { kind: 'delay' });
    const chgJob = await queue.add('chg', { kind: 'chg' });
    const liveJob = await queue.add('live', { kind: 'live' });

    const w = new Worker<{ kind: string }, string>(
      qName,
      async (job) => {
        if (job.data.kind === 'delay') {
          await job.moveToDelayed(5000);
          recordReady(job.id);
          await hold;
          return 'ignored-delay';
        }
        if (job.data.kind === 'chg') {
          await job.changeDelay(5000);
          recordReady(job.id);
          await hold;
          return 'ignored-chg';
        }
        recordReady(job.id);
        await hold;
        return 'ok-live';
      },
      {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        concurrency: 3,
        heartbeatIntervalS: 0.02,
        pollTimeoutMs: 50,
      }
    );

    try {
      w.run();
      await w.waitUntilReady();
      await allReady;

      const startIdx = proxy.commands.length;
      await waitUntil(
        () =>
          proxy.commands.slice(startIdx).some((c) => c.cmd === 'JobHeartbeatB') &&
          proxy.commands.slice(startIdx).some((c) => c.cmd === 'Heartbeat')
      );
      await sleep(50);
      const endIdx = proxy.commands.length;

      releaseAll();
      await w.close(false);

      const windowCmds = proxy.commands.slice(startIdx, endIdx);
      const capturedJobHbIds = windowCmds
        .filter((c) => c.cmd === 'JobHeartbeatB')
        .map((c) => [...(c.payload.ids as string[])]);
      const capturedActiveJobs = windowCmds
        .filter((c) => c.cmd === 'Heartbeat')
        .map((c) => Number(c.payload.activeJobs));

      expect(capturedJobHbIds.length).toBeGreaterThan(0);
      for (const batch of capturedJobHbIds) {
        expect(batch).toEqual([liveJob.id]);
      }
      expect(capturedActiveJobs.length).toBeGreaterThan(0);
      for (const count of capturedActiveJobs) {
        expect(count).toBe(1);
      }
      expect(proxy.commands.filter((c) => c.cmd === 'ACK').map((c) => c.payload.id)).toEqual([
        liveJob.id,
      ]);
      expect(await queue.getJobState(delayJob.id)).toBe('delayed');
      expect(await queue.getJobState(chgJob.id)).toBe('delayed');
      expect(await queue.getJobState(liveJob.id)).toBe('completed');
    } finally {
      releaseAll();
      await w.close(true);
      queue.close();
      await proxy.close();
    }
  });

  test('processor self-close without external close() awaiter causes no unhandled rejection', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => (cmd === 'UnregisterWorker' ? 'drop' : 'forward'),
    });
    const qName = uniqueQueue('self-close-safe');
    const queue = new Queue(qName, { host: '127.0.0.1', port: brokerPort });
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on('unhandledRejection', onUnhandled);

    let selfClosed!: () => void;
    const doneSelfClose = new Promise<void>((r) => (selfClosed = r));
    const w = new Worker(
      qName,
      async () => {
        await w.close(false);
        selfClosed();
        return 'ok';
      },
      {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        heartbeatIntervalS: 0,
        pollTimeoutMs: 50,
      }
    );
    w.on('error', () => {});

    try {
      const job = await queue.add('self-close-job', {});
      w.run();
      await w.waitUntilReady();
      await doneSelfClose;
      await waitUntil(() => w.isClosed());
      await sleep(50);

      expect(unhandled).toHaveLength(0);
      expect(await queue.getJobState(job.id)).toBe('completed');
      await expect(w.close(false)).resolves.toBeUndefined();
    } finally {
      await w.close(true);
      queue.close();
      await proxy.close();
      process.off('unhandledRejection', onUnhandled);
    }
  });
});
