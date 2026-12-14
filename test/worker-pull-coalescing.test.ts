import { expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { Worker } from '../src/client/worker';
import { closeAllSharedPools } from '../src/client/tcpPool';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

test('coalesces a released worker wave into the next batch pull', async () => {
  const totalJobs = 128;
  let acknowledged = 0;
  let singlePulls = 0;
  const pullbReqIds = new Set<string>();
  const batchPullSizes: number[] = [];

  const qm = new QueueManager();
  await qm.pushBatch(
    'coalesced-pulls',
    Array.from({ length: totalJobs }, (_, i) => ({ data: { index: i + 1 } }))
  );
  const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd, payload) => {
      if (cmd === 'PULL') {
        singlePulls++;
      } else if (cmd === 'PULLB' && typeof payload.reqId === 'string') {
        pullbReqIds.add(payload.reqId);
      } else if (cmd === 'ACKB') {
        acknowledged += Array.isArray(payload.ids) ? payload.ids.length : 0;
      } else if (cmd === 'ACK') {
        acknowledged++;
      }
      return 'forward';
    },
    onResponse: (payload) => {
      if (typeof payload.reqId === 'string' && pullbReqIds.has(payload.reqId)) {
        pullbReqIds.delete(payload.reqId);
        batchPullSizes.push(Array.isArray(payload.jobs) ? payload.jobs.length : 0);
      }
      return 'forward';
    },
  });
  const errors: Error[] = [];
  const worker = new Worker('coalesced-pulls', () => ({ ok: true }), {
    embedded: false,
    autorun: false,
    concurrency: 64,
    batchSize: 64,
    connection: {
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 8,
      pingInterval: 0,
      commandTimeout: 5000,
    },
  });
  worker.on('error', (error) => errors.push(error));

  try {
    worker.run();
    const deadline = Date.now() + 5000;
    while (
      (acknowledged < totalJobs || qm.getQueueJobCounts('coalesced-pulls').completed < totalJobs) &&
      Date.now() < deadline
    ) {
      await Bun.sleep(5);
    }
    expect(errors).toEqual([]);
    expect(acknowledged).toBe(totalJobs);
    expect(qm.getQueueJobCounts('coalesced-pulls').completed).toBe(totalJobs);
    expect({ singlePulls, batchPullSizes: batchPullSizes.filter((size) => size > 0) }).toEqual({
      singlePulls: 0,
      batchPullSizes: [64, 64],
    });
  } finally {
    await worker.close(true);
    proxy.stop();
    server.stop();
    qm.shutdown();
    closeAllSharedPools();
  }
}, 10_000);
