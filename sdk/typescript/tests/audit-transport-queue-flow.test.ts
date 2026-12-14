/**
 * Focused RED -> GREEN regressions for TypeScript SDK audit bugs #4, #7, #8:
 * - #4: Off-by-4-byte 64 MiB frame cap in transport.ts and validation.ts.
 * - #7: FlowProducer.getFlow NaN/negative depth/maxChildren & flow-plan Object.hasOwn.
 * - #8: Option-builder deep undefined stripping (addCron/setDlqConfig/setStallConfig)
 *       without weakening user job data validation.
 */

import { describe, expect, test } from 'bun:test';
import { createServer } from 'node:net';
import { BrokerAdmin } from '../src/admin.js';
import { createConnection } from '../src/canonical-transport/transport.js';
import { Connection } from '../src/connection.js';
import { SerializationError } from '../src/errors.js';
import { FlowProducer } from '../src/flow.js';
import { planFlows } from '../src/flow-plan.js';
import { MAX_FRAME_SIZE } from '../src/frame.js';
import { Queue } from '../src/queue.js';
import { resolveConnectionOptions } from '../src/validation.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

describe('Audit #4: 64 MiB + 4-byte header write queue cap', () => {
  test('default maxWriteQueueBytes allows MAX_FRAME_SIZE payload + 4-byte header', async () => {
    const resolved = resolveConnectionOptions('Connection', {});
    expect(resolved.maxWriteQueueBytes).toBe(MAX_FRAME_SIZE + 4);

    const server = createServer((sock) => {
      sock.resume();
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    const errors: Error[] = [];
    const { socket } = await createConnection({ host: '127.0.0.1', port }, 2000, {
      onData: () => {},
      onError: (err) => errors.push(err),
      onClose: () => {},
    });
    try {
      socket.write(Buffer.alloc(MAX_FRAME_SIZE + 4));
      await new Promise<void>((r) => setTimeout(r, 30));
      expect(errors).toHaveLength(0);
    } finally {
      socket.end();
      await new Promise<void>((r) => server.close(() => r()));
    }
  });
});

describe('Audit #7: FlowProducer.getFlow limits & flow-plan Object.hasOwn', () => {
  test('getFlow handles NaN/negative depth & maxChildren safely; planFlows ignores prototype keys', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('flow-lim');
    const fp = new FlowProducer({ host: '127.0.0.1', port: brokerPort });
    try {
      const tree = await fp.add({
        name: 'root',
        queueName,
        data: {},
        children: [
          {
            name: 'c1',
            queueName,
            data: {},
            children: [{ name: 'g1', queueName, data: {} }],
          },
          { name: 'c2', queueName, data: {} },
        ],
      });
      const full = await fp.getFlow({ id: tree.job.id });
      expect(full?.children).toHaveLength(2);

      expect((await fp.getFlow({ id: tree.job.id, depth: Number.NaN }))?.children).toBeUndefined();
      expect((await fp.getFlow({ id: tree.job.id, depth: -5 }))?.children).toBeUndefined();
      expect(
        (await fp.getFlow({ id: tree.job.id, maxChildren: Number.NaN }))?.children
      ).toBeUndefined();
      expect(
        (await fp.getFlow({ id: tree.job.id, maxChildren: -Infinity }))?.children
      ).toBeUndefined();
    } finally {
      fp.close();
    }

    const proto = { toString: { attempts: 9 }, inherited: { attempts: 7 } };
    const queuesOptions = Object.create(proto) as Record<string, { attempts?: number }>;
    queuesOptions.own = { attempts: 4 };
    const plan = planFlows(
      [
        { name: 'op', queueName: 'toString', data: { ok: 1 } },
        { name: 'op2', queueName: 'inherited', data: { ok: 2 } },
        { name: 'op3', queueName: 'own', data: { ok: 3 } },
      ],
      { queuesOptions }
    );
    expect(plan.jobs).toHaveLength(3);
    expect(plan.jobs[0].queue).toBe('toString');
    expect(plan.jobs[0].input.maxAttempts).toBeUndefined();
    expect(plan.jobs[1].input.maxAttempts).toBeUndefined();
    expect(plan.jobs[2].input.maxAttempts).toBe(4);
  });
});

describe('Audit #8: Strip undefined in option builders without weakening user data checks', () => {
  test('addCron, setDlqConfig, setStallConfig strip nested undefined; user data still rejects it', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queueName = uniqueQueue('strip-undef');
    const cronName = uniqueQueue('cron-strip');
    const admin = new BrokerAdmin(conn);
    const q = new Queue(queueName, { connection: conn });

    try {
      await admin.addCron({
        name: cronName,
        queue: queueName,
        schedule: '* * * * *',
        dedup: { ttl: 1000, extend: undefined },
        jobOptions: {
          maxAttempts: 3,
          delay: undefined,
          backoff: { type: 'exponential', delay: 100, maxDelay: undefined },
        },
      });
      const cronCmd = proxy.commands.find((c) => c.cmd === 'Cron')?.payload;
      expect(cronCmd?.dedup).toEqual({ ttl: 1000 });
      expect(cronCmd?.jobOptions).toEqual({
        maxAttempts: 3,
        backoff: { type: 'exponential', delay: 100 },
      });

      await q.setDlqConfig({ autoRetry: true, maxEntries: undefined });
      await q.setStallConfig({ stallInterval: 5000, gracePeriod: undefined });
      const dlqCmd = proxy.commands.find((c) => c.cmd === 'SetDlqConfig')?.payload;
      const stallCmd = proxy.commands.find((c) => c.cmd === 'SetStallConfig')?.payload;
      expect(dlqCmd?.config).toEqual({ autoRetry: true });
      expect(stallCmd?.config).toEqual({ stallInterval: 5000 });

      await expect(q.add('job', { nested: undefined })).rejects.toBeInstanceOf(SerializationError);
    } finally {
      await admin.deleteCron(cronName).catch(() => {});
      conn.close();
      await proxy.close();
    }
  });
});
