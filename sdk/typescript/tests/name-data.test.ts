import { describe, expect, test } from 'bun:test';
import { Connection } from '../src/connection.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import type { PulledJobsResponse } from '../src/responses.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

describe('name and data wire separation', () => {
  test('PUSH and producer stubs keep an object data.name as user data', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const connection = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queueName = uniqueQueue('named');
    const queue = new Queue(queueName, { connection });
    const data = { name: 'customer-visible', to: 'a@b.c' };

    try {
      const job = await queue.add('send-email', data);

      expect(proxy.commands[0]?.payload).toMatchObject({
        cmd: 'PUSH',
        queue: queueName,
        name: 'send-email',
        data,
      });
      expect(job.name).toBe('send-email');
      expect(job.data).toEqual(data);

      const fetched = await queue.getJob(job.id);
      expect(fetched?.name).toBe('send-email');
      expect(fetched?.data).toEqual(data);
    } finally {
      connection.close();
      await proxy.close();
    }
  });

  test('PUSHB preserves names and primitive payloads without wrapping', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const connection = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queueName = uniqueQueue('named-bulk');
    const queue = new Queue<unknown>(queueName, { connection });

    try {
      const jobs = await queue.addBulk([
        { name: 'object-job', data: { name: 'user-name', value: 1 } },
        { name: 'scalar-job', data: 42 },
      ]);

      expect(proxy.commands[0]?.payload).toMatchObject({
        cmd: 'PUSHB',
        queue: queueName,
        jobs: [
          { name: 'object-job', data: { name: 'user-name', value: 1 } },
          { name: 'scalar-job', data: 42 },
        ],
      });
      expect(jobs.map((job) => [job.name, job.data])).toEqual([
        ['object-job', { name: 'user-name', value: 1 }],
        ['scalar-job', 42],
      ]);
    } finally {
      connection.close();
      await proxy.close();
    }
  });

  test('Job prefers top-level name and only unwraps a legacy data envelope', () => {
    const modern = new Job({ name: 'modern-op', data: { name: 'user-name', value: 1 } });
    const legacy = new Job({ data: { name: 'legacy-op', value: 2 } });
    const scalar = new Job({ name: 'scalar-op', data: false });

    expect([modern.name, modern.data]).toEqual(['modern-op', { name: 'user-name', value: 1 }]);
    expect([legacy.name, legacy.data]).toEqual(['legacy-op', { value: 2 }]);
    expect([scalar.name, scalar.data]).toEqual(['scalar-op', false]);
  });

  test('worker-owned Job mutations forward the delivery token', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const queueName = uniqueQueue('leased');
    const setupQueue = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    const pullConn = new Connection({ host: '127.0.0.1', port: brokerPort });
    const mutationConn = new Connection({ host: '127.0.0.1', port: proxy.port });

    try {
      await setupQueue.addBulk([
        { name: 'm1', data: { i: 1 } },
        { name: 'm2', data: { i: 2 } },
        { name: 'm3', data: { i: 3 } },
        { name: 'm4', data: { i: 4 } },
      ]);
      const pulled = await pullConn.call<PulledJobsResponse>({
        cmd: 'PULLB',
        queue: queueName,
        count: 4,
        owner: 'leased-owner',
        timeout: 2000,
      });
      const rawJobs = pulled.jobs ?? [];
      const tokens = pulled.tokens ?? [];
      expect(rawJobs).toHaveLength(4);

      const [j1, j2, j3, j4] = rawJobs.map((raw, i) => new Job(raw, mutationConn, tokens[i]));

      await j1.retry();
      await j2.changeDelay(30_000);
      await j3.moveToDelayed(60_000);
      await j4.discard();

      expect(proxy.commands.map((c) => c.payload)).toMatchObject([
        { cmd: 'MoveToWait', id: j1.id, token: j1.token },
        { cmd: 'ChangeDelay', id: j2.id, delay: 30_000, token: j2.token },
        { cmd: 'MoveToDelayed', id: j3.id, delay: 60_000, token: j3.token },
        { cmd: 'Discard', id: j4.id, token: j4.token },
      ]);
      expect(await setupQueue.getJobState(j1.id)).toBe('waiting');
      expect(await setupQueue.getJobState(j2.id)).toBe('delayed');
      expect(await setupQueue.getJobState(j3.id)).toBe('delayed');
      expect(await setupQueue.getJobState(j4.id)).toBe('failed');
    } finally {
      mutationConn.close();
      pullConn.close();
      setupQueue.close();
      await proxy.close();
    }
  });
});
