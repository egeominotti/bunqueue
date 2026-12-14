import { describe, expect, test } from 'bun:test';
import { Connection } from '../src/connection.js';
import { ConnectionPool } from '../src/connection-pool.js';
import { CommandError } from '../src/errors.js';
import { FlowProducer } from '../src/flow.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

describe('W3-4: Queue, Job, Groups, Admin and FlowProducer hardening', () => {
  test('Queue pagination, waitForJob, GetDeduplicationJobId, addBulk, Job, Groups, Admin, Flow', async () => {
    const brokerPort = await getSharedBrokerPort();
    let corruptNextPushB = false;
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'PUSHB' && corruptNextPushB) {
          corruptNextPushB = false;
          return { reply: { ok: true, ids: ['only-one'] } };
        }
        return 'forward';
      },
    });
    const qName = uniqueQueue('qf-hardening');
    const doneQName = uniqueQueue('qf-done');
    const flowQName = uniqueQueue('qf-flow');
    const sharedQName = uniqueQueue('qf-shared');
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const q = new Queue(qName, { connection: conn });
    const doneQ = new Queue(doneQName, { host: '127.0.0.1', port: brokerPort });
    const sharedQ = new Queue(sharedQName, { host: '127.0.0.1', port: brokerPort });
    const flowConn = new Connection({ host: '127.0.0.1', port: brokerPort });
    const fp = new FlowProducer({ connection: flowConn });
    const doneWorker = new Worker(doneQName, async () => ({ ans: 7 }), {
      host: '127.0.0.1',
      port: brokerPort,
      pollTimeoutMs: 50,
      heartbeatIntervalS: 0,
    });

    try {
      await doneWorker.waitUntilReady();

      const dedupKey = `dk-${Date.now().toString(36)}`;
      const dedupJob = await q.add(
        'dedup',
        { ok: 1 },
        { deduplication: { id: dedupKey, ttl: 60_000 } }
      );
      expect(await q.getDeduplicationJobId(dedupKey)).toBe(dedupJob.id);

      await q.getJobs({ start: 1500, end: -1, asc: false });
      const getJobsCmd = proxy.commands.find((c) => c.cmd === 'GetJobs')?.payload;
      expect(getJobsCmd).toMatchObject({
        cmd: 'GetJobs',
        queue: qName,
        offset: 1500,
        limit: 1000,
        asc: false,
      });

      const doneJob = await doneQ.add('calc', { n: 7 });
      expect(await doneQ.waitForJob<{ ans: number }>(doneJob.id, 3000)).toEqual({ ans: 7 });

      expect(await q.addBulk([])).toEqual([]);
      await expect(q.waitForJob('missing-job-does-not-exist', 100)).rejects.toThrow(CommandError);

      const optA = { repeat: { every: 1000, limit: undefined }, groupMaxSize: 5 };
      corruptNextPushB = true;
      await expect(
        q.addBulk([
          { name: 'a', data: undefined, opts: optA },
          { name: 'b', data: 1 },
        ])
      ).rejects.toThrow(CommandError);

      await q.add('grouped', { g: 1 }, { groupId: 'g1' });
      expect(await q.pauseGroup('g1')).toBe(true);
      await q.setGroupConcurrency('g1', 3);
      expect(await q.getGroupConcurrency('g1')).toBe(3);
      expect(await q.getGroupsJobsCount()).toBeGreaterThanOrEqual(1);
      expect(await q.getPrometheusMetrics()).toContain('bunqueue');
      expect((await q.getStorageStatus()).diskFull).toBe(false);
      expect(typeof (await q.trimEvents(50))).toBe('number');

      const noTokJob = await q.add('job-ops', { v: 1 });
      await expect(noTokJob.extendLock(5000)).rejects.toThrow(CommandError);

      // Drain the earlier dedup job or pull specifically via a fresh queue for active Job ops.
      const activeQName = uniqueQueue('qf-active');
      const activeQ = new Queue(activeQName, { connection: conn });
      const pushed = await activeQ.add('active-op', { v: 1 });
      const pulled = await conn.call<{
        job: Record<string, unknown> | null;
        token?: string;
      }>({ cmd: 'PULL', queue: activeQName, owner: 'qf-owner', timeout: 2000 });
      expect(pulled.job).not.toBeNull();
      const activeToken = String(pulled.token);
      expect(
        await activeQ.extendJobLocks([{ id: pushed.id, token: activeToken, duration: 5000 }])
      ).toBe(1);

      const job = new Job(pulled.job!, conn, activeToken);
      await job.updateProgress(45);
      await job.updateData({ v: 2 });
      await job.heartbeat({ duration: 9000, token: activeToken });
      expect([job.progress, job.data]).toEqual([45, { v: 2 }]);
      const lastHb = [...proxy.commands].reverse().find((c) => c.cmd === 'JobHeartbeat')?.payload;
      expect(lastHb).toMatchObject({
        cmd: 'JobHeartbeat',
        id: pushed.id,
        token: activeToken,
        duration: 9000,
      });
      await conn.call({ cmd: 'ACK', id: pushed.id, token: activeToken });
      activeQ.close();

      // ConnectionPool ownership: closing FlowProducer does not close a borrowed pool.
      const pool = new ConnectionPool(2, { host: '127.0.0.1', port: brokerPort });
      new FlowProducer({ connection: pool }).close();
      expect(await pool.ping()).toBe(true);
      pool.close();

      // Real diamond DAG on the real broker: root -> [l, r], both l and r link shared child s.
      const tree = await fp.add({
        name: 'root',
        queueName: flowQName,
        children: [
          { name: 'l', queueName: flowQName },
          { name: 'r', queueName: flowQName },
        ],
      });
      const sharedChild = await sharedQ.add('s', { shared: true });
      const pulledLeaves = await flowConn.call<{
        jobs: Array<{ id: string }>;
        tokens: string[];
      }>({ cmd: 'PULLB', queue: flowQName, count: 2, owner: 'flow-owner', timeout: 2000 });
      expect(pulledLeaves.jobs).toHaveLength(2);
      for (let i = 0; i < pulledLeaves.jobs.length; i++) {
        await flowConn.call({
          cmd: 'MoveToWaitingChildren',
          id: String(pulledLeaves.jobs[i].id),
          token: pulledLeaves.tokens[i],
          child: { id: sharedChild.id, queue: sharedQName },
        });
      }

      expect((await fp.getFlow({ id: tree.job.id, maxChildren: -1 }))?.children).toBeUndefined();
      expect(await fp.getFlow({ id: tree.job.id, queueName: 'other' })).toBeNull();
      const d = await fp.getFlow({ id: tree.job.id, queueName: flowQName });
      expect(d?.children?.map((c) => c.children?.[0]?.job.id)).toEqual([
        sharedChild.id,
        sharedChild.id,
      ]);
    } finally {
      await doneWorker.close(true);
      fp.close();
      flowConn.close();
      sharedQ.close();
      doneQ.close();
      q.close();
      conn.close();
      await proxy.close();
    }
  });
});
