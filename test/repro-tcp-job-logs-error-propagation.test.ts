/**
 * Regression test for silent TCP error swallowing on job log operations:
 * - `Queue.getJobLogs` fabricated `{ logs: [], count: 0 }` on `{ ok: false, error }`
 * - `Queue.addJobLog` returned `0` on broker/storage errors (instead of only `'Job not found'`)
 * - `Worker` `job.log`, `createJobProxy().log`, and `createSimpleJob().log` ignored `{ ok: false }`
 *
 * Uncovered during the 24h Proxmox multi-VM soak when a PG job completed with 4 logs
 * written and `getJobLogs()` returned `{ logs: [], count: 0 }` on a transient broker error.
 */
import { describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { jobId } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { Queue } from '../src/client/queue';
import { Worker } from '../src/client/worker';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const SATURATED = 'PostgreSQL operation queue is saturated';

describe('TCP job logs error propagation', () => {
  test('Queue.getJobLogs and Queue.addJobLog propagate broker errors while preserving empty/not-found semantics', async () => {
    let fault: 'forward' | 'saturated' | 'bare-fail' = 'forward';
    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => {
        if (cmd === 'GetLogs' || cmd === 'AddLog') {
          if (fault === 'saturated') return { reply: { ok: false, error: SATURATED } };
          if (fault === 'bare-fail') return { reply: { ok: false } };
        }
        return 'forward';
      },
    });

    const queue = new Queue('logs-err-prop', {
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });

    try {
      const added = await queue.add('task', { v: 1 }, { durable: true });

      fault = 'saturated';
      await expect(queue.getJobLogs(added.id)).rejects.toThrow(SATURATED);
      await expect(queue.addJobLog(added.id, 'step')).rejects.toThrow(SATURATED);

      fault = 'bare-fail';
      await expect(queue.getJobLogs(added.id)).rejects.toThrow('GetLogs failed');
      await expect(queue.addJobLog(added.id, 'step')).rejects.toThrow('AddLog failed');

      fault = 'forward';
      expect(await queue.addJobLog('missing-job', 'step')).toBe(0);
      expect(await queue.getJobLogs('missing-job')).toEqual({ logs: [], count: 0 });

      expect(await queue.addJobLog(added.id, 'hb-step-25')).toBe(1);
      expect(qm.addLog(jobId(added.id), 'hb-step-50', 'warn')).toBe(true);
      expect(await queue.getJobLogs(added.id)).toEqual({
        logs: ['[info] hb-step-25', '[warn] hb-step-50'],
        count: 2,
      });
    } finally {
      queue.close();
      proxy.stop();
      server.stop();
      qm.shutdown();
    }
  });

  test('Worker job.log rejects on broker errors without emitting log event, and resolves on Job not found', async () => {
    let addLogMode: 'saturated' | 'not-found' | 'forward' = 'saturated';
    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => {
        if (cmd === 'AddLog') {
          if (addLogMode === 'saturated') return { reply: { ok: false, error: SATURATED } };
          if (addLogMode === 'not-found') return { reply: { ok: false, error: 'Job not found' } };
        }
        return 'forward';
      },
    });

    const queue = new Queue('logs-err-worker', {
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });

    const emittedLogs: string[] = [];
    let caught: Error | null = null;
    const completed = Promise.withResolvers<undefined>();

    const worker = new Worker(
      'logs-err-worker',
      async (job) => {
        try {
          await job.log('should-fail');
        } catch (err) {
          caught = err as Error;
        }
        addLogMode = 'not-found';
        await job.log('missing-job-noop');
        addLogMode = 'forward';
        await job.log('persisted-log');
      },
      {
        embedded: false,
        concurrency: 1,
        heartbeatInterval: 0,
        pollTimeout: 100,
        connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
      }
    );
    worker.on('log', (_job, message: string) => emittedLogs.push(message));
    worker.on('completed', () => completed.resolve(undefined));
    worker.on('error', () => {});

    try {
      const added = await queue.add('log-job', { ok: true }, { durable: true });
      await Promise.race([
        completed.promise,
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error('worker timed out')), 5_000)
        ),
      ]);

      expect(caught).not.toBeNull();
      expect(caught!.message).toBe(SATURATED);
      expect(emittedLogs).not.toContain('should-fail');
      expect(emittedLogs).toContain('persisted-log');
      expect(await queue.getJobLogs(added.id)).toEqual({
        logs: ['[info] persisted-log'],
        count: 1,
      });
    } finally {
      await worker.close(true);
      queue.close();
      proxy.stop();
      server.stop();
      qm.shutdown();
    }
  });

  test('createJobProxy and createSimpleJob log() propagate broker errors and allow Job not found', async () => {
    let addLogMode: 'forward' | 'saturated' | 'bare-fail' = 'forward';
    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => {
        if (cmd === 'AddLog') {
          if (addLogMode === 'saturated') return { reply: { ok: false, error: SATURATED } };
          if (addLogMode === 'bare-fail') return { reply: { ok: false } };
        }
        return 'forward';
      },
    });

    const queue = new Queue('logs-err-proxies', {
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });

    try {
      // queue.add() returns a TcpJobProxy (createJobProxy); queue.getJobsAsync() returns SimpleJob (createSimpleJob).
      const proxyJob = await queue.add('task', { kind: 'proxy' }, { durable: true });
      const [simpleJob] = await queue.getJobsAsync({ state: 'waiting' });
      expect(simpleJob).toBeDefined();
      expect(simpleJob.id).toBe(proxyJob.id);

      for (const job of [proxyJob, simpleJob]) {
        addLogMode = 'saturated';
        await expect(job.log('step-1')).rejects.toThrow(SATURATED);

        addLogMode = 'bare-fail';
        await expect(job.log('step-2')).rejects.toThrow('AddLog failed');

        addLogMode = 'forward';
        await expect(job.log('step-4')).resolves.toBeUndefined();
      }

      expect((await queue.getJobLogs(proxyJob.id)).count).toBe(2);

      // Removing the job causes the real broker to return `{ ok: false, error: 'Job not found' }`.
      await queue.removeAsync(proxyJob.id);
      addLogMode = 'forward';
      for (const job of [proxyJob, simpleJob]) {
        await expect(job.log('step-3')).resolves.toBeUndefined();
      }
    } finally {
      queue.close();
      proxy.stop();
      server.stop();
      qm.shutdown();
    }
  });
});
