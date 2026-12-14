/**
 * Regression test for Worker failure and DelayedError outcome loss on transient
 * TCP/broker errors (such as PostgreSQL operation-queue saturation or rolling
 * broker failover).
 *
 * Uncovered during the 24h Proxmox multi-VM soak: a processor threw
 * UnrecoverableError, the single FAIL attempt hit "PostgreSQL operation queue
 * is saturated", handleJobFailure dropped FAIL without retrying, the lease
 * expired, and the unrecoverable job re-executed multiple times. Meanwhile,
 * handleDelayedError did not even check response.ok on MoveToDelayed.
 */
import { describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { DelayedError, UnrecoverableError } from '../src/client/errors';
import { Worker } from '../src/client/worker';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

const SATURATED = 'PostgreSQL operation queue is saturated';

async function waitFor(predicate: () => boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate() && Date.now() < deadline) {
    await Bun.sleep(15);
  }
}

async function startOutcomeRig(
  queue: string,
  onOutcome: (cmd: string, payload: Record<string, unknown>) => ProxyAction,
  jobOpts: { backoff?: number; maxAttempts?: number } = {}
) {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
  const job = await qm.push(queue, {
    data: { name: 'soak-job' },
    maxAttempts: jobOpts.maxAttempts ?? 5,
    backoff: jobOpts.backoff ?? 200,
  });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd, payload) => {
      if (cmd === 'FAIL' || cmd === 'MoveToDelayed') {
        return onOutcome(cmd, payload);
      }
      return 'forward';
    },
  });
  return {
    qm,
    job,
    port: proxy.port,
    close() {
      proxy.stop();
      server.stop();
      qm.shutdown();
    },
  };
}

function workerOpts(port: number) {
  return {
    embedded: false as const,
    connection: { host: '127.0.0.1', port, poolSize: 1, pingInterval: 0 },
    concurrency: 1,
    useLocks: true,
    heartbeatInterval: 0,
  };
}

describe('Worker outcome transient retry (FAIL and MoveToDelayed)', () => {
  test('retries transient FAIL rejections so UnrecoverableError settles without re-execution', async () => {
    const failCmds: Record<string, unknown>[] = [];
    const rig = await startOutcomeRig('outcome-unrec', (cmd, payload) => {
      if (cmd !== 'FAIL') return 'forward';
      failCmds.push(payload);
      return failCmds.length <= 2 ? { reply: { ok: false, error: SATURATED } } : 'forward';
    });

    let processorRuns = 0;
    const failedEvents: Array<{ id: string; message: string }> = [];
    const workerErrors: string[] = [];
    const worker = new Worker(
      'outcome-unrec',
      async () => {
        processorRuns++;
        throw new UnrecoverableError('intentional-unrecoverable');
      },
      workerOpts(rig.port)
    );
    worker.on('failed', (job, err) => failedEvents.push({ id: job.id, message: err.message }));
    worker.on('error', (err) => workerErrors.push(err.message));

    try {
      await waitFor(() => failedEvents.length > 0 || workerErrors.length > 0);
      expect(processorRuns).toBe(1);
      expect(failCmds.length).toBe(3);
      const token = failCmds[0].token;
      expect(typeof token).toBe('string');
      expect(failCmds.every((c) => c.unrecoverable === true && c.token === token)).toBe(true);
      expect(failedEvents).toEqual([
        { id: String(rig.job.id), message: 'intentional-unrecoverable' },
      ]);
      expect(workerErrors).toEqual([]);
      expect(await rig.qm.getJobState(rig.job.id)).toBe('failed');
    } finally {
      await worker.close(true);
      rig.close();
    }
  });

  test('fails fast on permanent FAIL rejection without retrying', async () => {
    let failAttempts = 0;
    let jobIdStr = '';
    const rig = await startOutcomeRig('outcome-perm', (cmd) => {
      if (cmd !== 'FAIL') return 'forward';
      failAttempts++;
      return { reply: { ok: false, error: `Invalid or expired lock token for job ${jobIdStr}` } };
    });
    jobIdStr = String(rig.job.id);

    const workerErrors: Array<{ message: string; context?: string }> = [];
    const failedEvents: string[] = [];
    const worker = new Worker(
      'outcome-perm',
      async () => {
        throw new Error('boom');
      },
      workerOpts(rig.port)
    );
    worker.on('failed', (job) => failedEvents.push(job.id));
    worker.on('error', (err) =>
      workerErrors.push({
        message: err.message,
        context: (err as { context?: string }).context,
      })
    );

    try {
      await waitFor(() => workerErrors.length > 0);
      await Bun.sleep(250);
      expect(failAttempts).toBe(1);
      expect(failedEvents).toEqual([]);
      expect(workerErrors).toEqual([
        { message: `Invalid or expired lock token for job ${jobIdStr}`, context: 'fail' },
      ]);
    } finally {
      await worker.close(true);
      rig.close();
    }
  });

  test('checks response.ok and retries transient MoveToDelayed rejections on DelayedError', async () => {
    const moveCmds: Record<string, unknown>[] = [];
    const rig = await startOutcomeRig(
      'outcome-delay',
      (cmd, payload) => {
        if (cmd !== 'MoveToDelayed') return 'forward';
        moveCmds.push(payload);
        return moveCmds.length <= 2 ? { reply: { ok: false, error: SATURATED } } : 'forward';
      },
      { backoff: 500 }
    );

    const workerErrors: string[] = [];
    const worker = new Worker(
      'outcome-delay',
      async () => {
        throw new DelayedError('not-ready-yet');
      },
      workerOpts(rig.port)
    );
    worker.on('error', (err) => workerErrors.push(err.message));

    try {
      await waitFor(() => moveCmds.length >= 3, 4_000);
      expect(moveCmds.length).toBe(3);
      const token = moveCmds[0].token;
      expect(typeof token).toBe('string');
      expect(moveCmds.every((c) => c.token === token && c.delay === 500)).toBe(true);
      expect(workerErrors).toEqual([]);
      await waitFor(() => rig.qm.getQueueJobCounts('outcome-delay').delayed === 1, 1_000);
      expect(await rig.qm.getJobState(rig.job.id)).toBe('delayed');
    } finally {
      await worker.close(true);
      rig.close();
    }
  });

  test('worker.close(true) cancels in-flight FAIL retry sleep promptly without hanging', async () => {
    let failAttempts = 0;
    const rig = await startOutcomeRig('outcome-close', (cmd) => {
      if (cmd !== 'FAIL') return 'forward';
      failAttempts++;
      return { reply: { ok: false, error: SATURATED } };
    });

    const worker = new Worker(
      'outcome-close',
      async () => {
        throw new Error('always-saturated');
      },
      workerOpts(rig.port)
    );
    worker.on('error', () => {});

    try {
      await waitFor(() => failAttempts >= 2, 3_000);
      expect(failAttempts).toBeGreaterThanOrEqual(2);
      const startedClose = Date.now();
      await worker.close(true);
      const elapsedMs = Date.now() - startedClose;
      const attemptsAtClose = failAttempts;
      await Bun.sleep(250);
      expect(elapsedMs).toBeLessThan(1_000);
      expect(failAttempts).toBe(attemptsAtClose);
    } finally {
      await worker.close(true);
      rig.close();
    }
  });
});
