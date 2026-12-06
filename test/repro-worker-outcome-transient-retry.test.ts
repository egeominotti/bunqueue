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
import { createServer, type Socket } from 'node:net';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
import { DelayedError, UnrecoverableError } from '../src/client/errors';
import { Worker } from '../src/client/worker';

const SATURATED = 'PostgreSQL operation queue is saturated';

interface ScriptedBroker {
  port: number;
  close(): Promise<void>;
}

async function startScriptedBroker(
  respond: (cmd: Record<string, unknown>, socket: Socket) => Record<string, unknown> | null
): Promise<ScriptedBroker> {
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    const parser = new FrameParser();
    socket.on('data', (chunk: Buffer) => {
      for (const frame of parser.addData(chunk)) {
        const cmd = decodeMessagePack<Record<string, unknown>>(frame);
        const reply = respond(cmd, socket);
        if (reply && !socket.destroyed) {
          socket.write(FrameParser.frame(encodeMessagePack({ ...reply, reqId: cmd.reqId })));
        }
      }
    });
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  const port = typeof address === 'object' && address ? address.port : 0;
  return {
    port,
    async close() {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function makeWireJob(id: string, queue: string, overrides: Record<string, unknown> = {}) {
  const now = Date.now();
  return {
    id,
    queue,
    data: { name: 'soak-job', id },
    priority: 0,
    createdAt: now,
    runAt: now,
    attempts: 0,
    maxAttempts: 5,
    backoff: 200,
    ...overrides,
  };
}

async function waitFor(predicate: () => boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate() && Date.now() < deadline) {
    await Bun.sleep(15);
  }
}

async function startSingleJobBroker(
  spec: { id: string; queue: string; token: string; workerId: string; backoff?: number },
  onOutcome: (cmd: Record<string, unknown>) => Record<string, unknown> | null
): Promise<ScriptedBroker> {
  let delivered = false;
  return startScriptedBroker((cmd) => {
    switch (cmd.cmd) {
      case 'Hello':
        return { ok: true, protocolVersion: 2 };
      case 'RegisterWorker':
        return { ok: true, workerId: spec.workerId };
      case 'PULL':
      case 'PULLB': {
        if (delivered) return { ok: true, jobs: [], job: null };
        delivered = true;
        const job = makeWireJob(
          spec.id,
          spec.queue,
          spec.backoff !== undefined ? { backoff: spec.backoff } : {}
        );
        return cmd.cmd === 'PULLB'
          ? { ok: true, jobs: [job], tokens: [spec.token] }
          : { ok: true, job, token: spec.token };
      }
      case 'FAIL':
      case 'MoveToDelayed':
        return onOutcome(cmd);
      default:
        return { ok: true };
    }
  });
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
    const broker = await startSingleJobBroker(
      { id: 'job-unrec-1', queue: 'outcome-unrec', token: 'tok-unrec', workerId: 'w-unrec' },
      (cmd) => {
        failCmds.push(cmd);
        return failCmds.length <= 2 ? { ok: false, error: SATURATED } : { ok: true };
      }
    );

    let processorRuns = 0;
    const failedEvents: Array<{ id: string; message: string }> = [];
    const workerErrors: string[] = [];
    const worker = new Worker(
      'outcome-unrec',
      async () => {
        processorRuns++;
        throw new UnrecoverableError('intentional-unrecoverable');
      },
      workerOpts(broker.port)
    );
    worker.on('failed', (job, err) => failedEvents.push({ id: job.id, message: err.message }));
    worker.on('error', (err) => workerErrors.push(err.message));

    try {
      await waitFor(() => failedEvents.length > 0 || workerErrors.length > 0);
      expect(processorRuns).toBe(1);
      expect(failCmds.length).toBe(3);
      expect(failCmds.every((c) => c.unrecoverable === true && c.token === 'tok-unrec')).toBe(true);
      expect(failedEvents).toEqual([{ id: 'job-unrec-1', message: 'intentional-unrecoverable' }]);
      expect(workerErrors).toEqual([]);
    } finally {
      await worker.close(true);
      await broker.close();
    }
  });

  test('fails fast on permanent FAIL rejection without retrying', async () => {
    let failAttempts = 0;
    const broker = await startSingleJobBroker(
      { id: 'job-perm-1', queue: 'outcome-perm', token: 'tok-perm', workerId: 'w-perm' },
      () => {
        failAttempts++;
        return { ok: false, error: 'Invalid or expired lock token for job job-perm-1' };
      }
    );

    const workerErrors: Array<{ message: string; context?: string }> = [];
    const failedEvents: string[] = [];
    const worker = new Worker(
      'outcome-perm',
      async () => {
        throw new Error('boom');
      },
      workerOpts(broker.port)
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
        { message: 'Invalid or expired lock token for job job-perm-1', context: 'fail' },
      ]);
    } finally {
      await worker.close(true);
      await broker.close();
    }
  });

  test('checks response.ok and retries transient MoveToDelayed rejections on DelayedError', async () => {
    const moveCmds: Record<string, unknown>[] = [];
    const broker = await startSingleJobBroker(
      {
        id: 'job-delay-1',
        queue: 'outcome-delay',
        token: 'tok-delay',
        workerId: 'w-delay',
        backoff: 500,
      },
      (cmd) => {
        moveCmds.push(cmd);
        return moveCmds.length <= 2 ? { ok: false, error: SATURATED } : { ok: true };
      }
    );

    const workerErrors: string[] = [];
    const worker = new Worker(
      'outcome-delay',
      async () => {
        throw new DelayedError('not-ready-yet');
      },
      workerOpts(broker.port)
    );
    worker.on('error', (err) => workerErrors.push(err.message));

    try {
      await waitFor(() => moveCmds.length >= 3, 4_000);
      expect(moveCmds.length).toBe(3);
      expect(moveCmds.every((c) => c.token === 'tok-delay' && c.delay === 500)).toBe(true);
      expect(workerErrors).toEqual([]);
    } finally {
      await worker.close(true);
      await broker.close();
    }
  });

  test('worker.close(true) cancels in-flight FAIL retry sleep promptly without hanging', async () => {
    let failAttempts = 0;
    const broker = await startSingleJobBroker(
      { id: 'job-close-1', queue: 'outcome-close', token: 'tok-close', workerId: 'w-close' },
      () => {
        failAttempts++;
        return { ok: false, error: SATURATED };
      }
    );

    const worker = new Worker(
      'outcome-close',
      async () => {
        throw new Error('always-saturated');
      },
      workerOpts(broker.port)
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
      await broker.close();
    }
  });
});
