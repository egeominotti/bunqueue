/**
 * Regression test for silent TCP error swallowing on child/flow job methods.
 *
 * Uncovered during the 3-VM Proxmox soak campaign when pg-broker-3 returned
 * `{ ok: false, error: 'PostgreSQL operation queue is saturated' }` to
 * `GetChildrenValues` and `Worker` silently returned `{}` instead of throwing.
 */
import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
import { Queue } from '../src/client/queue';
import { Worker } from '../src/client/worker';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { QueueManager } from '../src/application/queueManager';

interface ScriptedBroker {
  port: number;
  close(): Promise<void>;
}

async function startScriptedBroker(
  respond: (cmd: Record<string, unknown>) => Record<string, unknown> | null
): Promise<ScriptedBroker> {
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    const parser = new FrameParser();
    socket.on('data', (chunk: Buffer) => {
      for (const frame of parser.addData(chunk)) {
        const cmd = decodeMessagePack<Record<string, unknown>>(frame);
        const reply = respond(cmd);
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

const SATURATED = 'PostgreSQL operation queue is saturated';

describe('TCP client flow/child query & mutation error propagation', () => {
  test('Worker job child methods throw on broker error and honor removed=false', async () => {
    let delivered = false;
    let removeDependencyMode: 'error' | 'false' = 'error';
    const broker = await startScriptedBroker((cmd) => {
      switch (cmd.cmd) {
        case 'Hello':
          return { ok: true, protocolVersion: 2 };
        case 'RegisterWorker':
          return { ok: true, workerId: 'w-1' };
        case 'PULL':
        case 'PULLB': {
          if (delivered) return { ok: true, jobs: [], job: null };
          delivered = true;
          const job = {
            id: 'parent-1',
            queue: 'err-prop',
            data: { name: 'parent', ok: true },
            priority: 0,
            createdAt: Date.now(),
            runAt: Date.now(),
            attempts: 0,
            maxAttempts: 3,
          };
          return cmd.cmd === 'PULLB'
            ? { ok: true, jobs: [job], tokens: ['tok-1'] }
            : { ok: true, job, token: 'tok-1' };
        }
        case 'GetChildrenValues':
        case 'GetFailedChildrenValues':
        case 'GetIgnoredChildrenFailures':
        case 'RemoveUnprocessedChildren':
          return { ok: false, error: SATURATED };
        case 'RemoveChildDependency':
          return removeDependencyMode === 'error'
            ? { ok: false, error: SATURATED }
            : { ok: true, removed: false };
        case 'ACK':
        case 'ACKB':
        case 'FAIL':
        case 'UnregisterWorker':
        case 'Ping':
          return { ok: true };
        default:
          return { ok: true };
      }
    });

    const outcomes: Record<string, string | boolean> = {};
    let resolveDone!: () => void;
    const done = new Promise<void>((r) => {
      resolveDone = r;
    });

    const worker = new Worker(
      'err-prop',
      async (job) => {
        const capture = async (key: string, fn: () => Promise<unknown>) => {
          try {
            const val = await fn();
            outcomes[key] = `resolved:${JSON.stringify(val)}`;
          } catch (err) {
            outcomes[key] = `threw:${err instanceof Error ? err.message : String(err)}`;
          }
        };
        await capture('getChildrenValues', () => job.getChildrenValues());
        await capture('getFailedChildrenValues', () => job.getFailedChildrenValues());
        await capture('getIgnoredChildrenFailures', () => job.getIgnoredChildrenFailures());
        await capture('removeChildDependencyError', () => job.removeChildDependency());
        removeDependencyMode = 'false';
        await capture('removeChildDependencyFalse', () => job.removeChildDependency());
        await capture('removeUnprocessedChildren', () => job.removeUnprocessedChildren());
        resolveDone();
        return { checked: true };
      },
      {
        embedded: false,
        connection: { host: '127.0.0.1', port: broker.port, autoReconnect: false },
        concurrency: 1,
        pollTimeout: 100,
      }
    );

    try {
      await Promise.race([
        done,
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error('worker timed out')), 5_000)
        ),
      ]);
      expect(outcomes.getChildrenValues).toBe(`threw:${SATURATED}`);
      expect(outcomes.getFailedChildrenValues).toBe(`threw:${SATURATED}`);
      expect(outcomes.getIgnoredChildrenFailures).toBe(`threw:${SATURATED}`);
      expect(outcomes.removeChildDependencyError).toBe(`threw:${SATURATED}`);
      expect(outcomes.removeChildDependencyFalse).toBe('resolved:false');
      expect(outcomes.removeUnprocessedChildren).toBe(`threw:${SATURATED}`);
    } finally {
      await worker.close();
      await broker.close();
    }
  });

  test('Queue.getChildrenValues and Queue.add/getJob/getJobsAsync proxies throw on broker error', async () => {
    const sampleJob = {
      id: 'job-proxy-1',
      queue: 'proxy-err',
      data: { name: 'parent' },
      priority: 0,
      createdAt: Date.now(),
      runAt: Date.now(),
      attempts: 0,
      maxAttempts: 3,
      state: 'waiting',
      timeline: [],
    };
    const broker = await startScriptedBroker((cmd) => {
      switch (cmd.cmd) {
        case 'Hello':
          return { ok: true, protocolVersion: 2 };
        case 'PUSH':
          return { ok: true, id: 'job-proxy-1' };
        case 'PUSHB':
          return { ok: true, ids: ['job-proxy-1'] };
        case 'GetJob':
          return { ok: true, job: sampleJob };
        case 'GetJobs':
          return { ok: true, jobs: [sampleJob] };
        case 'GetChildrenValues':
        case 'GetFailedChildrenValues':
        case 'GetIgnoredChildrenFailures':
        case 'RemoveChildDependency':
        case 'RemoveUnprocessedChildren':
          return { ok: false, error: SATURATED };
        default:
          return { ok: true };
      }
    });

    const queue = new Queue('proxy-err', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, poolSize: 1, autoReconnect: false },
    });

    try {
      await expect(queue.getChildrenValues('job-proxy-1')).rejects.toThrow(SATURATED);

      const addedProxy = await queue.add('parent', { ok: true }, { durable: true });
      await expect(addedProxy.getChildrenValues()).rejects.toThrow(SATURATED);
      await expect(addedProxy.getFailedChildrenValues()).rejects.toThrow(SATURATED);
      await expect(addedProxy.getIgnoredChildrenFailures()).rejects.toThrow(SATURATED);
      await expect(addedProxy.removeChildDependency()).rejects.toThrow(SATURATED);
      await expect(addedProxy.removeUnprocessedChildren()).rejects.toThrow(SATURATED);

      const fetchedProxy = await queue.getJob('job-proxy-1');
      expect(fetchedProxy).not.toBeNull();
      await expect(fetchedProxy!.getChildrenValues()).rejects.toThrow(SATURATED);
      await expect(fetchedProxy!.getFailedChildrenValues()).rejects.toThrow(SATURATED);
      await expect(fetchedProxy!.getIgnoredChildrenFailures()).rejects.toThrow(SATURATED);
      await expect(fetchedProxy!.removeChildDependency()).rejects.toThrow(SATURATED);
      await expect(fetchedProxy!.removeUnprocessedChildren()).rejects.toThrow(SATURATED);

      const [simpleProxy] = await queue.getJobsAsync({ state: 'waiting' });
      expect(simpleProxy).toBeDefined();
      await expect(simpleProxy.getChildrenValues()).rejects.toThrow(SATURATED);
      await expect(simpleProxy.getFailedChildrenValues()).rejects.toThrow(SATURATED);
      await expect(simpleProxy.getIgnoredChildrenFailures()).rejects.toThrow(SATURATED);
      await expect(simpleProxy.removeChildDependency()).rejects.toThrow(SATURATED);
      await expect(simpleProxy.removeUnprocessedChildren()).rejects.toThrow(SATURATED);
    } finally {
      queue.close();
      await broker.close();
    }
  });

  test('real TCP broker: removeChildDependency on standalone job rejects like embedded mode', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const queue = new Queue('real-tcp-dep-err', {
      embedded: false,
      connection: {
        host: '127.0.0.1',
        port: server.server.port,
        poolSize: 1,
        autoReconnect: false,
      },
    });

    try {
      const added = await queue.add('standalone', { v: 1 });
      await expect(added.removeChildDependency()).rejects.toThrow(/no parent/i);
      const fetched = await queue.getJob(added.id);
      expect(fetched).not.toBeNull();
      await expect(fetched!.removeChildDependency()).rejects.toThrow(/no parent/i);
      // Missing job still resolves to {} because the broker returns { ok: true, data: { values: {} } }.
      expect(await queue.getChildrenValues('missing-parent-id')).toEqual({});
    } finally {
      queue.close();
      server.stop();
      qm.shutdown();
    }
  });
});
