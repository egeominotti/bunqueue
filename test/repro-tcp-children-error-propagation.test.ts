/**
 * Regression test for silent TCP error swallowing on child/flow job methods.
 *
 * Uncovered during the 3-VM Proxmox soak campaign when pg-broker-3 returned
 * `{ ok: false, error: 'PostgreSQL operation queue is saturated' }` to
 * `GetChildrenValues` and `Worker` silently returned `{}` instead of throwing.
 */
import { describe, expect, test } from 'bun:test';
import { Queue } from '../src/client/queue';
import { Worker } from '../src/client/worker';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { QueueManager } from '../src/application/queueManager';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const SATURATED = 'PostgreSQL operation queue is saturated';

describe('TCP client flow/child query & mutation error propagation', () => {
  test('Worker job child methods throw on broker error and honor removed=false', async () => {
    let removeDependencyMode: 'error' | 'false' = 'error';
    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => {
        switch (cmd) {
          case 'GetChildrenValues':
          case 'GetFailedChildrenValues':
          case 'GetIgnoredChildrenFailures':
          case 'RemoveUnprocessedChildren':
            return { reply: { ok: false, error: SATURATED } };
          case 'RemoveChildDependency':
            return removeDependencyMode === 'error'
              ? { reply: { ok: false, error: SATURATED } }
              : { reply: { ok: true, removed: false } };
          default:
            return 'forward';
        }
      },
    });

    const outcomes: Record<string, string | boolean> = {};
    let resolveDone!: () => void;
    const done = new Promise<void>((r) => {
      resolveDone = r;
    });

    await qm.push('err-prop', { data: { name: 'parent', ok: true } });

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
        connection: { host: '127.0.0.1', port: proxy.port, autoReconnect: false },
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
      proxy.stop();
      server.stop();
      qm.shutdown();
    }
  });

  test('Queue.getChildrenValues and Queue.add/getJob/getJobsAsync proxies throw on broker error', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => {
        switch (cmd) {
          case 'GetChildrenValues':
          case 'GetFailedChildrenValues':
          case 'GetIgnoredChildrenFailures':
          case 'RemoveChildDependency':
          case 'RemoveUnprocessedChildren':
            return { reply: { ok: false, error: SATURATED } };
          default:
            return 'forward';
        }
      },
    });

    const queue = new Queue('proxy-err', {
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, autoReconnect: false },
    });

    try {
      const addedProxy = await queue.add('parent', { ok: true }, { durable: true });
      await expect(queue.getChildrenValues(addedProxy.id)).rejects.toThrow(SATURATED);

      await expect(addedProxy.getChildrenValues()).rejects.toThrow(SATURATED);
      await expect(addedProxy.getFailedChildrenValues()).rejects.toThrow(SATURATED);
      await expect(addedProxy.getIgnoredChildrenFailures()).rejects.toThrow(SATURATED);
      await expect(addedProxy.removeChildDependency()).rejects.toThrow(SATURATED);
      await expect(addedProxy.removeUnprocessedChildren()).rejects.toThrow(SATURATED);

      const fetchedProxy = await queue.getJob(addedProxy.id);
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
      proxy.stop();
      server.stop();
      qm.shutdown();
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
