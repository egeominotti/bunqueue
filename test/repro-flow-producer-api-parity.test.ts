import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { FlowProducer, Queue, shutdownManager } from '../src/client';
import { closeAllSharedPools } from '../src/client/tcpPool';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

interface BrokerFixture {
  qm: QueueManager;
  server: TcpServer;
  proxy: RealTcpFaultProxy;
  close(): void;
}

const fixtures: BrokerFixture[] = [];

function startBrokerFixture(
  onRequest?: (cmd: string, payload: Record<string, unknown>) => ProxyAction
): BrokerFixture {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: onRequest ? (cmd, payload) => onRequest(cmd, payload) : undefined,
  });
  const fixture: BrokerFixture = {
    qm,
    server,
    proxy,
    close() {
      proxy.stop();
      server.stop();
      qm.shutdown();
    },
  };
  fixtures.push(fixture);
  return fixture;
}

afterEach(() => {
  while (fixtures.length > 0) {
    fixtures.pop()!.close();
  }
  shutdownManager();
  closeAllSharedPools();
});

describe('FlowProducer API parity', () => {
  test('returned jobs expose the committed metadata snapshot', async () => {
    const queueName = 'repro-flow-metadata';
    const queue = new Queue(queueName, { embedded: true });
    const producer = new FlowProducer({ embedded: true });
    queue.obliterate();

    try {
      const node = await producer.add({
        name: 'parent',
        queueName,
        data: { value: 1 },
        opts: {
          priority: 7,
          delay: 4_321,
          attempts: 5,
          jobId: 'flow-metadata-parent',
        },
      });
      const fetched = await queue.getJob(node.job.id);

      expect(fetched).not.toBeNull();
      expect(node.job.priority).toBe(fetched!.priority);
      expect(node.job.delay).toBe(fetched!.delay);
      expect(node.job.timestamp).toBe(fetched!.timestamp);
      expect(node.job.opts).toEqual(fetched!.opts);
      expect<unknown>(node.job.toJSON()).toEqual(fetched!.toJSON());

      const tree = await producer.add({
        name: 'tree-parent',
        queueName,
        data: { public: 'parent' },
        children: [
          {
            name: 'tree-child',
            queueName,
            data: { public: 'child' },
          },
        ],
      });
      expect(tree.children![0].job.toJSON().data).toEqual({ public: 'child' });
      expect(tree.children![0].job.asJSON().data).toBe('{"public":"child"}');
    } finally {
      await producer.close();
      await queue.close();
    }
  });

  test('TCP add sends one atomic flow command and no parent back-patch', async () => {
    const { qm, proxy } = startBrokerFixture();
    const producer = new FlowProducer({
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });

    try {
      const tree = await producer.add({
        name: 'parent',
        queueName: 'tcp-flow-parent',
        data: {},
        children: [{ name: 'child', queueName: 'tcp-flow-child', data: {} }],
      });
      expect(proxy.commands.map((command) => command.cmd)).toEqual(['PUSHF']);
      expect(qm.getStats().waiting).toBe(1);
      expect(tree.children).toHaveLength(1);
    } finally {
      await producer.close();
    }
  });

  test('TCP job methods surface broker errors instead of reporting success', async () => {
    const { proxy } = startBrokerFixture((cmd) =>
      cmd === 'PUSHF' ? 'forward' : { reply: { ok: false, error: `rejected ${cmd}` } }
    );
    const producer = new FlowProducer({
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });

    try {
      await expect(producer.waitUntilReady()).rejects.toThrow('rejected Ping');
      const node = await producer.add({
        name: 'parent',
        queueName: 'tcp-flow-errors',
        data: {},
      });
      await expect(node.job.updateData({ changed: true })).rejects.toThrow('rejected Update');
      await expect(node.job.remove()).rejects.toThrow('rejected Cancel');
      await expect(node.job.extendLock('token', 1_000)).rejects.toThrow('rejected ExtendLock');
    } finally {
      await producer.close();
    }
  });

  test('TCP object progress uses the numeric wire field and serialized message', async () => {
    const { qm, proxy } = startBrokerFixture();
    const producer = new FlowProducer({
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });

    try {
      const node = await producer.add({
        name: 'parent',
        queueName: 'tcp-flow-progress',
        data: {},
      });
      await qm.pull('tcp-flow-progress');
      await node.job.updateProgress({ phase: 'indexing', completed: 4 });
      expect(proxy.commands.at(-1)?.payload).toMatchObject({
        cmd: 'Progress',
        id: node.job.id,
        progress: 0,
        message: '{"phase":"indexing","completed":4}',
      });
    } finally {
      await producer.close();
    }
  });
});
