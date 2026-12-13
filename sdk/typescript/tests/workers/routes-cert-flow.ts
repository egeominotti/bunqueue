/** Workerd certification route: all 12 FlowProducer methods over TCP. */

import { FlowProducer, Queue, TcpConnectionPool } from 'bunqueue-client';
import { ackWireJob, ensure, pullWireJob, queueOpts, tcpConn, uniq } from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

export async function certFlow(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-flow');
  const queue = new Queue<Record<string, unknown>>(uniq('flw'), queueOpts(env));
  const resultQueue = new Queue<{ result: unknown }>(uniq('flw-res'), queueOpts(env));
  const producer = new FlowProducer(queueOpts(env));
  const closeProducer = new FlowProducer(queueOpts(env));
  const discProducer = new FlowProducer(queueOpts(env));
  const wire = new TcpConnectionPool(tcpConn(env));

  try {
    await tracker.invoke('FlowProducer', 'waitUntilReady', () => producer.waitUntilReady());
    const health = tracker.call('FlowProducer', 'getHealth', () => producer.getHealth());
    ensure(health !== null, 'FlowProducer.getHealth returned null over TCP');

    const root = await tracker.invoke('FlowProducer', 'add', () =>
      producer.add({
        name: 'parent',
        queueName: queue.name,
        data: { kind: 'parent' },
        children: [
          { name: 'child-a', queueName: queue.name, data: { kind: 'child', value: 1 } },
          { name: 'child-b', queueName: queue.name, data: { kind: 'child', value: 2 } },
        ],
      })
    );
    ensure(root.children?.length === 2, 'FlowProducer.add missing children');

    const tree = await tracker.invoke('FlowProducer', 'getFlow', () =>
      producer.getFlow({ id: root.job.id, queueName: queue.name, depth: 3, maxChildren: 10 })
    );
    ensure(tree?.job.id === root.job.id && tree.children?.length === 2, 'getFlow mismatch');

    const bulk = await tracker.invoke('FlowProducer', 'addBulk', () =>
      producer.addBulk([
        { name: 'bulk-a', queueName: queue.name, data: { value: 'a' } },
        { name: 'bulk-b', queueName: queue.name, data: { value: 'b' } },
      ])
    );
    ensure(bulk.length === 2, 'FlowProducer.addBulk mismatch');

    const chain = await tracker.invoke('FlowProducer', 'addChain', () =>
      producer.addChain([
        { name: 'chain-a', queueName: queue.name, data: { order: 1 } },
        { name: 'chain-b', queueName: queue.name, data: { order: 2 } },
        { name: 'chain-c', queueName: queue.name, data: { order: 3 } },
      ])
    );
    ensure(chain.jobIds.length === 3, 'FlowProducer.addChain mismatch');

    const converge = await tracker.invoke('FlowProducer', 'addBulkThen', () =>
      producer.addBulkThen(
        [
          { name: 'parallel-a', queueName: queue.name, data: { value: 1 } },
          { name: 'parallel-b', queueName: queue.name, data: { value: 2 } },
        ],
        { name: 'final', queueName: queue.name, data: { value: 3 } }
      )
    );
    ensure(
      converge.parallelIds.length === 2 && converge.finalId.length > 0,
      'FlowProducer.addBulkThen mismatch'
    );

    const legacyTree = await tracker.invoke('FlowProducer', 'addTree', () =>
      producer.addTree({
        name: 'tree-root',
        queueName: queue.name,
        data: { value: 0 },
        children: [{ name: 'tree-child', queueName: queue.name, data: { value: 1 } }],
      })
    );
    ensure(legacyTree.jobIds.length === 2, 'FlowProducer.addTree mismatch');

    // Complete jobs with falsy + truthy results via wire PULL/ACK for getParentResult(s)
    const resultValues = [42, 0, false, '', null] as const;
    const resultJobs = await Promise.all(
      resultValues.map((result, idx) =>
        resultQueue.add(`res-${idx}`, { result }, { durable: true })
      )
    );
    const byId = new Map(resultJobs.map((j, idx) => [j.id, resultValues[idx]]));
    for (let i = 0; i < resultJobs.length; i += 1) {
      const pulled = await pullWireJob(wire, resultQueue.name, 'wk-flw-res');
      await ackWireJob(wire, pulled.id, pulled.token, byId.get(pulled.id));
    }

    const one = await tracker.invoke('FlowProducer', 'getParentResult', async () =>
      producer.getParentResult<number>(resultJobs[0].id)
    );
    ensure(one === 42, `getParentResult returned ${String(one)}`);

    const many = await tracker.invoke('FlowProducer', 'getParentResults', async () =>
      producer.getParentResults<unknown>([
        ...resultJobs.map((j) => j.id),
        'missing-workerd-result-id',
      ])
    );
    ensure(
      resultJobs.every((j, idx) => many.get(j.id) === resultValues[idx]) &&
        !many.has('missing-workerd-result-id'),
      `getParentResults mismatch: ${JSON.stringify([...many.entries()])}`
    );

    await tracker.invoke('FlowProducer', 'close', () => closeProducer.close());
    await tracker.invoke('FlowProducer', 'disconnect', () => discProducer.disconnect());
    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await resultQueue.obliterateAsync().catch(() => {});
    await producer.close().catch(() => {});
    await closeProducer.close().catch(() => {});
    await discProducer.disconnect().catch(() => {});
    await queue.disconnect().catch(() => {});
    await resultQueue.disconnect().catch(() => {});
    wire.close();
  }
}
