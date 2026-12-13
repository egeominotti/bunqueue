/** Workerd certification route: Queue dependency queries and manual moveJobTo* transitions. */

import { FlowProducer, Queue, TcpConnectionPool } from 'bunqueue-client';
import { ackWireJob, ensure, pullWireJob, queueOpts, tcpConn, uniq } from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

export async function certQueueMoves(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-queue-moves');
  const flowQueue = new Queue<Record<string, unknown>>(uniq('qmv-dep'), queueOpts(env));
  const moveQueue = new Queue<{ value: number }>(uniq('qmv-ops'), queueOpts(env));
  const producer = new FlowProducer(queueOpts(env));
  const wire = new TcpConnectionPool(tcpConn(env));

  try {
    const flow = await producer.add({
      name: 'parent',
      queueName: flowQueue.name,
      data: { kind: 'parent' },
      children: [
        { name: 'child-a', queueName: flowQueue.name, data: { value: 2 } },
        { name: 'child-b', queueName: flowQueue.name, data: { value: 3 } },
      ],
    });
    ensure(flow.children?.length === 2, 'flow did not create 2 children');

    const waitingChildren = await tracker.invoke('Queue', 'getWaitingChildren', () =>
      flowQueue.getWaitingChildren(0, -1)
    );
    ensure(
      waitingChildren.some((j) => j.id === flow.job.id),
      'getWaitingChildren missed parent'
    );
    const waitingCount = await tracker.invoke('Queue', 'getWaitingChildrenCount', () =>
      flowQueue.getWaitingChildrenCount()
    );
    ensure(waitingCount >= 1, `getWaitingChildrenCount returned ${waitingCount}`);

    const deps = await tracker.invoke('Queue', 'getJobDependencies', () =>
      flowQueue.getJobDependencies(flow.job.id)
    );
    ensure(deps.unprocessed.length === 2, 'getJobDependencies missed children');
    const depCount = await tracker.invoke('Queue', 'getJobDependenciesCount', () =>
      flowQueue.getJobDependenciesCount(flow.job.id)
    );
    ensure(depCount.unprocessed === 2, 'getJobDependenciesCount mismatch');
    const legacyDeps = await tracker.invoke('Queue', 'getDependencies', () =>
      flowQueue.getDependencies(flow.job.id, 'unprocessed', 0, -1)
    );
    ensure(legacyDeps.unprocessed?.length === 2, 'getDependencies missed children');

    // Complete both children via wire PULL + ACK so parent receives child results.
    for (let i = 0; i < 2; i += 1) {
      const child = await pullWireJob(wire, flowQueue.name, 'wk-qmv-child');
      await ackWireJob(wire, child.id, child.token, { child: i + 1 });
    }
    const parentPulled = await pullWireJob(wire, flowQueue.name, 'wk-qmv-parent');
    ensure(parentPulled.id === flow.job.id, 'parent did not unblock after children completed');
    await ackWireJob(wire, parentPulled.id, parentPulled.token, { done: true });

    const childValues = await tracker.invoke('Queue', 'getChildrenValues', () =>
      flowQueue.getChildrenValues(flow.job.id)
    );
    ensure(Object.keys(childValues).length === 2, 'getChildrenValues missed children');

    // Manual moveJobTo* transitions with real lock tokens
    const jComp = await moveQueue.add('mc', { value: 1 }, { attempts: 1, durable: true });
    const pComp = await pullWireJob(wire, moveQueue.name, 'wk-mc');
    const nextAfterComp = await tracker.invoke('Queue', 'moveJobToCompleted', () =>
      moveQueue.moveJobToCompleted(jComp.id, { ok: true }, pComp.token)
    );
    ensure(nextAfterComp === null, 'moveJobToCompleted unexpected next job');
    ensure((await moveQueue.getJobState(jComp.id)) === 'completed', 'moveJobToCompleted failed');

    const jFail = await moveQueue.add('mf', { value: 2 }, { attempts: 1, durable: true });
    const pFail = await pullWireJob(wire, moveQueue.name, 'wk-mf');
    await tracker.invoke('Queue', 'moveJobToFailed', () =>
      moveQueue.moveJobToFailed(jFail.id, new Error('manual fail'), pFail.token)
    );
    ensure((await moveQueue.getJobState(jFail.id)) === 'failed', 'moveJobToFailed failed');

    const jWait = await moveQueue.add('mw', { value: 3 }, { attempts: 1, durable: true });
    const pWait = await pullWireJob(wire, moveQueue.name, 'wk-mw');
    const movedWait = await tracker.invoke('Queue', 'moveJobToWait', () =>
      moveQueue.moveJobToWait(jWait.id, pWait.token)
    );
    ensure(movedWait && (await moveQueue.getJobState(jWait.id)) === 'waiting', 'moveJobToWait');
    await moveQueue.removeAsync(jWait.id);

    const jDel = await moveQueue.add('md', { value: 4 }, { attempts: 1, durable: true });
    const pDel = await pullWireJob(wire, moveQueue.name, 'wk-md');
    await tracker.invoke('Queue', 'moveJobToDelayed', () =>
      moveQueue.moveJobToDelayed(jDel.id, Date.now() + 60_000, pDel.token)
    );
    ensure((await moveQueue.getJobState(jDel.id)) === 'delayed', 'moveJobToDelayed failed');

    const jPark = await moveQueue.add('mwc', { value: 5 }, { attempts: 1, durable: true });
    const pPark = await pullWireJob(wire, moveQueue.name, 'wk-mwc');
    const parked = await tracker.invoke('Queue', 'moveJobToWaitingChildren', () =>
      moveQueue.moveJobToWaitingChildren(jPark.id, pPark.token)
    );
    ensure(parked, 'moveJobToWaitingChildren returned false');
    ensure((await moveQueue.getJobState(jPark.id)) === 'waiting-children', 'not waiting-children');

    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await flowQueue.obliterateAsync().catch(() => {});
    await moveQueue.obliterateAsync().catch(() => {});
    await producer.close().catch(() => {});
    await flowQueue.disconnect().catch(() => {});
    await moveQueue.disconnect().catch(() => {});
    wire.close();
  }
}
