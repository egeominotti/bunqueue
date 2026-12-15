/** Workerd certification route: AsyncFifoQueue, LockManager, and full TCP Relay. */

import { EventEmitter } from 'node:events';
import {
  AsyncFifoQueue,
  LockManager,
  Queue,
  Relay,
  RelayError,
  RelayErrorCode,
  TcpConnectionPool,
  type LockManagerWorkerContext,
  type RelayLagInfo,
  type RelayMessage,
} from 'bunqueue-client';
import {
  ackWireJob,
  ensure,
  ensureEqual,
  eventually,
  pullWireJob,
  queueOpts,
  sleep,
  tcpConn,
  uniq,
} from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

function createDeferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

export async function certV6Relay(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-v6-relay');
  const queue = new Queue<{ idx: number }>(uniq('v6-lm'), queueOpts(env));
  const wire = new TcpConnectionPool(tcpConn(env));
  const ns = uniq('wk-relay');
  const conn = tcpConn(env);

  const nodeA = new Relay({
    embedded: false,
    connection: conn,
    namespace: ns,
    nodeId: 'wk-node-a',
    name: 'wk-alpha',
    leaseDuration: 10_000,
    heartbeatInterval: 2_000,
    sweepInterval: 60_000,
  });
  const nodeB = new Relay({
    embedded: false,
    connection: conn,
    namespace: ns,
    nodeId: 'wk-node-b',
    name: 'wk-beta',
    leaseDuration: 10_000,
    heartbeatInterval: 2_000,
    sweepInterval: 60_000,
    inboxMaxLength: 2,
    lagThreshold: 1,
  });
  const nodeC = new Relay({
    embedded: false,
    connection: conn,
    namespace: ns,
    nodeId: 'wk-node-c',
    name: 'wk-gamma',
    leaseDuration: 10_000,
    heartbeatInterval: 2_000,
    sweepInterval: 60_000,
  });

  let pulled1: { id: string; token: string } | null = null;
  let pulled2: { id: string; token: string } | null = null;
  let lockManager: LockManager | null = null;

  try {
    // 1. AsyncFifoQueue (all 6 methods)
    const fifo = new AsyncFifoQueue<string>();
    const d1 = createDeferred<string>();
    const d2 = createDeferred<string>();
    tracker.call('AsyncFifoQueue', 'add', () => fifo.add(d1.promise));
    fifo.add(d2.promise);
    ensure(tracker.call('AsyncFifoQueue', 'numPending', () => fifo.numPending()) === 2, 'pending');
    ensure(tracker.call('AsyncFifoQueue', 'numQueued', () => fifo.numQueued()) === 0, 'queued');
    ensure(tracker.call('AsyncFifoQueue', 'numTotal', () => fifo.numTotal()) === 2, 'total');
    d2.resolve('second');
    d1.resolve('first');
    await tracker.invoke('AsyncFifoQueue', 'waitAll', () => fifo.waitAll());
    const out1 = await tracker.invoke('AsyncFifoQueue', 'fetch', () => fifo.fetch());
    const out2 = await fifo.fetch();
    ensureEqual([out1, out2, await fifo.fetch()], ['second', 'first', undefined], 'fifo order');

    // 2. LockManager (all 9 methods) backed by real Queue + real broker lock leases
    await queue.addBulk([
      { name: 'lm1', data: { idx: 1 }, opts: { durable: true } },
      { name: 'lm2', data: { idx: 2 }, opts: { durable: true } },
    ]);
    pulled1 = await pullWireJob(wire, queue.name, 'wk-lm');
    pulled2 = await pullWireJob(wire, queue.name, 'wk-lm');

    const emitter = new EventEmitter();
    const renewedIds = new Set<string>();
    emitter.on('locksRenewed', (ev: { jobIds: string[] }) => {
      for (const id of ev.jobIds) renewedIds.add(id);
    });
    const ctx: LockManagerWorkerContext = {
      name: queue.name,
      emit: (event, ...args) => emitter.emit(event, ...args),
      extendJobLocks: async (jobIds, tokens, duration) => {
        let count = 0;
        for (let i = 0; i < jobIds.length; i += 1) {
          const ext = await queue.extendJobLock(jobIds[i], tokens[i], duration);
          if (ext > 0) count += 1;
        }
        return count;
      },
      trace: (kind, op, dest, cb) => queue.trace(kind, op, dest, cb),
    };
    lockManager = new LockManager(ctx, {
      lockDuration: 30_000,
      lockRenewTime: 25,
      workerId: 'wk-lm-id',
      workerName: 'wk-lm',
    });
    ensure(tracker.call('LockManager', 'isRunning', () => lockManager!.isRunning()) === false, 'r');
    const c1 = tracker.call('LockManager', 'trackJob', () =>
      lockManager!.trackJob(pulled1!.id, pulled1!.token, Date.now() - 50, true)
    );
    const c2 = lockManager.trackJob(pulled2.id, pulled2.token, Date.now() - 50, true);
    ensure(Boolean(c1 && c2), 'LockManager.trackJob controllers missing');
    ensure(
      tracker.call('LockManager', 'getActiveJobCount', () => lockManager!.getActiveJobCount()) ===
        2,
      'LockManager.getActiveJobCount'
    );
    const ids = tracker.call('LockManager', 'getTrackedJobIds', () =>
      lockManager!.getTrackedJobIds()
    );
    ensure(ids.includes(pulled1.id) && ids.includes(pulled2.id), 'LockManager.getTrackedJobIds');
    tracker.call('LockManager', 'start', () => lockManager!.start());
    await eventually(
      () => renewedIds.has(pulled1!.id) && renewedIds.has(pulled2!.id),
      (ok) => ok === true,
      'LockManager did not renew real broker job locks'
    );
    const isAborted = (ctrl: AbortController): boolean => ctrl.signal.aborted;
    ensure(
      tracker.call('LockManager', 'cancelJob', () => lockManager!.cancelJob(pulled1!.id, 'one')) &&
        isAborted(c1!) &&
        !isAborted(c2!),
      'LockManager.cancelJob'
    );
    tracker.call('LockManager', 'cancelAllJobs', () => lockManager!.cancelAllJobs('all'));
    ensure(isAborted(c2!), 'LockManager.cancelAllJobs');
    tracker.call('LockManager', 'untrackJob', () => lockManager!.untrackJob(pulled1!.id));
    ensure(lockManager.getActiveJobCount() === 1, 'LockManager.untrackJob');
    await tracker.invoke('LockManager', 'close', () => lockManager!.close());
    ensure(!lockManager.isRunning() && lockManager.getActiveJobCount() === 0, 'LockManager.close');

    // 3. Relay over real TCP inside workerd (all 16 methods)
    await tracker.invoke('Relay', 'waitUntilReady', () => nodeA.waitUntilReady());
    await Promise.all([nodeB.waitUntilReady(), nodeC.waitUntilReady()]);

    let badTopicErr: unknown;
    try {
      await nodeA.publish('bad..topic', { x: 1 });
    } catch (err) {
      badTopicErr = err;
    }
    ensure(
      badTopicErr instanceof RelayError && badTopicErr.code === RelayErrorCode.InvalidTopic,
      'Relay invalid topic error'
    );

    const ret = await tracker.invoke('Relay', 'publish', () =>
      nodeA.publish('cfg.theme', { mode: 'dark' }, { retain: 10_000 })
    );
    ensure(ret.mid.length > 0, 'Relay.publish mid missing');

    const wildMsgs: RelayMessage<unknown>[] = [];
    const wildSub = await tracker.invoke('Relay', 'subscribe', () =>
      nodeB.subscribe('cfg.*', (msg) => {
        wildMsgs.push(msg);
      })
    );
    const exactMsgs: RelayMessage<{ mode: string }>[] = [];
    const exactSub = await nodeB.subscribe<{ mode: string }>('cfg.theme', async (msg) => {
      if (msg.retained) {
        await nodeA.publish('cfg.theme', { mode: 'light' });
        await sleep(20);
      }
      exactMsgs.push(msg);
    });
    await eventually(
      () => exactMsgs.length >= 2 && wildMsgs.length >= 1,
      (ok) => ok === true,
      'Relay messages not delivered inside workerd'
    );
    ensure(exactMsgs[0]?.retained === true && exactMsgs[1]?.retained === false, 'retained order');

    ensureEqual(
      await tracker.invoke('Relay', 'getCounts', () => nodeA.getCounts()),
      { nodes: 3, subscriptions: 2, patterns: 2, retained: 1 },
      'Relay.getCounts'
    );
    ensure(
      (await tracker.invoke('Relay', 'getNodes', () => nodeA.getNodes(0, -1))).length === 3,
      'Relay.getNodes'
    );
    ensure(
      (
        await tracker.invoke('Relay', 'getSubscriptions', () =>
          nodeA.getSubscriptions({ nodeId: 'wk-node-b' })
        )
      ).length === 2,
      'Relay.getSubscriptions'
    );
    ensure(
      (await tracker.invoke('Relay', 'getPatterns', () => nodeA.getPatterns(0, -1))).length === 2,
      'Relay.getPatterns'
    );
    ensureEqual(
      (await tracker.invoke('Relay', 'getRetained', () => nodeA.getRetained(0, -1))).map(
        (r) => r.topic
      ),
      ['cfg.theme'],
      'Relay.getRetained'
    );
    ensure(
      (
        await tracker.invoke('Relay', 'getNodeConnections', () =>
          nodeA.getNodeConnections('wk-node-b')
        )
      ).length >= 1,
      'Relay.getNodeConnections'
    );
    ensure(
      (await tracker.invoke('Relay', 'getNamespaces', () => nodeA.getNamespaces())).includes(ns),
      'Relay.getNamespaces'
    );
    ensure(
      (await tracker.invoke('Relay', 'deleteRetained', () => nodeA.deleteRetained('cfg.theme'))) ===
        true,
      'Relay.deleteRetained'
    );

    let lagCount = 0;
    let lagOnce = 0;
    const onLag = (_info: RelayLagInfo) => {
      lagCount += 1;
    };
    tracker.call('Relay', 'on', () => nodeB.on('lag', onLag));
    tracker.call('Relay', 'once', () =>
      nodeB.once('lag', () => {
        lagOnce += 1;
      })
    );
    const slowSub = await nodeB.subscribe('burst.>', async () => {
      await sleep(30);
    });
    await Promise.all([1, 2, 3, 4].map((i) => nodeA.publish(`burst.${i}`, { i })));
    await eventually(
      () => lagCount >= 1 && lagOnce === 1,
      (ok) => ok === true,
      'Relay on/once lag listeners did not fire in workerd'
    );
    tracker.call('Relay', 'off', () => nodeB.off('lag', onLag));

    await slowSub.unsubscribe();
    await wildSub.unsubscribe();
    await exactSub.unsubscribe();
    await tracker.invoke('Relay', 'disconnect', () => nodeC.disconnect());
    await tracker.invoke('Relay', 'close', () => nodeA.close());
    await nodeB.close();

    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await lockManager?.close().catch(() => {});
    if (pulled1) await ackWireJob(wire, pulled1.id, pulled1.token).catch(() => {});
    if (pulled2) await ackWireJob(wire, pulled2.id, pulled2.token).catch(() => {});
    await nodeA.close().catch(() => {});
    await nodeB.close().catch(() => {});
    await nodeC.close().catch(() => {});
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
    wire.close();
  }
}
