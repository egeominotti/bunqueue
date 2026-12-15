import type { RelayLagInfo, RelayMessage } from '../../../src/client';
import { CoreE2eHarness, type CoreE2eMode } from '../support/harness';
import { CoverageTracker, ensure, ensureEqual, eventually, sleep } from '../support/tracker';

export async function runV6RelayContract(mode: CoreE2eMode): Promise<CoverageTracker> {
  const harness = await CoreE2eHarness.start(mode, 'v6-relay');
  const tracker = new CoverageTracker(mode, 'v6-relay-contract');
  const { Relay, RelayError, RelayErrorCode } = harness.client;
  const namespace = harness.unique('relay');
  const baseOpts =
    mode === 'embedded'
      ? { embedded: true as const, dataPath: harness.dataPath, namespace }
      : { embedded: false as const, connection: harness.connection(), namespace };

  const nodeA = new Relay({
    ...baseOpts,
    nodeId: 'e2e-node-a',
    name: 'alpha',
    leaseDuration: 10_000,
    heartbeatInterval: 2_000,
    sweepInterval: 60_000,
  });
  const nodeB = new Relay({
    ...baseOpts,
    nodeId: 'e2e-node-b',
    name: 'beta',
    leaseDuration: 10_000,
    heartbeatInterval: 2_000,
    sweepInterval: 60_000,
    inboxMaxLength: 2,
    lagThreshold: 1,
  });
  const nodeC = new Relay({
    ...baseOpts,
    nodeId: 'e2e-node-c',
    name: 'gamma',
    leaseDuration: 10_000,
    heartbeatInterval: 2_000,
    sweepInterval: 60_000,
  });
  harness.addCleanup(() => nodeA.close());
  harness.addCleanup(() => nodeB.close());
  harness.addCleanup(() => nodeC.close());

  try {
    await tracker.invoke('Relay', 'waitUntilReady', () => nodeA.waitUntilReady());
    await Promise.all([nodeB.waitUntilReady(), nodeC.waitUntilReady()]);

    let invalidErr: unknown;
    try {
      await nodeA.publish('bad..topic', { ok: false });
    } catch (err) {
      invalidErr = err;
    }
    ensure(
      invalidErr instanceof RelayError && invalidErr.code === RelayErrorCode.InvalidTopic,
      `Expected RelayError(InvalidTopic), got ${String(invalidErr)}`
    );

    const retainedPub = await tracker.invoke('Relay', 'publish', () =>
      nodeA.publish('cfg.theme', { mode: 'dark' }, { retain: 10_000 })
    );
    ensure(retainedPub.mid.length > 0 && retainedPub.nodes === 0, 'retained publish mismatch');

    const wildMsgs: RelayMessage<unknown>[] = [];
    const wildSub = await tracker.invoke('Relay', 'subscribe', () =>
      nodeB.subscribe('cfg.*', (msg) => {
        wildMsgs.push(msg);
      })
    );
    ensure(wildMsgs.length === 0, 'wildcard subscriber must not receive retained message');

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
      'Relay retained-before-live and wildcard messages were not delivered'
    );
    ensure(
      exactMsgs[0]?.retained === true &&
        exactMsgs[0].data.mode === 'dark' &&
        exactMsgs[1]?.retained === false &&
        exactMsgs[1].data.mode === 'light',
      'Relay retained-before-live ordering violated'
    );

    const counts = await tracker.invoke('Relay', 'getCounts', () => nodeA.getCounts());
    ensureEqual(
      counts,
      { nodes: 3, subscriptions: 2, patterns: 2, retained: 1 },
      'Relay.getCounts mismatch'
    );

    const nodes = await tracker.invoke('Relay', 'getNodes', () => nodeA.getNodes(0, -1));
    ensure(
      nodes.map((n) => n.id).includes('e2e-node-a') &&
        nodes.map((n) => n.id).includes('e2e-node-b'),
      'Relay.getNodes missed registered nodes'
    );

    const subs = await tracker.invoke('Relay', 'getSubscriptions', () =>
      nodeA.getSubscriptions({ nodeId: 'e2e-node-b' })
    );
    ensure(subs.length === 2, `Relay.getSubscriptions returned ${subs.length}`);

    const patterns = await tracker.invoke('Relay', 'getPatterns', () => nodeA.getPatterns(0, -1));
    ensureEqual(
      patterns,
      [
        { pattern: 'cfg.*', subscriptions: 1 },
        { pattern: 'cfg.theme', subscriptions: 1 },
      ],
      'Relay.getPatterns mismatch'
    );

    const retained = await tracker.invoke('Relay', 'getRetained', () => nodeA.getRetained(0, -1));
    ensureEqual(
      retained.map((r) => r.topic),
      ['cfg.theme'],
      'Relay.getRetained mismatch'
    );

    const conns = await tracker.invoke('Relay', 'getNodeConnections', () =>
      nodeA.getNodeConnections('e2e-node-b')
    );
    ensure(
      conns.length >= 1 && typeof conns[0]?.address === 'string' && conns[0].address.length > 0,
      'Relay.getNodeConnections returned no active connections'
    );

    const namespaces = await tracker.invoke('Relay', 'getNamespaces', () => nodeA.getNamespaces());
    ensure(namespaces.includes(namespace), 'Relay.getNamespaces missed active namespace');

    const deleted = await tracker.invoke('Relay', 'deleteRetained', () =>
      nodeA.deleteRetained('cfg.theme')
    );
    ensure(deleted === true && (await nodeA.deleteRetained('cfg.theme')) === false, 'deleteRet');

    // Exercise on / once / off with real inbox lag event
    let lagCount = 0;
    let lagOnceCount = 0;
    const onLag = (_info: RelayLagInfo): void => {
      lagCount += 1;
    };
    tracker.call('Relay', 'on', () => nodeB.on('lag', onLag));
    tracker.call('Relay', 'once', () =>
      nodeB.once('lag', () => {
        lagOnceCount += 1;
      })
    );
    const slowSub = await nodeB.subscribe<{ i: number }>('burst.>', async () => {
      await sleep(30);
    });
    await Promise.all([1, 2, 3, 4].map((i) => nodeA.publish(`burst.${i}`, { i })));
    await eventually(
      () => lagCount >= 1 && lagOnceCount === 1,
      (ok) => ok === true,
      'Relay on/once lag listeners did not fire'
    );
    tracker.call('Relay', 'off', () => nodeB.off('lag', onLag));

    await slowSub.unsubscribe();
    await wildSub.unsubscribe();
    await exactSub.unsubscribe();

    await tracker.invoke('Relay', 'disconnect', () => nodeC.disconnect());
    await tracker.invoke('Relay', 'close', () => nodeA.close());
    await nodeB.close();
  } finally {
    await harness.close();
  }

  return tracker;
}
