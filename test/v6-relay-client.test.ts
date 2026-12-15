import { afterEach, describe, expect, test } from 'bun:test';
import type { EventEmitter } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import {
  Relay,
  RelayError,
  RelayErrorCode,
  shutdownManager,
  type RelayLagInfo,
  type RelayMessage,
} from '../src/client';
import { TcpClient } from '../src/client/tcp';
import { RelayEndpointRegistry } from '../src/client/relay/dispatch';
import { EmbeddedRelayTransport } from '../src/client/relay/embeddedTransport';
import { TcpRelayStream } from '../src/client/relay/tcpStream';
import { EventType, type JobEvent } from '../src/domain/types/queue';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { getRelayNodeConnections } from '../src/infrastructure/server/tcp/relaySubscriptions';
import { eventually } from './support/postgres-event-race';

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

function makeTempDb(label: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-w2a-${label}-`));
  tempDirs.push(dir);
  return join(dir, 'bunqueue.db');
}

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop()!;
    try {
      await fn();
    } catch {
      // Best-effort test cleanup.
    }
  }
  shutdownManager();
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

async function startTcpBroker(label: string): Promise<{
  qm: QueueManager;
  server: TcpServer;
  port: number;
}> {
  const qm = new QueueManager({ dataPath: makeTempDb(label) });
  const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
  const port = server.server.port;
  cleanups.push(() => {
    server.stop();
    qm.shutdown();
  });
  return { qm, server, port };
}

describe('Relay client (Embedded mode with real SQLite WAL)', () => {
  test('supports full lifecycle, wildcards, retained-before-live, errors, admin queries, lag, sweep, and recovery', async () => {
    const dataPath = makeTempDb('embedded-relay');
    const ns = 'emb-ns';
    const nodeA = new Relay({
      embedded: true,
      dataPath,
      namespace: ns,
      nodeId: 'node-a',
      name: 'alpha',
      leaseDuration: 5_000,
      heartbeatInterval: 1_000,
      sweepInterval: 60_000,
      maxMessageSize: 64,
    });
    const nodeB = new Relay({
      embedded: true,
      dataPath,
      namespace: ns,
      nodeId: 'node-b',
      name: 'beta',
      leaseDuration: 5_000,
      heartbeatInterval: 1_000,
      sweepInterval: 60_000,
      inboxMaxLength: 3,
      lagThreshold: 2,
    });
    cleanups.push(async () => {
      await nodeA.close();
      await nodeB.close();
    });

    await Promise.all([nodeA.waitUntilReady(), nodeB.waitUntilReady()]);
    expect(nodeA.namespace).toBe(ns);
    expect(nodeA.nodeId).toBe('node-a');
    expect(nodeA.name).toBe('alpha');

    // Validation & DataTooLarge error codes
    await expect(nodeA.publish('bad..topic', { a: 1 })).rejects.toMatchObject({
      name: 'RelayError',
      code: RelayErrorCode.InvalidTopic,
    });
    await expect(nodeA.publish('bad.*', { a: 1 })).rejects.toMatchObject({
      name: 'RelayError',
      code: RelayErrorCode.InvalidTopic,
    });
    await expect(nodeA.subscribe('a.>.b', () => {})).rejects.toMatchObject({
      name: 'RelayError',
      code: RelayErrorCode.InvalidPattern,
    });
    await expect(nodeA.publish('valid.topic', 'x'.repeat(100))).rejects.toMatchObject({
      name: 'RelayError',
      code: RelayErrorCode.DataTooLarge,
    });

    // Retained message: exact-only, delivered ONCE strictly BEFORE live messages
    const retainedPub = await nodeA.publish('cfg.theme', { mode: 'dark' }, { retain: 5_000 });
    expect(retainedPub.nodes).toBe(0);
    expect(retainedPub.endpoints).toBe(0);

    const wildMsgs: RelayMessage<unknown>[] = [];
    const wildSub = await nodeB.subscribe('cfg.*', (msg) => {
      wildMsgs.push(msg);
    });
    // Wildcard MUST NOT receive retained
    expect(wildMsgs).toHaveLength(0);

    const exactMsgs: RelayMessage<{ mode: string }>[] = [];
    const exactSub = await nodeB.subscribe<{ mode: string }>('cfg.theme', async (msg) => {
      if (msg.retained) {
        // Publish live message while retained handler is still running!
        await nodeA.publish('cfg.theme', { mode: 'light' });
        await Bun.sleep(25);
      }
      exactMsgs.push(msg);
    });

    expect(await eventually(() => exactMsgs.length >= 2, 2_000)).toBe(true);
    expect(exactMsgs[0].retained).toBe(true);
    expect(exactMsgs[0].data).toEqual({ mode: 'dark' });
    expect(exactMsgs[0].mid).toBe(retainedPub.mid);
    expect(exactMsgs[1].retained).toBe(false);
    expect(exactMsgs[1].data).toEqual({ mode: 'light' });
    expect(wildMsgs).toHaveLength(1);
    expect(wildMsgs[0].retained).toBe(false);

    // Multi-segment `>` wildcard
    const trailMsgs: RelayMessage<unknown>[] = [];
    const trailSub = await nodeB.subscribe('jobs.>', (msg) => {
      trailMsgs.push(msg);
    });
    const pubDeep = await nodeA.publish('jobs.email.42.progress', { pct: 50 });
    expect(pubDeep.nodes).toBe(1);
    expect(pubDeep.endpoints).toBe(1);
    expect(await eventually(() => trailMsgs.length === 1, 2_000)).toBe(true);
    expect(trailMsgs[0].data).toEqual({ pct: 50 });

    // Unsubscribe idempotency: zero deliveries after unsubscribe
    await trailSub.unsubscribe();
    await trailSub.unsubscribe();
    await nodeA.publish('jobs.email.43.progress', { pct: 99 });
    await Bun.sleep(30);
    expect(trailMsgs).toHaveLength(1);

    // Admin queries with inclusive pagination
    const counts = await nodeA.getCounts();
    expect(counts).toEqual({ nodes: 2, subscriptions: 2, patterns: 2, retained: 1 });
    expect((await nodeA.getNodes(0, 0)).map((n) => n.id)).toEqual(['node-a']);
    expect((await nodeA.getNodes(1, 1)).map((n) => n.id)).toEqual(['node-b']);
    expect(await nodeA.getSubscriptions({ nodeId: 'node-b' })).toHaveLength(2);
    expect(await nodeA.getSubscriptions({ pattern: 'cfg.theme' })).toHaveLength(1);
    expect(await nodeA.getPatterns(0, -1)).toEqual([
      { pattern: 'cfg.*', subscriptions: 1 },
      { pattern: 'cfg.theme', subscriptions: 1 },
    ]);
    expect((await nodeA.getRetained(0, -1)).map((r) => r.topic)).toEqual(['cfg.theme']);
    expect(await nodeA.getNamespaces()).toContain(ns);
    const conns = await nodeA.getNodeConnections();
    expect(conns).toHaveLength(1);
    expect(conns[0].address).toBe('local');

    // Delete retained
    expect(await nodeA.deleteRetained('cfg.theme')).toBe(true);
    expect(await nodeA.deleteRetained('cfg.theme')).toBe(false);
    expect(await nodeA.getRetained()).toEqual([]);

    // Retained TTL expiry
    await nodeA.publish('cfg.ephemeral', { ok: true }, { retain: 60 });
    await Bun.sleep(90);
    const lateRetained: RelayMessage<unknown>[] = [];
    const lateSub = await nodeB.subscribe('cfg.ephemeral', (msg) => {
      lateRetained.push(msg);
    });
    expect(lateRetained).toHaveLength(0);
    await lateSub.unsubscribe();

    // Inbox overflow & lag event with slow listener
    const lagInfos: RelayLagInfo[] = [];
    nodeB.on('lag', (info) => lagInfos.push(info));
    const slowReceived: number[] = [];
    const slowSub = await nodeB.subscribe<{ i: number }>('burst.>', async (msg) => {
      await Bun.sleep(40);
      slowReceived.push(msg.data.i);
    });
    await Promise.all([1, 2, 3, 4, 5].map((i) => nodeA.publish(`burst.${i}`, { i })));
    expect(await eventually(() => lagInfos.length > 0, 2_000)).toBe(true);
    expect(lagInfos.some((l) => l.backlog >= 2 || l.dropped > 0)).toBe(true);
    await slowSub.unsubscribe();
    await wildSub.unsubscribe();
    await exactSub.unsubscribe();

    // Lease expiry + sweep ('swept') + automatic recovery ('recovered')
    const shortNode = new Relay({
      embedded: true,
      dataPath,
      namespace: ns,
      nodeId: 'node-short',
      leaseDuration: 90,
      heartbeatInterval: 60_000, // disable auto-heartbeat initially so lease expires
      sweepInterval: 60_000,
    });
    const sweeper = new Relay({
      embedded: true,
      dataPath,
      namespace: ns,
      nodeId: 'node-sweeper',
      leaseDuration: 5_000,
      heartbeatInterval: 1_000,
      sweepInterval: 50,
    });
    cleanups.push(async () => {
      await shortNode.close();
      await sweeper.close();
    });
    await Promise.all([shortNode.waitUntilReady(), sweeper.waitUntilReady()]);

    const sweptIds: string[][] = [];
    sweeper.on('swept', (ids) => sweptIds.push(ids));
    const recoveredEvents: number[] = [];
    shortNode.on('recovered', () => recoveredEvents.push(Date.now()));

    const recoveredMsgs: RelayMessage<{ ok: boolean }>[] = [];
    await shortNode.subscribe<{ ok: boolean }>('recover.me', (msg) => {
      recoveredMsgs.push(msg);
    });

    // Wait for sweeper to sweep shortNode
    expect(await eventually(() => sweptIds.some((ids) => ids.includes('node-short')), 3_000)).toBe(
      true
    );

    // Triggering subscribe on swept node OR heartbeat recovers & restores 'recover.me'
    await shortNode.subscribe('recover.other', () => {});
    expect(recoveredEvents.length).toBeGreaterThanOrEqual(1);

    // Original subscription 'recover.me' MUST be restored after recovery!
    const postRecPub = await nodeA.publish('recover.me', { ok: true });
    expect(postRecPub.nodes).toBe(1);
    expect(await eventually(() => recoveredMsgs.length === 1, 2_000)).toBe(true);
    expect(recoveredMsgs[0].data).toEqual({ ok: true });

    await nodeA.close();
    expect(await nodeB.getNodeConnections('node-a')).toEqual([]);
  });
});

describe('Relay client over real TCP server', () => {
  test('delivers pub/sub, wildcards, retained-before-live, exact RelayError codes, lag, sweep, recovery, and admin queries over TCP', async () => {
    const { port } = await startTcpBroker('tcp-relay');
    const ns = 'tcp-prod';
    const conn = { host: '127.0.0.1', port };

    const clientA = new Relay({
      connection: conn,
      namespace: ns,
      nodeId: 'tcp-a',
      name: 'publisher',
      leaseDuration: 5_000,
      heartbeatInterval: 1_000,
      sweepInterval: 60_000,
      maxMessageSize: 64,
    });
    const clientB = new Relay({
      connection: conn,
      namespace: ns,
      nodeId: 'tcp-b',
      name: 'subscriber',
      leaseDuration: 5_000,
      heartbeatInterval: 1_000,
      sweepInterval: 60_000,
      inboxMaxLength: 3,
      lagThreshold: 2,
    });
    cleanups.push(async () => {
      await clientA.close();
      await clientB.close();
    });

    await Promise.all([clientA.waitUntilReady(), clientB.waitUntilReady()]);

    // Exact RelayError codes preserved across TCP wire
    try {
      await clientA.publish('bad topic', { x: 1 });
      throw new Error('Expected InvalidTopic');
    } catch (err) {
      expect(err).toBeInstanceOf(RelayError);
      expect((err as RelayError).code).toBe(RelayErrorCode.InvalidTopic);
    }
    try {
      await clientA.subscribe('a.>.b', () => {});
      throw new Error('Expected InvalidPattern');
    } catch (err) {
      expect(err).toBeInstanceOf(RelayError);
      expect((err as RelayError).code).toBe(RelayErrorCode.InvalidPattern);
    }
    try {
      await clientA.publish('size.check', 'z'.repeat(100));
      throw new Error('Expected DataTooLarge');
    } catch (err) {
      expect(err).toBeInstanceOf(RelayError);
      expect((err as RelayError).code).toBe(RelayErrorCode.DataTooLarge);
    }

    // Retained message exact-only & delivered ONCE strictly BEFORE live messages
    const ret = await clientA.publish('state.leader', { host: 'h1' }, { retain: 10_000 });
    const wildRecv: RelayMessage<unknown>[] = [];
    const wildSub = await clientB.subscribe('state.*', (m) => {
      wildRecv.push(m);
    });
    await Bun.sleep(30);
    expect(wildRecv).toHaveLength(0);

    const exactRecv: RelayMessage<{ host: string }>[] = [];
    const exactSub = await clientB.subscribe<{ host: string }>('state.leader', async (m) => {
      if (m.retained) {
        await clientA.publish('state.leader', { host: 'h2' });
        await Bun.sleep(25);
      }
      exactRecv.push(m);
    });

    expect(await eventually(() => exactRecv.length >= 2, 3_000)).toBe(true);
    expect(exactRecv[0].retained).toBe(true);
    expect(exactRecv[0].mid).toBe(ret.mid);
    expect(exactRecv[0].data).toEqual({ host: 'h1' });
    expect(exactRecv[1].retained).toBe(false);
    expect(exactRecv[1].data).toEqual({ host: 'h2' });
    expect(await eventually(() => wildRecv.length === 1, 2_000)).toBe(true);

    // Trailing `>` wildcard & unsubscribe idempotency
    const deepRecv: RelayMessage<unknown>[] = [];
    const deepSub = await clientB.subscribe('metrics.>', (m) => {
      deepRecv.push(m);
    });
    await clientA.publish('metrics.cpu.core0', { pct: 42 });
    expect(await eventually(() => deepRecv.length === 1, 2_000)).toBe(true);
    await deepSub.unsubscribe();
    await deepSub.unsubscribe();
    await clientA.publish('metrics.cpu.core1', { pct: 77 });
    await Bun.sleep(50);
    expect(deepRecv).toHaveLength(1);

    // Admin queries + TCP getNodeConnections
    expect(await clientA.getCounts()).toEqual({
      nodes: 2,
      subscriptions: 2,
      patterns: 2,
      retained: 1,
    });
    expect((await clientA.getNodes(0, -1)).map((n) => n.id)).toEqual(['tcp-a', 'tcp-b']);
    expect((await clientA.getNodes(1, 1)).map((n) => n.id)).toEqual(['tcp-b']);
    expect(await clientA.getSubscriptions({ nodeId: 'tcp-b' }, 0, 0)).toHaveLength(1);
    expect(await clientA.getSubscriptions({ pattern: 'state.leader' })).toHaveLength(1);
    expect(await clientA.getPatterns(0, -1)).toEqual([
      { pattern: 'state.*', subscriptions: 1 },
      { pattern: 'state.leader', subscriptions: 1 },
    ]);
    expect((await clientA.getRetained(0, -1)).map((r) => r.topic)).toEqual(['state.leader']);
    expect(await clientA.getNamespaces()).toEqual([ns]);

    const tcpConns = await clientA.getNodeConnections('tcp-b');
    expect(tcpConns.length).toBeGreaterThanOrEqual(1);
    expect(typeof tcpConns[0].address).toBe('string');
    expect(tcpConns[0].address.length).toBeGreaterThan(0);
    expect(tcpConns[0].age).toBeGreaterThanOrEqual(0);
    expect(tcpConns[0].idle).toBeGreaterThanOrEqual(0);

    expect(await clientA.deleteRetained('state.leader')).toBe(true);
    expect(await clientA.deleteRetained('state.leader')).toBe(false);

    // Inbox overflow & lag event over TCP
    const lagEvents: RelayLagInfo[] = [];
    clientB.on('lag', (info) => lagEvents.push(info));
    const slowSub = await clientB.subscribe<{ seq: number }>('slow.>', async () => {
      await Bun.sleep(40);
    });
    await Promise.all([1, 2, 3, 4, 5].map((seq) => clientA.publish(`slow.${seq}`, { seq })));
    expect(await eventually(() => lagEvents.length > 0, 3_000)).toBe(true);
    expect(lagEvents.some((l) => l.backlog >= 2 || l.dropped > 0)).toBe(true);
    await slowSub.unsubscribe();
    await wildSub.unsubscribe();
    await exactSub.unsubscribe();

    // Lease expiry + sweep + automatic recovery via heartbeat over TCP
    const fragile = new Relay({
      connection: conn,
      namespace: ns,
      nodeId: 'tcp-fragile',
      leaseDuration: 350,
      heartbeatInterval: 500, // slower than leaseDuration so sweeper catches it before heartbeat
      sweepInterval: 60_000,
    });
    const sweeper = new Relay({
      connection: conn,
      namespace: ns,
      nodeId: 'tcp-sweeper',
      leaseDuration: 5_000,
      heartbeatInterval: 1_000,
      sweepInterval: 60,
    });
    cleanups.push(async () => {
      await fragile.close();
      await sweeper.close();
    });
    await Promise.all([fragile.waitUntilReady(), sweeper.waitUntilReady()]);

    const sweptBatches: string[][] = [];
    sweeper.on('swept', (ids) => sweptBatches.push(ids));
    const recoveredPromise = new Promise<void>((resolve) => {
      fragile.once('recovered', () => resolve());
    });

    const afterRecovery: RelayMessage<{ ok: number }>[] = [];
    await fragile.subscribe<{ ok: number }>('resilient.topic', (m) => {
      afterRecovery.push(m);
    });

    await recoveredPromise;
    expect(sweptBatches.some((b) => b.includes('tcp-fragile'))).toBe(true);

    const recPub = await clientA.publish('resilient.topic', { ok: 42 });
    expect(recPub.nodes).toBe(1);
    expect(await eventually(() => afterRecovery.length >= 1, 3_000)).toBe(true);
    expect(afterRecovery[0].data).toEqual({ ok: 42 });

    await clientB.close();
    expect(
      await eventually(async () => (await clientA.getNodeConnections('tcp-b')).length === 0, 2_000)
    ).toBe(true);
  }, 15_000);

  test('replays queue events via TCP SubscribeEvents lastEventId (0-0, cursor, eventTypes filter, and $)', async () => {
    const { qm, port } = await startTcpBroker('tcp-last-event-id');
    const queue = 'replay-q';

    // Produce 2 jobs and complete them BEFORE any TCP subscriber connects
    const j1 = await qm.push(queue, { data: { n: 1 } });
    const pulled1 = await qm.pull(queue);
    expect(pulled1?.id).toBe(j1.id);
    await qm.ack(j1.id, { done: 1 });

    const j2 = await qm.push(queue, { data: { n: 2 } });
    const pulled2 = await qm.pull(queue);
    expect(pulled2?.id).toBe(j2.id);
    await qm.ack(j2.id, { done: 2 });

    // 1. Replay all from '0-0'
    const c1 = new TcpClient({ host: '127.0.0.1', port, autoReconnect: false });
    cleanups.push(() => c1.close());
    const events1: JobEvent[] = [];
    c1.on('queueEvent', (ev) => events1.push(ev));
    await c1.connect();
    const reply1 = await c1.send({
      cmd: 'SubscribeEvents',
      queue,
      lastEventId: '0-0',
    });
    expect(reply1.ok).toBe(true);
    expect(await eventually(() => events1.length >= 6, 2_000)).toBe(true);
    const completedEvents1 = events1.filter((e) => e.eventType === EventType.Completed);
    expect(completedEvents1).toHaveLength(2);
    expect(typeof completedEvents1[0].eventId).toBe('string');
    const cursorAfterFirstCompleted = completedEvents1[0].eventId!;

    // 2. Replay strictly AFTER first completed event, filtered to eventTypes: ['completed'], plus live event
    const c2 = new TcpClient({ host: '127.0.0.1', port, autoReconnect: false });
    cleanups.push(() => c2.close());
    const events2: JobEvent[] = [];
    c2.on('queueEvent', (ev) => events2.push(ev));
    await c2.connect();
    const reply2 = await c2.send({
      cmd: 'SubscribeEvents',
      queue,
      eventTypes: ['completed'],
      lastEventId: cursorAfterFirstCompleted,
    });
    expect(reply2.ok).toBe(true);
    expect(await eventually(() => events2.length === 1, 2_000)).toBe(true);
    expect(events2[0].eventType).toBe(EventType.Completed);
    expect(String(events2[0].jobId)).toBe(String(j2.id));

    // Push & complete a 3rd job live -> must arrive on c2 without duplicates
    const j3 = await qm.push(queue, { data: { n: 3 } });
    await qm.pull(queue);
    await qm.ack(j3.id, { done: 3 });
    expect(await eventually(() => events2.length === 2, 2_000)).toBe(true);
    expect(events2.map((e) => String(e.jobId))).toEqual([String(j2.id), String(j3.id)]);

    // 3. Subscribe with '$' -> zero historical replay, only live events
    const c3 = new TcpClient({ host: '127.0.0.1', port, autoReconnect: false });
    cleanups.push(() => c3.close());
    const events3: JobEvent[] = [];
    c3.on('queueEvent', (ev) => events3.push(ev));
    await c3.connect();
    const reply3 = await c3.send({
      cmd: 'SubscribeEvents',
      queue,
      lastEventId: '$',
    });
    expect(reply3.ok).toBe(true);
    await Bun.sleep(40);
    expect(events3).toHaveLength(0);
  });
});

describe('Relay R1 skeptic regressions (Embedded + TCP)', () => {
  test('#4 & #28: constructor validates numeric options synchronously, supports inboxMaxLength=1 over TCP, and rejects legacy top-level connection keys', async () => {
    // #28: flat host/port without embedded:true MUST throw
    expect(
      () => new Relay({ host: 'prod.example', port: 6789 } as unknown as Record<string, unknown>)
    ).toThrow(/Move them into connection/);

    // #4: invalid numeric options throw synchronously before any transport side effects
    const badConfigs = [
      { embedded: true, leaseDuration: 0 },
      { embedded: true, heartbeatInterval: 0 },
      { embedded: true, sweepInterval: -5 },
      { embedded: true, maxMessageSize: 1.5 },
      { embedded: true, inboxMaxLength: 0 },
      { embedded: true, inboxMaxLength: 2_147_483_648 },
      { embedded: true, lagThreshold: 0 },
      { embedded: true, blockTimeout: Number.NaN },
      { embedded: true, inboxMaxLength: 5, lagThreshold: 6 },
    ];
    for (const cfg of badConfigs) {
      expect(() => new Relay(cfg)).toThrow(RangeError);
    }

    // #4: inboxMaxLength: 1 works cleanly over TCP (lagThreshold defaults to 1, not 0)
    const { port } = await startTcpBroker('r1-inbox1');
    const r = new Relay({
      connection: { host: '127.0.0.1', port },
      namespace: 'inbox1-ns',
      nodeId: 'n-one',
      inboxMaxLength: 1,
      sweepInterval: 60_000,
    });
    cleanups.push(() => r.close());
    await r.waitUntilReady();
    const got: number[] = [];
    await r.subscribe<{ n: number }>('one.topic', (m) => {
      got.push(m.data.n);
    });
    await r.publish('one.topic', { n: 7 });
    expect(await eventually(() => got.length === 1, 2_000)).toBe(true);
    expect(got).toEqual([7]);
  });

  test('#3 & #29: recover() emits zero unhandledRejection on failure, isolates throwing error listeners, and drops stale pre-recovery epoch deliveries/ACKs', async () => {
    // 3a: recover() failure produces zero unhandledRejection
    const { server, port } = await startTcpBroker('r1-recover-reject');
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);
    const errors: Error[] = [];
    const client = new Relay({
      connection: { host: '127.0.0.1', port, connectTimeout: 300, autoReconnect: false },
      namespace: 'rec-fail',
      nodeId: 'n-fail',
      leaseDuration: 5_000,
      heartbeatInterval: 60_000,
      sweepInterval: 60_000,
    });
    client.on('error', (e) => errors.push(e));
    try {
      await client.waitUntilReady();
      // Trigger NodeNotRegistered via server-side unregister, then stop server so recover() fails!
      const raw = new TcpClient({ host: '127.0.0.1', port, autoReconnect: false });
      await raw.connect();
      await raw.send({ cmd: 'RelayUnregisterNode', namespace: 'rec-fail', nodeId: 'n-fail' });
      raw.close();

      server.stop();
      await expect(
        (client as unknown as { runtime: { recover: () => Promise<void> } }).runtime.recover()
      ).rejects.toThrow();
      await Bun.sleep(50);
      expect(unhandled).toEqual([]);
    } finally {
      process.off('unhandledRejection', onUnhandled);
      await client.close();
    }

    // 3b & #29: throwing 'error' listener must NEVER poison deliveryChain
    const dbPath = makeTempDb('r1-delivery-chain');
    const node = new Relay({
      embedded: true,
      dataPath: dbPath,
      namespace: 'chain-ns',
      nodeId: 'n-chain',
      sweepInterval: 60_000,
    });
    cleanups.push(() => node.close());
    await node.waitUntilReady();
    node.on('error', () => {
      throw new Error('throwing user error listener');
    });
    const delivered: number[] = [];
    await node.subscribe<{ n: number }>('chain.>', (msg) => {
      if (msg.data.n === 1) throw new Error('listener boom on 1');
      delivered.push(msg.data.n);
    });
    await node.publish('chain.1', { n: 1 });
    await node.publish('chain.2', { n: 2 });
    expect(await eventually(() => delivered.includes(2), 2_000)).toBe(true);
    expect(delivered).toEqual([2]);

    // 3c: stale pre-recovery epoch deliveries must NOT ACK or clobber post-recovery epoch inbox
    const epochNode = new Relay({
      embedded: true,
      dataPath: dbPath,
      namespace: 'epoch-ns',
      nodeId: 'n-epoch',
      leaseDuration: 5_000,
      heartbeatInterval: 60_000,
      sweepInterval: 60_000,
    });
    cleanups.push(() => epochNode.close());
    await epochNode.waitUntilReady();

    let releaseBlocked!: () => void;
    const blockedGate = new Promise<void>((resolve) => {
      releaseBlocked = resolve;
    });
    let enteredBlocked = false;
    const seenEpoch1: number[] = [];
    await epochNode.subscribe<{ seq: number }>('ep1.>', async (msg) => {
      if (msg.data.seq === 1) {
        enteredBlocked = true;
        await blockedGate;
      }
      seenEpoch1.push(msg.data.seq);
    });

    // Queue 3 deliveries in epoch 1 (seq 1 blocks deliveryChain; seq 2 & 3 wait behind it)
    await epochNode.publish('ep1.a', { seq: 1 });
    await epochNode.publish('ep1.b', { seq: 2 });
    await epochNode.publish('ep1.c', { seq: 3 });
    expect(await eventually(() => enteredBlocked, 2_000)).toBe(true);

    // Unregister node externally and recover (epoch 2 resets server next_seq to 1!)
    const transport = new EmbeddedRelayTransport(dbPath);
    await transport.unregisterNode('epoch-ns', 'n-epoch');
    await epochNode.subscribe('ep2.marker', () => undefined); // triggers recover() -> epoch 2

    // Release epoch 1's blocked listener; stale seq 1/2/3 MUST NOT run or ackInbox(3) on epoch 2!
    releaseBlocked();
    await Bun.sleep(50);
    expect(seenEpoch1).toEqual([1]); // seq 2 & 3 from old epoch were dropped!

    // Publish seq 1 in epoch 2 -> must still be properly delivered AND ACKed (backlog drops to 0)
    const ep2Got: number[] = [];
    await epochNode.subscribe<{ v: number }>('ep2.live', (m) => {
      ep2Got.push(m.data.v);
    });
    await epochNode.publish('ep2.live', { v: 99 });
    expect(await eventually(() => ep2Got.length === 1, 2_000)).toBe(true);
    expect(
      await eventually(
        async () => (await transport.readInbox('epoch-ns', 'n-epoch')).length === 0,
        2_000
      )
    ).toBe(true);
  });

  test('#13 & #14: concurrent TCP RelaySubscribe does not clobber newer subscription, and TCP rejects invalid numeric inputs', async () => {
    const { qm, port } = await startTcpBroker('r1-tcp-sub-race');
    const ns = 'tcp-race';
    await qm.relayRegisterNode(ns, 'n1', {}, 30_000, 100);
    await qm.relaySubscribe(ns, 'n1', 'ep1', 'race.>');

    const c = new TcpClient({ host: '127.0.0.1', port, autoReconnect: false, pipelining: true });
    cleanups.push(() => c.close());
    const frames: Array<{ topic: string }> = [];
    (c as EventEmitter).on('relayMessage', (ev: { message: { topic: string } }) =>
      frames.push(ev.message)
    );
    await c.connect();

    // #13: Send two concurrent RelaySubscribe commands for same (ns, n1) on same socket
    const [r1, r2] = await Promise.all([
      c.send({ cmd: 'RelaySubscribe', namespace: ns, nodeId: 'n1', afterSeq: 0 }),
      c.send({ cmd: 'RelaySubscribe', namespace: ns, nodeId: 'n1', afterSeq: 0 }),
    ]);
    expect(r2.ok).toBe(true);
    // At least the second subscription MUST remain alive (not clobbered by r1 cleanup!)
    expect(getRelayNodeConnections(qm, ns, 'n1')).toHaveLength(1);
    await qm.relayPublish(ns, 'race.ping', '{"ok":1}', {
      ts: Date.now(),
      retainMs: 0,
      maxSize: 1024,
    });
    expect(await eventually(() => frames.length >= 1, 2_000)).toBe(true);
    expect(frames[0].topic).toBe('race.ping');
    void r1;

    // #14: TCP wire numeric validation
    const badCmds: Array<Record<string, unknown>> = [
      {
        cmd: 'RelayRegisterNode',
        namespace: ns,
        nodeId: 'n-bad',
        leaseDurationMs: 1000,
        inboxMaxLength: 2_147_483_648,
      },
      { cmd: 'RelayAck', namespace: ns, nodeId: 'n1', upToSeq: -1 },
      { cmd: 'RelayAck', namespace: ns, nodeId: 'n1', upToSeq: 1.5 },
      { cmd: 'RelayReadInbox', namespace: ns, nodeId: 'n1', afterSeq: -1 },
      { cmd: 'RelayReadInbox', namespace: ns, nodeId: 'n1', afterSeq: 0, limit: 0 },
      { cmd: 'RelayGetNodes', namespace: ns, start: 1.5, end: -1 },
      { cmd: 'RelayGetPatterns', namespace: ns, start: 0, end: 2.5 },
    ];
    for (const cmd of badCmds) {
      const reply = await c.send(cmd);
      expect(reply.ok).toBe(false);
    }
  });

  test('#16 & #17: dispatch retained-mid ordering + uncommitted isolation, TcpRelayStream close race, Relay.close during init, and EmbeddedRelayTransport stream generation/ordering', async () => {
    // #16a: RelayEndpointRegistry excludes uncommitted subscribe from listActive and suppresses live mid <= retained.mid
    const reg = new RelayEndpointRegistry();
    const received: Array<{ mid: string; retained: boolean }> = [];
    const ep = reg.beginSubscribe('cfg.k', (m) => {
      received.push({ mid: m.mid, retained: m.retained });
    });
    expect(reg.listActive()).toEqual([]); // uncommitted!
    await reg.dispatch(
      {
        namespace: 'ns',
        nodeId: 'n1',
        seq: 1,
        endpointIds: [ep.id],
        message: {
          topic: 'cfg.k',
          data: '"old"',
          mid: '000000000001000-000001',
          ts: 1000,
          retained: false,
        },
        backlog: 1,
        dropped: 0,
        lagging: false,
      },
      () => undefined
    );
    await reg.dispatch(
      {
        namespace: 'ns',
        nodeId: 'n1',
        seq: 2,
        endpointIds: [ep.id],
        message: {
          topic: 'cfg.k',
          data: '"new"',
          mid: '000000000001000-000003',
          ts: 1000,
          retained: false,
        },
        backlog: 2,
        dropped: 0,
        lagging: false,
      },
      () => undefined
    );
    await reg.finishSubscribe(
      ep,
      { mid: '000000000001000-000002', ts: 1000, data: '"ret"' },
      () => undefined
    );
    expect(reg.listActive()).toEqual([{ id: ep.id, pattern: 'cfg.k' }]);
    expect(received).toEqual([
      { mid: '000000000001000-000002', retained: true },
      { mid: '000000000001000-000003', retained: false },
    ]);

    // #16b: TcpRelayStream start() raced with stop()/close() leaks zero connections
    const { qm, port } = await startTcpBroker('r1-stream-close');
    await qm.relayRegisterNode('sc', 'n1', {}, 30_000, 100);
    const stream = new TcpRelayStream({ host: '127.0.0.1', port, autoReconnect: false });
    await stream.start('sc', 'n1', 0, 50, {
      onMessage: () => undefined,
      onLag: () => undefined,
      onNodeNotRegistered: () => undefined,
      onError: () => undefined,
    });
    expect(getRelayNodeConnections(qm, 'sc', 'n1')).toHaveLength(1);
    // Race a second start() with immediate stop() while start() is awaiting stop()!
    const restartPromise = stream.start('sc', 'n1', 0, 50, {
      onMessage: () => undefined,
      onLag: () => undefined,
      onNodeNotRegistered: () => undefined,
      onError: () => undefined,
    });
    const stopPromise = stream.stop();
    await Promise.allSettled([restartPromise, stopPromise]);
    expect(
      await eventually(() => getRelayNodeConnections(qm, 'sc', 'n1').length === 0, 2_000)
    ).toBe(true);

    // #16c: Relay.close() immediately after construction awaits initialize() before unregistering
    for (let i = 0; i < 5; i++) {
      const fastClose = new Relay({
        connection: { host: '127.0.0.1', port },
        namespace: 'init-close',
        nodeId: `fast-${i}`,
        sweepInterval: 60_000,
      });
      await fastClose.close();
    }
    expect(await qm.relayGetNodes('init-close')).toEqual([]);

    // #17: EmbeddedRelayTransport stopStream() during startStream() leaves zero connections/listeners
    const dbPath = makeTempDb('r1-emb-stream');
    const emb = new EmbeddedRelayTransport(dbPath);
    await emb.registerNode('emb-g', 'n1', {}, 30_000, 100);
    await emb.addSubscription('emb-g', 'n1', 'ep1', 'ord.>');
    const seenAfterStop: number[] = [];
    const startP = emb.startStream('emb-g', 'n1', 0, 50, {
      onMessage: (ev) => seenAfterStop.push(ev.seq),
      onLag: () => undefined,
      onNodeNotRegistered: () => undefined,
      onError: () => undefined,
    });
    const stopP = emb.stopStream();
    await Promise.allSettled([startP, stopP]);
    expect(await emb.getNodeConnections('emb-g', 'n1')).toEqual([]);
    await emb.publish('emb-g', 'ord.1', '"x"', { ts: Date.now(), retainMs: 0, maxSize: 1024 });
    await Bun.sleep(20);
    expect(seenAfterStop).toEqual([]);

    // #17 ordering: backlog entries [1, 2] arrive strictly before live entry [3] with zero duplicates
    await emb.publish('emb-g', 'ord.2', '"y"', { ts: Date.now(), retainMs: 0, maxSize: 1024 });
    const orderedSeqs: number[] = [];
    await emb.startStream('emb-g', 'n1', 0, 50, {
      onMessage: (ev) => orderedSeqs.push(ev.seq),
      onLag: () => undefined,
      onNodeNotRegistered: () => undefined,
      onError: () => undefined,
    });
    await emb.publish('emb-g', 'ord.3', '"z"', { ts: Date.now(), retainMs: 0, maxSize: 1024 });
    expect(orderedSeqs).toEqual([1, 2, 3]);
    await emb.close();
  });

  test('#29: getNodeConnections prunes swept and unregistered nodes in both Embedded and TCP modes', async () => {
    // Embedded sweep pruning
    const dbPath = makeTempDb('r1-prune-emb');
    const victim = new Relay({
      embedded: true,
      dataPath: dbPath,
      namespace: 'prune-emb',
      nodeId: 'victim',
      leaseDuration: 60,
      heartbeatInterval: 60_000,
      sweepInterval: 60_000,
    });
    const observer = new Relay({
      embedded: true,
      dataPath: dbPath,
      namespace: 'prune-emb',
      nodeId: 'observer',
      leaseDuration: 5_000,
      heartbeatInterval: 1_000,
      sweepInterval: 40,
    });
    cleanups.push(async () => {
      await victim.close();
      await observer.close();
    });
    await Promise.all([victim.waitUntilReady(), observer.waitUntilReady()]);
    expect(await observer.getNodeConnections('victim')).toHaveLength(1);
    expect(
      await eventually(
        async () => (await observer.getNodes()).every((n) => n.id !== 'victim'),
        2_000
      )
    ).toBe(true);
    expect(await observer.getNodeConnections('victim')).toEqual([]);

    // TCP unregister/sweep pruning
    const { qm, port } = await startTcpBroker('r1-prune-tcp');
    const tcpVictim = new Relay({
      connection: { host: '127.0.0.1', port },
      namespace: 'prune-tcp',
      nodeId: 'tcp-victim',
      leaseDuration: 5_000,
      heartbeatInterval: 60_000,
      sweepInterval: 60_000,
    });
    cleanups.push(() => tcpVictim.close());
    await tcpVictim.waitUntilReady();
    expect(getRelayNodeConnections(qm, 'prune-tcp', 'tcp-victim')).toHaveLength(1);
    await qm.relayUnregisterNode('prune-tcp', 'tcp-victim');
    expect(getRelayNodeConnections(qm, 'prune-tcp', 'tcp-victim')).toEqual([]);
  });

  test('R2-1: failed RelayAck on same epoch stops instead of spinning in a tight error loop', async () => {
    const { server, port } = await startTcpBroker('r2-ack-spin');
    const node = new Relay({
      connection: { host: '127.0.0.1', port, autoReconnect: false },
      namespace: 'ack-spin',
      nodeId: 'spin-node',
      leaseDuration: 5_000,
      heartbeatInterval: 60_000,
      sweepInterval: 60_000,
    });
    cleanups.push(() => node.close());

    const errors: Error[] = [];
    node.on('error', (err) => {
      errors.push(err);
    });
    await node.waitUntilReady();

    let entered = false;
    let releaseHandler!: () => void;
    const handlerGate = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    await node.subscribe<{ n: number }>('spin.>', async () => {
      entered = true;
      await handlerGate;
    });

    await node.publish('spin.1', { n: 1 });
    expect(await eventually(() => entered, 2_000)).toBe(true);
    // Stop the real TCP broker before the listener resolves and triggers scheduleAck().
    server.stop();
    releaseHandler();
    await Bun.sleep(150);

    // Without the fix, scheduleAck() spins in a tight microtask/socket loop emitting hundreds of errors.
    expect(errors.length).toBeGreaterThanOrEqual(1);
    expect(errors.length).toBeLessThanOrEqual(5);
  });
});
