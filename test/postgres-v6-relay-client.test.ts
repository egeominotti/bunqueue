import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { Relay } from '../src/client/relay';
import { TcpClient } from '../src/client/tcp';
import type { JobEvent } from '../src/domain/types/queue';
import type { RelayLagInfo, RelayMessage } from '../src/domain/types/relay';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { getRelayNodeConnections } from '../src/infrastructure/server/tcp/relaySubscriptions';
import { PostgresPostCommitMaintenance } from '../src/infrastructure/persistence/postgres/postCommitMaintenance';
import { runPostgresPeriodicSweeps } from '../src/infrastructure/persistence/postgres/runtimeMaintenance';
import { eventually, postgresManagerStore } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

async function withIsolatedDatabase(run: (url: string) => Promise<void>) {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_relay_ha_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 10)}`;
  const url = new URL(postgresUrl!);
  url.pathname = `/${name}`;
  let created = false;
  try {
    await admin.unsafe(`CREATE DATABASE "${name}"`).simple();
    created = true;
    await run(url.toString());
  } finally {
    if (created) await admin.unsafe(`DROP DATABASE "${name}" WITH (FORCE)`).simple();
    await admin.close({ timeout: 5 });
  }
}

async function startPgBroker(
  url: string,
  namespace: string,
  brokerId: string
): Promise<{ qm: PostgresQueueManager; server: TcpServer; port: number }> {
  const qm = new PostgresQueueManager({
    postgres: {
      url,
      namespace,
      brokerId,
      poolSize: 4,
      pollIntervalMs: 25,
    },
  });
  await qm.waitUntilReady();
  const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
  return { qm, server, port: server.server.port };
}

describe.skipIf(!postgresUrl)('PostgreSQL 19 HA Relay Client & SubscribeEvents Replay', () => {
  test('routes cross-broker Relay pub/sub, retained-before-live, sweep + recovery, lag, and admin queries across 2 TCP brokers', async () => {
    await withIsolatedDatabase(async (url) => {
      const clusterNs = 'pg-relay-cluster';
      const broker1 = await startPgBroker(url, clusterNs, 'broker-1');
      const broker2 = await startPgBroker(url, clusterNs, 'broker-2');
      const relayNs = 'ha-app';

      const clientA = new Relay({
        connection: { host: '127.0.0.1', port: broker1.port },
        namespace: relayNs,
        nodeId: 'node-b1',
        name: 'pub-b1',
        leaseDuration: 5_000,
        heartbeatInterval: 1_000,
        sweepInterval: 60_000,
      });
      const clientB = new Relay({
        connection: { host: '127.0.0.1', port: broker2.port },
        namespace: relayNs,
        nodeId: 'node-b2',
        name: 'sub-b2',
        leaseDuration: 5_000,
        heartbeatInterval: 1_000,
        sweepInterval: 60_000,
        inboxMaxLength: 3,
        lagThreshold: 2,
      });

      let fragile: Relay | null = null;
      let sweeper: Relay | null = null;

      try {
        await Promise.all([clientA.waitUntilReady(), clientB.waitUntilReady()]);

        // Cross-broker retained publish on Broker 1 -> exact subscribe on Broker 2
        const ret = await clientA.publish('cfg.ha', { step: 0 }, { retain: 15_000 });
        const wildMsgs: RelayMessage<unknown>[] = [];
        const wildSub = await clientB.subscribe('cfg.*', (m) => {
          wildMsgs.push(m);
        });
        await Bun.sleep(40);
        expect(wildMsgs).toHaveLength(0);

        const exactMsgs: RelayMessage<{ step: number }>[] = [];
        const exactSub = await clientB.subscribe<{ step: number }>('cfg.ha', async (m) => {
          if (m.retained) {
            await clientA.publish('cfg.ha', { step: 1 });
            await Bun.sleep(30);
          }
          exactMsgs.push(m);
        });

        expect(await eventually(() => exactMsgs.length >= 2, 5_000)).toBe(true);
        expect(exactMsgs[0].retained).toBe(true);
        expect(exactMsgs[0].mid).toBe(ret.mid);
        expect(exactMsgs[0].data).toEqual({ step: 0 });
        expect(exactMsgs[1].retained).toBe(false);
        expect(exactMsgs[1].data).toEqual({ step: 1 });
        expect(await eventually(() => wildMsgs.length === 1, 3_000)).toBe(true);

        // Cross-broker `>` wildcard via PG LISTEN/NOTIFY
        const ordersRecv: RelayMessage<{ id: number }>[] = [];
        const ordersSub = await clientB.subscribe<{ id: number }>('orders.>', (m) => {
          ordersRecv.push(m);
        });
        const pubRes = await clientA.publish('orders.eu.created', { id: 99 });
        expect(pubRes.nodes).toBe(1);
        expect(pubRes.endpoints).toBe(1);
        expect(await eventually(() => ordersRecv.length === 1, 5_000)).toBe(true);
        expect(ordersRecv[0].data).toEqual({ id: 99 });

        // Admin queries visible consistently from Broker 1 and Broker 2
        const countsB1 = await clientA.getCounts();
        const countsB2 = await clientB.getCounts();
        expect(countsB1).toEqual(countsB2);
        expect(countsB1.retained).toBe(1);
        expect(countsB1.subscriptions).toBeGreaterThanOrEqual(3);
        expect((await clientA.getRetained(0, 0)).map((r) => r.topic)).toEqual(['cfg.ha']);
        expect(await clientA.getPatterns()).toEqual(await clientB.getPatterns());
        expect(await clientA.getNamespaces()).toContain(relayNs);
        expect((await clientB.getNodeConnections('node-b2')).length).toBeGreaterThanOrEqual(1);

        // Cross-broker lag event on inbox overflow
        const lagInfos: RelayLagInfo[] = [];
        clientB.on('lag', (info) => lagInfos.push(info));
        const slowSub = await clientB.subscribe<{ k: number }>('burst.>', async () => {
          await Bun.sleep(50);
        });
        await Promise.all([1, 2, 3, 4, 5].map((k) => clientA.publish(`burst.${k}`, { k })));
        expect(await eventually(() => lagInfos.length > 0, 5_000)).toBe(true);
        expect(lagInfos.some((l) => l.backlog >= 2 || l.dropped > 0)).toBe(true);
        await slowSub.unsubscribe();

        // Cross-broker lease sweep (Broker 1) + automatic recovery (Broker 2)
        fragile = new Relay({
          connection: { host: '127.0.0.1', port: broker2.port },
          namespace: relayNs,
          nodeId: 'node-fragile',
          leaseDuration: 350,
          heartbeatInterval: 500,
          sweepInterval: 60_000,
        });
        sweeper = new Relay({
          connection: { host: '127.0.0.1', port: broker1.port },
          namespace: relayNs,
          nodeId: 'node-sweeper',
          leaseDuration: 5_000,
          heartbeatInterval: 1_000,
          sweepInterval: 70,
        });
        await Promise.all([fragile.waitUntilReady(), sweeper.waitUntilReady()]);

        const swept: string[][] = [];
        sweeper.on('swept', (ids) => swept.push(ids));
        const recoveredPromise = new Promise<void>((resolve) => {
          fragile!.once('recovered', () => resolve());
        });
        const fragileMsgs: RelayMessage<{ alive: boolean }>[] = [];
        await fragile.subscribe<{ alive: boolean }>('ha.recover', (m) => {
          fragileMsgs.push(m);
        });

        await recoveredPromise;
        expect(swept.some((ids) => ids.includes('node-fragile'))).toBe(true);

        const recPub = await clientA.publish('ha.recover', { alive: true });
        expect(recPub.nodes).toBe(1);
        expect(await eventually(() => fragileMsgs.length >= 1, 5_000)).toBe(true);
        expect(fragileMsgs[0].data).toEqual({ alive: true });

        await ordersSub.unsubscribe();
        await wildSub.unsubscribe();
        await exactSub.unsubscribe();
        expect(await clientB.deleteRetained('cfg.ha')).toBe(true);
        expect(await clientA.deleteRetained('cfg.ha')).toBe(false);
      } finally {
        await Promise.allSettled([
          clientA.close(),
          clientB.close(),
          fragile?.close() ?? Promise.resolve(),
          sweeper?.close() ?? Promise.resolve(),
        ]);
        broker1.server.stop();
        broker2.server.stop();
        await Promise.allSettled([broker1.qm.shutdownPostgres(), broker2.qm.shutdownPostgres()]);
      }
    });
  }, 45_000);

  test('replays durable PG bunqueue_events across brokers via TCP SubscribeEvents lastEventId', async () => {
    await withIsolatedDatabase(async (url) => {
      const clusterNs = 'pg-event-replay';
      const broker1 = await startPgBroker(url, clusterNs, 'broker-1');
      const broker2 = await startPgBroker(url, clusterNs, 'broker-2');
      const queue = 'pg-replay-q';
      const client1 = new TcpClient({
        host: '127.0.0.1',
        port: broker2.port,
        autoReconnect: false,
      });
      const client2 = new TcpClient({
        host: '127.0.0.1',
        port: broker2.port,
        autoReconnect: false,
      });

      try {
        // Produce & complete 2 jobs on Broker 1
        const j1 = await broker1.qm.push(queue, { data: { step: 1 } });
        const p1 = await broker1.qm.pullWithLock(queue, 'w1');
        expect(p1.job?.id).toBe(j1.id);
        await broker1.qm.ack(j1.id, { out: 1 }, p1.token!);

        const j2 = await broker1.qm.push(queue, { data: { step: 2 } });
        const p2 = await broker1.qm.pullWithLock(queue, 'w1');
        expect(p2.job?.id).toBe(j2.id);
        await broker1.qm.ack(j2.id, { out: 2 }, p2.token!);

        // Subscribe on Broker 2 with lastEventId: '0-0' -> replays durable PG bunqueue_events
        const allEvents: JobEvent[] = [];
        client1.on('queueEvent', (ev) => allEvents.push(ev));
        await client1.connect();
        const r1 = await client1.send({
          cmd: 'SubscribeEvents',
          queue,
          lastEventId: '0-0',
        });
        expect(r1.ok).toBe(true);
        expect(
          await eventually(
            () => allEvents.filter((e) => e.eventType === 'completed').length >= 2,
            5_000
          )
        ).toBe(true);

        const completed1 = allEvents.filter((e) => e.eventType === 'completed');
        expect(completed1[0].eventId).toMatch(/^\d+-\d+$/);
        const cursor = completed1[0].eventId!;

        // Subscribe with specific PG cursor + eventTypes filter -> replays ONLY j2 completed, then live j3
        const filtered: JobEvent[] = [];
        client2.on('queueEvent', (ev) => filtered.push(ev));
        await client2.connect();
        const r2 = await client2.send({
          cmd: 'SubscribeEvents',
          queue,
          eventTypes: ['completed'],
          lastEventId: cursor,
        });
        expect(r2.ok).toBe(true);
        expect(await eventually(() => filtered.length === 1, 5_000)).toBe(true);
        expect(String(filtered[0].jobId)).toBe(String(j2.id));

        const j3 = await broker1.qm.push(queue, { data: { step: 3 } });
        const p3 = await broker1.qm.pullWithLock(queue, 'w1');
        await broker1.qm.ack(j3.id, { out: 3 }, p3.token!);

        expect(await eventually(() => filtered.length === 2, 5_000)).toBe(true);
        expect(filtered.map((e) => String(e.jobId))).toEqual([String(j2.id), String(j3.id)]);
      } finally {
        client1.close();
        client2.close();
        broker1.server.stop();
        broker2.server.stop();
        await Promise.allSettled([broker1.qm.shutdownPostgres(), broker2.qm.shutdownPostgres()]);
      }
    });
  }, 45_000);

  test('#15 & #29: cross-broker ACK produces zero false lag storms and periodic maintenance sweeps expired PG relay nodes', async () => {
    await withIsolatedDatabase(async (url) => {
      const clusterNs = 'pg-relay-ha-lag';
      const broker1 = await startPgBroker(url, clusterNs, 'broker-1');
      const broker2 = await startPgBroker(url, clusterNs, 'broker-2');
      try {
        // #15: Stream on Broker 2 while ACKing on Broker 1 -> must report authoritative PG backlog (1), ZERO lag!
        await broker1.qm.relayRegisterNode('ha-lag', 'n-ha', {}, 30_000, 10);
        await broker1.qm.relaySubscribe('ha-lag', 'n-ha', 'ep1', 'tick.>');
        const events: Array<{ seq: number; backlog: number; lagging: boolean }> = [];
        const lagCalls: RelayLagInfo[] = [];
        const stream = await broker2.qm.relaySubscribeNodeStream(
          'ha-lag',
          'n-ha',
          0,
          (ev) => {
            events.push({ seq: ev.seq, backlog: ev.backlog, lagging: ev.lagging });
          },
          {
            lagThreshold: 3,
            onLag: (info) => lagCalls.push(info),
          }
        );

        for (let i = 1; i <= 6; i++) {
          await broker1.qm.relayPublish('ha-lag', `tick.${i}`, JSON.stringify({ i }), {
            ts: Date.now(),
            retainMs: 0,
            maxSize: 1024,
          });
          expect(await eventually(() => events.length >= i, 3_000)).toBe(true);
          // ACK strictly on Broker 1 (NOT Broker 2 where the stream lives!)
          await broker1.qm.relayAckInbox('ha-lag', 'n-ha', i);
        }
        expect(lagCalls).toEqual([]);
        expect(events.every((e) => !e.lagging && e.backlog === 1)).toBe(true);
        stream.unsubscribe();

        // #29: Periodic PG maintenance sweeps expired Relay nodes & retained without any client sweeper,
        // and cross-broker unregister prunes stale TCP getNodeConnections on the streaming broker!
        const victim = new Relay({
          connection: { host: '127.0.0.1', port: broker2.port },
          namespace: 'ha-prune',
          nodeId: 'victim-b2',
          leaseDuration: 5_000,
          heartbeatInterval: 60_000,
          sweepInterval: 60_000,
        });
        try {
          await victim.waitUntilReady();
          expect(getRelayNodeConnections(broker2.qm, 'ha-prune', 'victim-b2')).toHaveLength(1);
          await broker1.qm.relayUnregisterNode('ha-prune', 'victim-b2');
          expect(
            await eventually(
              () => getRelayNodeConnections(broker2.qm, 'ha-prune', 'victim-b2').length === 0,
              3_000
            )
          ).toBe(true);
        } finally {
          await victim.close();
        }

        await broker1.qm.relayRegisterNode('abandoned-ns', 'ghost-node', {}, 50, 10);
        await broker1.qm.relayPublish('abandoned-ns', 'ghost.k', '"v"', {
          ts: Date.now(),
          retainMs: 50,
          maxSize: 1024,
        });
        await Bun.sleep(100);
        const maint = new PostgresPostCommitMaintenance(() => undefined, 50);
        try {
          runPostgresPeriodicSweeps(postgresManagerStore(broker2.qm).context, maint);
          await maint.drain();
        } finally {
          maint.close();
        }
        expect(await broker2.qm.relayGetNodes('abandoned-ns')).toEqual([]);
        expect(await broker2.qm.relayGetRetained('abandoned-ns')).toEqual([]);
      } finally {
        broker1.server.stop();
        broker2.server.stop();
        await Promise.allSettled([broker1.qm.shutdownPostgres(), broker2.qm.shutdownPostgres()]);
      }
    });
  }, 45_000);
});
