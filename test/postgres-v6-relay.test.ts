import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { RelayError, RelayErrorCode, type RelayInboxEntry } from '../src/domain/types/relay';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { PostgresRelayHub } from '../src/infrastructure/persistence/postgres/relayHub';
import {
  buildRelayNotifyPayload,
  sweepAllPostgresRelayExpiredNodes,
} from '../src/infrastructure/persistence/postgres/relayMaintenance';
import { POSTGRES_RELAY_CHANNEL } from '../src/infrastructure/persistence/postgres/relaySchema';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { eventually } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

async function withIsolatedDatabase(run: (sql: SQL, url: string) => Promise<void>) {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_relay_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const url = new URL(postgresUrl!);
  url.pathname = `/${name}`;
  let created = false;
  try {
    await admin.unsafe(`CREATE DATABASE "${name}"`).simple();
    created = true;
    const sql = new SQL(url.toString(), { max: 4 });
    try {
      await run(sql, url.toString());
    } finally {
      await sql.close({ timeout: 5 });
    }
  } finally {
    if (created) await admin.unsafe(`DROP DATABASE "${name}" WITH (FORCE)`).simple();
    await admin.close({ timeout: 5 });
  }
}

function makeCtx(sql: SQL, url: string, namespace: string): PostgresContext {
  return {
    sql,
    config: {
      url,
      namespace,
      brokerId: `relay-test-${namespace}`,
      brokerSessionId: `session-${namespace}`,
      poolSize: 2,
      leaseDurationMs: 30_000,
      pollIntervalMs: 25,
      statementTimeoutMs: 30_000,
      lockTimeoutMs: 5_000,
      idleTransactionTimeoutMs: 30_000,
      maxConcurrentOperations: 32,
      maxQueuedOperations: 64,
      maxSnapshotJobs: 10_000,
      maxSnapshotPayloadBytes: 16 * 1024 * 1024,
      maxCompletedPayloadBytes: 16 * 1024 * 1024,
      maxQueueEvents: 100,
      maxMetricDataPoints: 100,
      maxCompletedJobs: 100,
      maxJobResults: 100,
    } as ResolvedPostgresStorageConfig,
  };
}

describe.skipIf(!postgresUrl)('PostgreSQL Schema v31 HA Relay & PostgresRelayHub', () => {
  test('upgrades v30 -> v31 cleanly and repairs dropped Relay tables/sequence drift', async () => {
    expect(POSTGRES_SCHEMA_VERSION).toBe(31);
    await withIsolatedDatabase(async (sql, url) => {
      const ctx = makeCtx(sql, url, 'mig-relay');
      await initializePostgresSchema(ctx);

      const initialTables = await sql<{ name: string }[]>`
        SELECT tablename AS name
        FROM pg_tables
        WHERE schemaname = current_schema()
          AND tablename LIKE 'bunqueue_relay_%'
        ORDER BY tablename
      `;
      expect(initialTables.map((r) => r.name)).toEqual([
        'bunqueue_relay_inbox',
        'bunqueue_relay_nodes',
        'bunqueue_relay_retained',
        'bunqueue_relay_subscriptions',
      ]);

      // Simulate v30 database without Relay tables or sequence
      await sql
        .unsafe(
          `
          DELETE FROM bunqueue_schema_migrations WHERE version >= 31;
          INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
          VALUES (30, 1000, 30) ON CONFLICT (version) DO NOTHING;
          DROP TABLE IF EXISTS bunqueue_relay_inbox;
          DROP TABLE IF EXISTS bunqueue_relay_retained;
          DROP TABLE IF EXISTS bunqueue_relay_subscriptions;
          DROP TABLE IF EXISTS bunqueue_relay_nodes;
          DROP SEQUENCE IF EXISTS bunqueue_relay_mid_seq;
        `
        )
        .simple();

      await initializePostgresSchema(ctx);
      const [ver] = await sql<{ version: number }[]>`
        SELECT MAX(version) AS version FROM bunqueue_schema_migrations
      `;
      expect(Number(ver.version)).toBe(31);

      // Drift check: drop one table while migration row stays at 31 -> must repair automatically
      await sql.unsafe('DROP TABLE bunqueue_relay_inbox').simple();
      await initializePostgresSchema(ctx);
      const [repaired] = await sql<{ exists: boolean }[]>`
        SELECT to_regclass('bunqueue_relay_inbox') IS NOT NULL AS exists
      `;
      expect(repaired.exists).toBe(true);
    });
  }, 30_000);

  test('delivers cross-broker publish/subscribe via PostgresRelayHub with zero loss and exact endpoint deduplication', async () => {
    await withIsolatedDatabase(async (_sql, url) => {
      const brokerA = new PostgresQueueStore({
        url,
        namespace: 'ha-cluster',
        brokerId: 'broker-a',
        poolSize: 4,
      });
      const brokerB = new PostgresQueueStore({
        url,
        namespace: 'ha-cluster',
        brokerId: 'broker-b',
        poolSize: 4,
      });
      const hubB = new PostgresRelayHub(brokerB.context);
      try {
        await brokerA.initialize();
        await brokerB.initialize();

        await brokerB.relayRegisterNode('app', 'node-b', { name: 'sub-node' }, 30_000, 100);
        await brokerB.relaySubscribe('app', 'node-b', 'ep-1', 'orders.*');
        await brokerB.relaySubscribe('app', 'node-b', 'ep-1', 'orders.created');
        await brokerB.relaySubscribe('app', 'node-b', 'ep-2', 'orders.>');

        // Publish one message BEFORE hub subscribes to verify initial drain + zero duplication
        const prePub = await brokerA.relayPublish('app', 'orders.created', '{"seq":0}', {
          retainMs: 0,
          maxSize: 1024,
        });
        expect(prePub.nodes).toBe(1);
        expect(prePub.endpoints).toBe(2);

        const delivered: RelayInboxEntry[] = [];
        const { initialEntries, unsubscribe } = await hubB.subscribeNode(
          'app',
          'node-b',
          (entry) => {
            delivered.push(entry);
          }
        );
        expect(initialEntries).toHaveLength(1);
        expect(delivered).toHaveLength(1);
        expect(delivered[0].mid).toBe(prePub.mid);
        expect(delivered[0].endpointIds).toEqual(['ep-1', 'ep-2']);

        // Publish live messages from Broker A -> Broker B hub receives via LISTEN/NOTIFY
        const pub1 = await brokerA.relayPublish('app', 'orders.item.shipped', '{"seq":1}', {
          retainMs: 0,
          maxSize: 1024,
        });
        const pub2 = await brokerA.relayPublish('app', 'orders.cancelled', '{"seq":2}', {
          retainMs: 0,
          maxSize: 1024,
        });
        expect(pub1.mid > prePub.mid).toBe(true);
        expect(pub2.mid > pub1.mid).toBe(true);

        const gotAll = await eventually(() => delivered.length >= 3, 5_000);
        expect(gotAll).toBe(true);
        expect(delivered.map((e) => [e.seq, e.topic, e.endpointIds])).toEqual([
          [1, 'orders.created', ['ep-1', 'ep-2']],
          [2, 'orders.item.shipped', ['ep-2']],
          [3, 'orders.cancelled', ['ep-1', 'ep-2']],
        ]);

        // Ack inbox entries and verify backlog drops to 0
        const acked = await brokerB.relayAckInbox('app', 'node-b', 3);
        expect(acked).toBe(3);
        expect(await brokerB.relayReadInbox('app', 'node-b')).toEqual([]);
        const hb = await brokerB.relayHeartbeatNode('app', 'node-b', 30_000);
        expect(hb.backlog).toBe(0);
        expect(hb.dropped).toBe(0);

        unsubscribe();
      } finally {
        await Promise.allSettled([hubB.close(), brokerA.close(), brokerB.close()]);
      }
    });
  }, 30_000);

  test('enforces retained messages, expiry, inbox trimming/dropped counter, and atomic expired node sweep', async () => {
    await withIsolatedDatabase(async (_sql, url) => {
      const storeA = new PostgresQueueStore({
        url,
        namespace: 'ha-life',
        brokerId: 'broker-a',
        poolSize: 4,
      });
      const storeB = new PostgresQueueStore({
        url,
        namespace: 'ha-life',
        brokerId: 'broker-b',
        poolSize: 4,
      });
      try {
        await storeA.initialize();
        await storeB.initialize();

        // Retained exact-only delivery & expiry
        const retPub = await storeA.relayPublish('svc', 'cfg.theme', '{"dark":true}', {
          retainMs: 120,
          maxSize: 1024,
        });
        await storeA.relayRegisterNode('svc', 'n-cap', { name: 'capped' }, 30_000, 3);
        expect(await storeA.relaySubscribe('svc', 'n-cap', 'ep-w', 'cfg.*')).toBeNull();
        expect(await storeA.relaySubscribe('svc', 'n-cap', 'ep-e', 'cfg.theme')).toEqual({
          mid: retPub.mid,
          ts: expect.any(Number),
          data: '{"dark":true}',
        });

        await Bun.sleep(160);
        expect(await storeA.relaySubscribe('svc', 'n-cap', 'ep-late', 'cfg.theme')).toBeNull();
        expect(await storeA.relayDeleteRetained('svc', 'cfg.theme')).toBe(false);

        // Concurrent publishes overflowing inboxMaxLength = 3 across 2 brokers
        await storeA.relaySubscribe('svc', 'n-cap', 'ep-stream', 'stream.>');
        await Promise.all([
          storeA.relayPublish('svc', 'stream.1', '"1"', { retainMs: 0, maxSize: 1024 }),
          storeB.relayPublish('svc', 'stream.2', '"2"', { retainMs: 0, maxSize: 1024 }),
          storeA.relayPublish('svc', 'stream.3', '"3"', { retainMs: 0, maxSize: 1024 }),
          storeB.relayPublish('svc', 'stream.4', '"4"', { retainMs: 0, maxSize: 1024 }),
          storeA.relayPublish('svc', 'stream.5', '"5"', { retainMs: 0, maxSize: 1024 }),
        ]);

        const unread = await storeA.relayReadInbox('svc', 'n-cap');
        expect(unread).toHaveLength(3);
        expect(unread.map((e) => e.seq)).toEqual([3, 4, 5]);
        const hb = await storeA.relayHeartbeatNode('svc', 'n-cap', 30_000);
        expect(hb.backlog).toBe(3);
        expect(hb.dropped).toBe(2);

        // Short-lived node expires -> listed without lastHeartbeat before sweep, removed on sweep
        await storeA.relayRegisterNode('svc', 'n-short', { name: 'ephemeral' }, 80, 10);
        await storeA.relayHeartbeatNode('svc', 'n-short', 80);
        await storeA.relaySubscribe('svc', 'n-short', 'ep-s', 'ping.>');
        await Bun.sleep(130);

        const beforeSweep = await storeA.relayGetNodes('svc');
        const expiredState = beforeSweep.find((n) => n.id === 'n-short');
        expect(expiredState).toBeDefined();
        expect('lastHeartbeat' in expiredState!).toBe(false);

        const deadPub = await storeA.relayPublish('svc', 'ping.hello', '"hi"', {
          retainMs: 0,
          maxSize: 1024,
        });
        expect(deadPub.nodes).toBe(0);

        const swept = await storeB.relaySweepExpiredNodes('svc');
        expect(swept).toEqual(['n-short']);
        try {
          await storeA.relayHeartbeatNode('svc', 'n-short', 1_000);
          throw new Error('Expected NodeNotRegistered');
        } catch (err) {
          expect(err).toBeInstanceOf(RelayError);
          expect((err as RelayError).code).toBe(RelayErrorCode.NodeNotRegistered);
        }
      } finally {
        await Promise.allSettled([storeA.close(), storeB.close()]);
      }
    });
  }, 30_000);

  test('executes all 6 admin queries with exact ordering, inclusive slicing, and namespace isolation', async () => {
    await withIsolatedDatabase(async (_sql, url) => {
      const store1 = new PostgresQueueStore({
        url,
        namespace: 'cluster-1',
        brokerId: 'b1',
        poolSize: 2,
      });
      const store2 = new PostgresQueueStore({
        url,
        namespace: 'cluster-2',
        brokerId: 'b2',
        poolSize: 2,
      });
      try {
        await store1.initialize();
        await store2.initialize();

        await store1.relayRegisterNode('prod', 'node-b', { name: 'b' }, 30_000, 50);
        await Bun.sleep(5);
        await store1.relayRegisterNode('prod', 'node-a', { name: 'a' }, 30_000, 50);
        await store1.relayRegisterNode('alpha', 'n-alpha', {}, 30_000, 50);
        await store2.relayRegisterNode('prod', 'other-cluster-node', {}, 30_000, 50);

        await store1.relaySubscribe('prod', 'node-b', 'ep-2', 'b.topic');
        await store1.relaySubscribe('prod', 'node-a', 'ep-1', 'z.topic');
        await store1.relaySubscribe('prod', 'node-a', 'ep-1', 'a.topic');
        await store1.relaySubscribe('prod', 'node-b', 'ep-1', 'a.topic');

        await store1.relayPublish('prod', 't.late', '"late"', { retainMs: 60_000, maxSize: 1024 });
        await store1.relayPublish('prod', 't.soon', '"soon"', { retainMs: 5_000, maxSize: 1024 });
        await store1.relayPublish('retained-ns', 'k.1', '"v"', { retainMs: 30_000, maxSize: 1024 });

        expect(await store1.relayGetCounts('prod')).toEqual({
          nodes: 2,
          subscriptions: 4,
          patterns: 3,
          retained: 2,
        });
        expect((await store1.relayGetNodes('prod')).map((n) => n.id)).toEqual(['node-b', 'node-a']);
        expect((await store1.relayGetNodes('prod', 1, 1)).map((n) => n.id)).toEqual(['node-a']);

        expect(await store1.relayGetSubscriptions('prod')).toEqual([
          { nodeId: 'node-a', endpointId: 'ep-1', pattern: 'a.topic' },
          { nodeId: 'node-a', endpointId: 'ep-1', pattern: 'z.topic' },
          { nodeId: 'node-b', endpointId: 'ep-1', pattern: 'a.topic' },
          { nodeId: 'node-b', endpointId: 'ep-2', pattern: 'b.topic' },
        ]);
        expect(await store1.relayGetSubscriptions('prod', { nodeId: 'node-a' }, 0, 0)).toEqual([
          { nodeId: 'node-a', endpointId: 'ep-1', pattern: 'a.topic' },
        ]);
        expect(await store1.relayGetSubscriptions('prod', { pattern: 'a.topic' })).toEqual([
          { nodeId: 'node-a', endpointId: 'ep-1', pattern: 'a.topic' },
          { nodeId: 'node-b', endpointId: 'ep-1', pattern: 'a.topic' },
        ]);

        expect(await store1.relayGetPatterns('prod')).toEqual([
          { pattern: 'a.topic', subscriptions: 2 },
          { pattern: 'b.topic', subscriptions: 1 },
          { pattern: 'z.topic', subscriptions: 1 },
        ]);
        expect(await store1.relayGetPatterns('prod', 0, 1)).toEqual([
          { pattern: 'a.topic', subscriptions: 2 },
          { pattern: 'b.topic', subscriptions: 1 },
        ]);

        expect((await store1.relayGetRetained('prod')).map((r) => r.topic)).toEqual([
          't.soon',
          't.late',
        ]);
        expect((await store1.relayGetRetained('prod', 0, 0)).map((r) => r.topic)).toEqual([
          't.soon',
        ]);

        expect(await store1.relayGetNamespaces()).toEqual(['alpha', 'prod', 'retained-ns']);
        expect(await store2.relayGetNamespaces()).toEqual(['prod']);
      } finally {
        await Promise.allSettled([store1.close(), store2.close()]);
      }
    });
  }, 30_000);

  test('#1: publishPostgresRelay falls back to broadcast pg_notify when payload exceeds 7500 UTF-8 bytes (<200 nodes)', async () => {
    await withIsolatedDatabase(async (_sql, url) => {
      const store = new PostgresQueueStore({
        url,
        namespace: 'ha-notify-cap',
        brokerId: 'b1',
        poolSize: 4,
      });
      const hub = new PostgresRelayHub(store.context);
      try {
        await store.initialize();
        // 40 nodes x 220-char IDs = > 9,000 bytes JSON, yet 40 <= 200 MAX_NOTIFY_NODES!
        const nodeIds: string[] = [];
        for (let i = 0; i < 40; i++) {
          const id = `node-${String(i).padStart(3, '0')}-${'x'.repeat(210)}`;
          nodeIds.push(id);
          await store.relayRegisterNode('big-ns', id, {}, 30_000, 10);
          await store.relaySubscribe('big-ns', id, 'ep1', 'big.>');
        }
        const received: RelayInboxEntry[] = [];
        const { unsubscribe } = await hub.subscribeNode('big-ns', nodeIds[0], (entry) => {
          received.push(entry);
        });
        const pub = await store.relayPublish('big-ns', 'big.event', '{"ok":true}', {
          retainMs: 0,
          maxSize: 1024,
        });
        expect(pub.nodes).toBe(40);
        expect(await eventually(() => received.length === 1, 3_000)).toBe(true);
        expect(received[0].mid).toBe(pub.mid);

        // Verify payload size fallback tiers including oversized relayNamespace -> { namespace, broadcast: true }
        const overRelayNs = buildRelayNotifyPayload(
          'ha-notify-cap',
          'r'.repeat(7_600),
          ['n1'],
          '1-1'
        );
        expect(JSON.parse(overRelayNs)).toEqual({ namespace: 'ha-notify-cap', broadcast: true });
        expect(Buffer.byteLength(overRelayNs, 'utf8')).toBeLessThanOrEqual(7_500);

        // Verify PostgresRelayHub handles { namespace, broadcast: true } cleanly
        await store.context.sql`
          INSERT INTO bunqueue_relay_inbox (namespace, relay_namespace, node_id, seq, mid, topic, data, ts, endpoint_ids)
          VALUES ('ha-notify-cap', 'big-ns', ${nodeIds[0]}, 2, '999999999999999-000000000002', 'big.manual', '"m"', 2000, ARRAY['ep1']::text[])
        `;
        await store.context.sql`
          SELECT pg_notify(${POSTGRES_RELAY_CHANNEL}, ${JSON.stringify({ namespace: 'ha-notify-cap', broadcast: true })})
        `;
        expect(await eventually(() => received.length === 2, 3_000)).toBe(true);
        expect(received[1].seq).toBe(2);
        unsubscribe();
      } finally {
        await Promise.allSettled([hub.close(), store.close()]);
      }
    });
  }, 30_000);

  test('#2: registerPostgresRelayNode and unregisterPostgresRelayNode lock node row BEFORE deleting child rows', async () => {
    await withIsolatedDatabase(async (sql, url) => {
      const store = new PostgresQueueStore({
        url,
        namespace: 'ha-lock-race',
        brokerId: 'b1',
        poolSize: 4,
      });
      try {
        await store.initialize();
        await store.relayRegisterNode('race', 'n1', {}, 30_000, 50);
        await store.relaySubscribe('race', 'n1', 'ep-init', 'x.>');

        // Part A: hold FOR UPDATE on node row while inserting seq=1 inbox row, start register concurrently
        let releaseHold1!: () => void;
        const hold1 = new Promise<void>((r) => {
          releaseHold1 = r;
        });
        let locked1!: () => void;
        const waitLocked1 = new Promise<void>((r) => {
          locked1 = r;
        });
        const tx1 = sql.begin(async (tx) => {
          await tx`
            SELECT next_seq FROM bunqueue_relay_nodes
            WHERE namespace = 'ha-lock-race' AND relay_namespace = 'race' AND node_id = 'n1'
            FOR UPDATE
          `;
          await tx`
            INSERT INTO bunqueue_relay_inbox (namespace, relay_namespace, node_id, seq, mid, topic, data, ts, endpoint_ids)
            VALUES ('ha-lock-race', 'race', 'n1', 1, '000000000001000-000000000001', 'x.a', '"1"', 1000, ARRAY['ep-init']::text[])
          `;
          await tx`
            UPDATE bunqueue_relay_nodes SET next_seq = 2
            WHERE namespace = 'ha-lock-race' AND relay_namespace = 'race' AND node_id = 'n1'
          `;
          locked1();
          await hold1;
        });
        await waitLocked1;

        const reregP = store.relayRegisterNode('race', 'n1', { name: 'reborn' }, 30_000, 50);
        await Bun.sleep(60);
        releaseHold1();
        await tx1;
        await reregP;

        // Post-reregistration inbox MUST be empty and next publish MUST succeed (no 23505!)
        expect(await store.relayReadInbox('race', 'n1')).toEqual([]);
        await store.relaySubscribe('race', 'n1', 'ep-new', 'x.>');
        const pub = await store.relayPublish('race', 'x.after', '"ok"', {
          retainMs: 0,
          maxSize: 1024,
        });
        expect(pub.nodes).toBe(1);
        expect((await store.relayReadInbox('race', 'n1')).map((e) => e.seq)).toEqual([1]);

        // Part B: hold FOR UPDATE on node row while inserting child sub/inbox rows, start unregister concurrently
        let releaseHold2!: () => void;
        const hold2 = new Promise<void>((r) => {
          releaseHold2 = r;
        });
        let locked2!: () => void;
        const waitLocked2 = new Promise<void>((r) => {
          locked2 = r;
        });
        const tx2 = sql.begin(async (tx) => {
          await tx`
            SELECT 1 FROM bunqueue_relay_nodes
            WHERE namespace = 'ha-lock-race' AND relay_namespace = 'race' AND node_id = 'n1'
            FOR UPDATE
          `;
          await tx`
            INSERT INTO bunqueue_relay_subscriptions (namespace, relay_namespace, node_id, endpoint_id, pattern)
            VALUES ('ha-lock-race', 'race', 'n1', 'ep-concurrent', 'y.>')
            ON CONFLICT DO NOTHING
          `;
          await tx`
            INSERT INTO bunqueue_relay_inbox (namespace, relay_namespace, node_id, seq, mid, topic, data, ts, endpoint_ids)
            VALUES ('ha-lock-race', 'race', 'n1', 2, '000000000001001-000000000002', 'y.a', '"2"', 1001, ARRAY['ep-concurrent']::text[])
          `;
          locked2();
          await hold2;
        });
        await waitLocked2;

        const unregP = store.relayUnregisterNode('race', 'n1');
        await Bun.sleep(60);
        releaseHold2();
        await tx2;
        expect(await unregP).toBe(true);

        const [orphans] = await sql<Array<{ subs: string; inbox: string }>>`
          SELECT
            (SELECT COUNT(*) FROM bunqueue_relay_subscriptions
             WHERE namespace = 'ha-lock-race' AND relay_namespace = 'race' AND node_id = 'n1') AS subs,
            (SELECT COUNT(*) FROM bunqueue_relay_inbox
             WHERE namespace = 'ha-lock-race' AND relay_namespace = 'race' AND node_id = 'n1') AS inbox
        `;
        expect(Number(orphans.subs)).toBe(0);
        expect(Number(orphans.inbox)).toBe(0);
      } finally {
        await store.close();
      }
    });
  }, 30_000);

  test('#14 & #29: PG Relay validates numeric inputs and PostgresRelayHub stops polling unregistered nodes', async () => {
    await withIsolatedDatabase(async (_sql, url) => {
      const store = new PostgresQueueStore({
        url,
        namespace: 'ha-val-hub',
        brokerId: 'b1',
        poolSize: 4,
      });
      const hub = new PostgresRelayHub(store.context);
      try {
        await store.initialize();
        await store.relayRegisterNode('v', 'n1', {}, 30_000, 10);

        await expect(
          store.relayRegisterNode('v', 'n-big', {}, 30_000, 2_147_483_648)
        ).rejects.toThrow(RangeError);
        await expect(store.relayReadInbox('v', 'n1', -1)).rejects.toThrow(RangeError);
        await expect(store.relayReadInbox('v', 'n1', 0, 0)).rejects.toThrow(RangeError);
        await expect(store.relayAckInbox('v', 'n1', -1)).rejects.toThrow(RangeError);
        await expect(store.relayGetNodes('v', Number.NaN, -1)).rejects.toThrow(RangeError);
        await expect(store.relayGetPatterns('v', 0, 1.5)).rejects.toThrow(RangeError);

        // #29: Hub detects unregistered node on fallback poll and stops polling cleanly
        let removedCalled = false;
        await hub.subscribeNode('v', 'n1', () => undefined, {
          onNodeRemoved: () => {
            removedCalled = true;
          },
        });
        await store.relayUnregisterNode('v', 'n1');
        expect(await eventually(() => removedCalled, 3_000)).toBe(true);

        // #29: sweepAllPostgresRelayExpiredNodes skips sql.begin when idle, sweeps multi-ns when expired
        let beginCount = 0;
        const origBegin = store.context.sql.begin.bind(store.context.sql);
        (store.context.sql as unknown as { begin: typeof origBegin }).begin = ((
          ...args: Parameters<typeof origBegin>
        ) => {
          beginCount++;
          return origBegin(...args);
        }) as typeof origBegin;
        try {
          expect(await sweepAllPostgresRelayExpiredNodes(store.context)).toBe(0);
          expect(beginCount).toBe(0);

          await store.relayRegisterNode('ns-a', 'exp-a', {}, 40, 10);
          await store.relayRegisterNode('ns-b', 'exp-b', {}, 40, 10);
          await store.relayRegisterNode('ns-b', 'live-b', {}, 30_000, 10);
          await store.relayPublish('ns-a', 'ret.exp', '"x"', { retainMs: 40, maxSize: 1024 });
          await store.relayPublish('ns-b', 'ret.live', '"y"', { retainMs: 30_000, maxSize: 1024 });
          await Bun.sleep(80);

          const sweptTotal = await sweepAllPostgresRelayExpiredNodes(store.context);
          expect(sweptTotal).toBe(3); // exp-a, exp-b, ret.exp
          expect(await store.relayGetNodes('ns-a')).toEqual([]);
          expect((await store.relayGetNodes('ns-b')).map((n) => n.id)).toEqual(['live-b']);
          expect(await store.relayGetRetained('ns-a')).toEqual([]);
          expect((await store.relayGetRetained('ns-b')).map((r) => r.topic)).toEqual(['ret.live']);
        } finally {
          (store.context.sql as unknown as { begin: typeof origBegin }).begin = origBegin;
        }
      } finally {
        await Promise.allSettled([hub.close(), store.close()]);
      }
    });
  }, 30_000);
});
