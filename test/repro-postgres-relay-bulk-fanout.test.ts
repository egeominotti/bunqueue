/**
 * PostgreSQL v31 HA Relay bulk fanout regression suite:
 * - Exercises 1->12 fanout across heterogeneous inboxMaxLength caps (1, 2, 3, 5, 50)
 *   verifying exact seq progression, overflow trimming (including maxLen=1 edge case),
 *   exact dropped counters, ASCII-sorted deduplicated endpointIds, expired-node filtering,
 *   cross-broker LISTEN/NOTIFY wakeups, and deadlock-free concurrent multi-broker fanout.
 */

import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import type { RelayInboxEntry } from '../src/domain/types/relay';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { PostgresRelayHub } from '../src/infrastructure/persistence/postgres/relayHub';
import { eventually } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

async function withIsolatedDatabase(run: (sql: SQL, url: string) => Promise<void>) {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_relay_bulk_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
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

describe.skipIf(!postgresUrl)('PostgreSQL v31 HA Relay O(1) bulk fanout', () => {
  test('1->12 fanout enforces mixed inboxMaxLength (1,2,3,5,50), dropped counters, deduped endpoints, and NOTIFY', async () => {
    await withIsolatedDatabase(async (_sql, url) => {
      const storeA = new PostgresQueueStore({
        url,
        namespace: 'relay-bulk',
        brokerId: 'broker-a',
        poolSize: 4,
      });
      const storeB = new PostgresQueueStore({
        url,
        namespace: 'relay-bulk',
        brokerId: 'broker-b',
        poolSize: 4,
      });
      const hubB = new PostgresRelayHub(storeB.context);
      try {
        await Promise.all([storeA.initialize(), storeB.initialize()]);

        const specs = [
          { id: 'n-01-cap1', maxLen: 1 },
          { id: 'n-02-cap2', maxLen: 2 },
          { id: 'n-03-cap3', maxLen: 3 },
          { id: 'n-04-cap5', maxLen: 5 },
          ...Array.from({ length: 8 }, (_, idx) => ({
            id: `n-${String(idx + 5).padStart(2, '0')}-cap50`,
            maxLen: 50,
          })),
        ];

        for (const spec of specs) {
          await storeA.relayRegisterNode('fan', spec.id, { name: spec.id }, 30_000, spec.maxLen);
          // Overlapping wildcards + exact pattern on ep-z and ep-a to verify ASCII sort & deduplication
          await storeA.relaySubscribe('fan', spec.id, 'ep-z', 'orders.*');
          await storeA.relaySubscribe('fan', spec.id, 'ep-a', 'orders.>');
          await storeA.relaySubscribe('fan', spec.id, 'ep-a', 'orders.created');
        }

        // Also register a short-lived node that expires before publish -> must receive 0 rows
        await storeA.relayRegisterNode('fan', 'n-99-expired', {}, 60, 10);
        await storeA.relaySubscribe('fan', 'n-99-expired', 'ep-dead', 'orders.>');
        await Bun.sleep(100);

        const notifiedCap1: RelayInboxEntry[] = [];
        const notifiedCap50: RelayInboxEntry[] = [];
        const sub1 = await hubB.subscribeNode('fan', 'n-01-cap1', (e) => {
          notifiedCap1.push(e);
        });
        const sub50 = await hubB.subscribeNode('fan', 'n-12-cap50', (e) => {
          notifiedCap50.push(e);
        });

        for (let i = 1; i <= 6; i++) {
          const pub = await storeA.relayPublish('fan', 'orders.created', JSON.stringify({ i }), {
            retainMs: i === 6 ? 30_000 : 0,
            maxSize: 4096,
          });
          expect(pub.nodes).toBe(12);
          expect(pub.endpoints).toBe(24);
        }

        // Verify heterogeneous overflow trimming & exact dropped counters
        const cap1Inbox = await storeA.relayReadInbox('fan', 'n-01-cap1');
        expect(cap1Inbox.map((e) => e.seq)).toEqual([6]);
        expect(cap1Inbox[0].endpointIds).toEqual(['ep-a', 'ep-z']);
        expect(await storeA.relayHeartbeatNode('fan', 'n-01-cap1', 30_000)).toMatchObject({
          backlog: 1,
          dropped: 5,
        });

        const cap2Inbox = await storeA.relayReadInbox('fan', 'n-02-cap2');
        expect(cap2Inbox.map((e) => e.seq)).toEqual([5, 6]);
        expect(await storeA.relayHeartbeatNode('fan', 'n-02-cap2', 30_000)).toMatchObject({
          backlog: 2,
          dropped: 4,
        });

        const cap3Inbox = await storeA.relayReadInbox('fan', 'n-03-cap3');
        expect(cap3Inbox.map((e) => e.seq)).toEqual([4, 5, 6]);
        expect(await storeA.relayHeartbeatNode('fan', 'n-03-cap3', 30_000)).toMatchObject({
          backlog: 3,
          dropped: 3,
        });

        const cap5Inbox = await storeA.relayReadInbox('fan', 'n-04-cap5');
        expect(cap5Inbox.map((e) => e.seq)).toEqual([2, 3, 4, 5, 6]);
        expect(await storeA.relayHeartbeatNode('fan', 'n-04-cap5', 30_000)).toMatchObject({
          backlog: 5,
          dropped: 1,
        });

        for (let idx = 5; idx <= 12; idx++) {
          const id = `n-${String(idx).padStart(2, '0')}-cap50`;
          const inbox = await storeA.relayReadInbox('fan', id);
          expect(inbox.map((e) => e.seq)).toEqual([1, 2, 3, 4, 5, 6]);
          expect(inbox[5].endpointIds).toEqual(['ep-a', 'ep-z']);
          expect(await storeA.relayHeartbeatNode('fan', id, 30_000)).toMatchObject({
            backlog: 6,
            dropped: 0,
          });
        }

        // Expired node received zero rows
        expect(await storeA.relayReadInbox('fan', 'n-99-expired')).toEqual([]);

        // Cross-broker LISTEN/NOTIFY delivered live entries to Broker B hub
        expect(await eventually(() => notifiedCap50.length === 6, 5_000)).toBe(true);
        expect(await eventually(() => notifiedCap1.some((e) => e.seq === 6), 5_000)).toBe(true);

        // Partial ack on n-03-cap3 then one more publish: backlog goes 3->1->2 (no overflow!)
        expect(await storeA.relayAckInbox('fan', 'n-03-cap3', 5)).toBe(2);
        await storeA.relayPublish('fan', 'orders.created', JSON.stringify({ i: 7 }), {
          retainMs: 0,
          maxSize: 4096,
        });
        expect((await storeA.relayReadInbox('fan', 'n-03-cap3')).map((e) => e.seq)).toEqual([6, 7]);
        expect(await storeA.relayHeartbeatNode('fan', 'n-03-cap3', 30_000)).toMatchObject({
          backlog: 2,
          dropped: 3,
        });

        sub1.unsubscribe();
        sub50.unsubscribe();
      } finally {
        await Promise.allSettled([hubB.close(), storeA.close(), storeB.close()]);
      }
    });
  }, 30_000);

  test('concurrent 2-broker fanout into 8 shared capped nodes is deadlock-free with exact seq/dropped', async () => {
    await withIsolatedDatabase(async (_sql, url) => {
      const storeA = new PostgresQueueStore({
        url,
        namespace: 'relay-conc',
        brokerId: 'broker-a',
        poolSize: 4,
      });
      const storeB = new PostgresQueueStore({
        url,
        namespace: 'relay-conc',
        brokerId: 'broker-b',
        poolSize: 4,
      });
      try {
        await Promise.all([storeA.initialize(), storeB.initialize()]);

        const nodeIds = Array.from({ length: 8 }, (_, i) => `conc-node-${i}`);
        for (const id of nodeIds) {
          await storeA.relayRegisterNode('conc', id, {}, 30_000, 3);
          await storeA.relaySubscribe('conc', id, 'ep-1', 'tick.>');
        }

        const totalPublishes = 20;
        await Promise.all(
          Array.from({ length: totalPublishes }, (_, i) =>
            (i % 2 === 0 ? storeA : storeB).relayPublish(
              'conc',
              `tick.${i}`,
              JSON.stringify({ i }),
              {
                retainMs: 0,
                maxSize: 1024,
              }
            )
          )
        );

        for (const id of nodeIds) {
          const inbox = await storeA.relayReadInbox('conc', id);
          expect(inbox.map((e) => e.seq)).toEqual([18, 19, 20]);
          const hb = await storeA.relayHeartbeatNode('conc', id, 30_000);
          expect(hb.backlog).toBe(3);
          expect(hb.dropped).toBe(17);
        }
      } finally {
        await Promise.allSettled([storeA.close(), storeB.close()]);
      }
    });
  }, 30_000);
});
