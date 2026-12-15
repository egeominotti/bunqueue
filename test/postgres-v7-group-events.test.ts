/**
 * PostgreSQL 2-broker HA fanout for QueueEvents 'groups:paused' and 'groups:resumed':
 * - Broker A pauses/resumes a group -> Broker B's unfiltered & filtered QueueEvents receive it once
 * - Idempotent repeat pauseGroup/resumeGroup and resuming a never-paused group emit ZERO duplicates
 * - Concurrent pauseGroup across Broker A and Broker B emits exactly ONE event
 * - Numeric groupId normalized to string
 * - Cross-broker resumeGroup wakes waiting pulls on Broker B
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { Queue, QueueEvents, type GroupsPausedEvent, type GroupsResumedEvent } from '../src/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const ns = `test-pg-v7-ge-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 10_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)('PostgreSQL HA QueueEvents groups:paused and groups:resumed', () => {
  test('fans out groups:paused and groups:resumed from Broker A to Broker B without duplicates and wakes waiting pulls', async () => {
    const ns = nextNamespace('ha-fanout');
    const brokerA = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-v7-ge-broker-a',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    const brokerB = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-v7-ge-broker-b',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);

    const srvA = createTcpServer(brokerA, { hostname: '127.0.0.1', port: 0 });
    const srvB = createTcpServer(brokerB, { hostname: '127.0.0.1', port: 0 });
    const connA = { host: '127.0.0.1', port: srvA.server.port, pingInterval: 0, poolSize: 2 };
    const connB = { host: '127.0.0.1', port: srvB.server.port, pingInterval: 0, poolSize: 2 };

    const queueName = 'pg-v7-group-events';
    const otherQueueName = 'pg-v7-group-events-other';

    const queueA = new Queue<{ label: string }>(queueName, {
      embedded: false,
      connection: connA,
      autoBatch: { enabled: false },
    });
    const queueB = new Queue<{ label: string }>(queueName, {
      embedded: false,
      connection: connB,
      autoBatch: { enabled: false },
    });
    const eventsB = new QueueEvents(queueName, {
      embedded: false,
      connection: connB,
    });
    const filteredEventsB = new QueueEvents(queueName, {
      embedded: false,
      connection: connB,
      eventTypes: ['groups:paused', 'groups:resumed'],
    });
    const otherQueueEventsB = new QueueEvents(otherQueueName, {
      embedded: false,
      connection: connB,
      eventTypes: ['groups:paused', 'groups:resumed'],
    });

    try {
      await Promise.all([
        eventsB.waitUntilReady(),
        filteredEventsB.waitUntilReady(),
        otherQueueEventsB.waitUntilReady(),
      ]);

      const unfilteredPaused: Array<{ data: GroupsPausedEvent; id?: string }> = [];
      const unfilteredResumed: Array<{ data: GroupsResumedEvent; id?: string }> = [];
      const filteredPaused: GroupsPausedEvent[] = [];
      const filteredResumed: GroupsResumedEvent[] = [];
      const leakedFiltered: string[] = [];
      const otherQueueEvents: string[] = [];

      eventsB.on('groups:paused', (data, id) => unfilteredPaused.push({ data, id }));
      eventsB.on('groups:resumed', (data, id) => unfilteredResumed.push({ data, id }));
      filteredEventsB.on('groups:paused', (data) => filteredPaused.push(data));
      filteredEventsB.on('groups:resumed', (data) => filteredResumed.push(data));
      filteredEventsB.on('waiting', () => leakedFiltered.push('waiting'));
      filteredEventsB.on('added', () => leakedFiltered.push('added'));
      filteredEventsB.on('active', () => leakedFiltered.push('active'));
      otherQueueEventsB.on('groups:paused', (data) =>
        otherQueueEvents.push(`paused:${data.groupId}`)
      );
      otherQueueEventsB.on('groups:resumed', (data) =>
        otherQueueEvents.push(`resumed:${data.groupId}`)
      );

      // Resuming a never-paused group returns false and emits ZERO events
      expect(await queueA.resumeGroup('never-paused')).toBe(false);
      await Bun.sleep(100);
      expect(unfilteredResumed).toHaveLength(0);
      expect(filteredResumed).toHaveLength(0);

      // Broker A pauses 'tenant-1' -> Broker B receives groups:paused once
      expect(await queueA.pauseGroup('tenant-1')).toBe(true);
      await waitUntil(
        () => unfilteredPaused.length === 1 && filteredPaused.length === 1,
        'Broker B receives groups:paused for tenant-1'
      );
      expect(unfilteredPaused[0].data).toEqual({ groupId: 'tenant-1' });
      expect(unfilteredPaused[0].id).toMatch(/^\d+-\d+$/);
      expect(filteredPaused[0]).toEqual({ groupId: 'tenant-1' });

      // Idempotent repeat pauseGroup on Broker A and Broker B emits ZERO duplicates
      expect(await queueA.pauseGroup('tenant-1')).toBe(false);
      expect(await queueB.pauseGroup('tenant-1')).toBe(false);
      await Bun.sleep(120);
      expect(unfilteredPaused).toHaveLength(1);
      expect(filteredPaused).toHaveLength(1);

      // Add job to paused group on Broker A, start blocking pull on Broker B, then resume from Broker A
      await queueA.add('work', { label: 'after-resume' }, { group: { id: 'tenant-1' } });
      const waitingPull = brokerB.pullBatch(queueName, 1, 5_000, undefined, {
        affinity: 'tenant-1',
      });
      await Bun.sleep(80);

      expect(await queueA.resumeGroup('tenant-1')).toBe(true);
      const [claimed] = await waitingPull;
      expect(claimed).toBeDefined();
      expect((claimed.data as { label: string }).label).toBe('after-resume');

      await waitUntil(
        () => unfilteredResumed.length === 1 && filteredResumed.length === 1,
        'Broker B receives groups:resumed for tenant-1'
      );
      expect(unfilteredResumed[0].data).toEqual({ groupId: 'tenant-1' });
      expect(unfilteredResumed[0].id).toMatch(/^\d+-\d+$/);
      expect(filteredResumed[0]).toEqual({ groupId: 'tenant-1' });

      // Idempotent repeat resumeGroup emits ZERO duplicates
      expect(await queueA.resumeGroup('tenant-1')).toBe(false);
      expect(await queueB.resumeGroup('tenant-1')).toBe(false);
      await Bun.sleep(120);
      expect(unfilteredResumed).toHaveLength(1);
      expect(filteredResumed).toHaveLength(1);

      // Numeric groupId normalized to string and deduplicated against string ID
      expect(await queueA.pauseGroup(99)).toBe(true);
      expect(await queueB.pauseGroup('99')).toBe(false);
      await waitUntil(
        () => unfilteredPaused.length === 2 && filteredPaused.length === 2,
        'Broker B receives groups:paused for numeric 99'
      );
      expect(unfilteredPaused[1].data).toEqual({ groupId: '99' });
      expect(filteredPaused[1]).toEqual({ groupId: '99' });

      expect(await queueB.resumeGroup(99)).toBe(true);
      expect(await queueA.resumeGroup('99')).toBe(false);
      await waitUntil(
        () => unfilteredResumed.length === 2 && filteredResumed.length === 2,
        'Broker B receives groups:resumed for numeric 99'
      );
      expect(unfilteredResumed[1].data).toEqual({ groupId: '99' });
      expect(filteredResumed[1]).toEqual({ groupId: '99' });

      // Concurrent pauseGroup across Broker A and Broker B emits exactly ONE event
      const [aWon, bWon] = await Promise.all([
        queueA.pauseGroup('race-group'),
        queueB.pauseGroup('race-group'),
      ]);
      expect(Number(aWon) + Number(bWon)).toBe(1);
      await waitUntil(
        () => unfilteredPaused.length === 3 && filteredPaused.length === 3,
        'Broker B receives single groups:paused for concurrent race-group'
      );
      await Bun.sleep(120);
      expect(unfilteredPaused).toHaveLength(3);
      expect(filteredPaused).toHaveLength(3);
      expect(unfilteredPaused[2].data).toEqual({ groupId: 'race-group' });

      // Filtered subscriber received ZERO non-group events; other queue received ZERO events
      expect(leakedFiltered).toHaveLength(0);
      expect(otherQueueEvents).toHaveLength(0);
    } finally {
      eventsB.close();
      filteredEventsB.close();
      otherQueueEventsB.close();
      await queueA.disconnect();
      await queueB.disconnect();
      srvA.stop();
      srvB.stop();
      await Promise.all([brokerA.shutdownPostgres(), brokerB.shutdownPostgres()]);
    }
  }, 30_000);
});
