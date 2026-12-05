/**
 * Regression test for Proxmox Suite 3 finding:
 * Concurrent `Queue.add()` calls with `group.maxSize` under default `autoBatch: true`
 * must neither create phantom committed jobs in SQLite nor cause collateral rejection
 * of valid or unrelated concurrent adds; direct `addBulk()` exceeding `group.maxSize`
 * must reject atomically with zero partial prefix committed.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue } from '../src/client';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

interface Harness {
  dir: string;
  manager: QueueManager;
  tcp: TcpServer;
  port: number;
  queues: Queue[];
}

let active: Harness | null = null;

async function startTcpHarness(): Promise<Harness> {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-repro-maxsize-'));
  const manager = new QueueManager({ dataPath: join(dir, 'queue.sqlite') });
  const tcp = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  const port = tcp.server.port;
  active = { dir, manager, tcp, port, queues: [] };
  return active;
}

afterEach(async () => {
  if (!active) return;
  const h = active;
  active = null;
  for (const q of h.queues) {
    await q.close();
  }
  h.tcp.stop();
  h.manager.shutdown();
  rmSync(h.dir, { recursive: true, force: true });
});

describe('Queue.add autoBatch and pushJobBatch group.maxSize integrity', () => {
  test('50 concurrent Queue.add() with group.maxSize=10 under default autoBatch resolves 10, rejects 40, leaves 0 phantom jobs', async () => {
    const h = await startTcpHarness();
    const q = new Queue<{ i: number }>(`repro-cap-${crypto.randomUUID()}`, {
      embedded: false,
      connection: { host: '127.0.0.1', port: h.port },
    });
    h.queues.push(q);
    await q.waitUntilReady();

    const settled = await Promise.allSettled(
      Array.from({ length: 50 }, (_, i) =>
        q.add('cap', { i }, { group: { id: 'cap-g', maxSize: 10 } })
      )
    );
    const fulfilled = settled.filter((r) => r.status === 'fulfilled').length;
    const rejected = settled.filter((r) => r.status === 'rejected').length;
    const groupCount = await q.getGroupJobsCount('cap-g');
    const waitingCount = await q.getWaitingCount();

    expect(fulfilled).toBe(10);
    expect(rejected).toBe(40);
    expect(groupCount).toBe(10);
    expect(waitingCount).toBe(10);
  });

  test('overflowing group.maxSize adds never cause collateral rejection of unrelated concurrent Queue.add() calls', async () => {
    const h = await startTcpHarness();
    const q = new Queue<{ kind: string; i: number }>(`repro-collat-${crypto.randomUUID()}`, {
      embedded: false,
      connection: { host: '127.0.0.1', port: h.port },
    });
    h.queues.push(q);
    await q.waitUntilReady();

    await q.add('seed', { kind: 'seed', i: 0 }, { group: { id: 'full-g', maxSize: 2 } });
    await q.add('seed', { kind: 'seed', i: 1 }, { group: { id: 'full-g', maxSize: 2 } });

    const [overflowSettled, healthySettled] = await Promise.all([
      Promise.allSettled(
        Array.from({ length: 10 }, (_, i) =>
          q.add('overflow', { kind: 'overflow', i }, { group: { id: 'full-g', maxSize: 2 } })
        )
      ),
      Promise.allSettled(
        Array.from({ length: 10 }, (_, i) => q.add('healthy', { kind: 'healthy', i }))
      ),
    ]);

    expect(overflowSettled.every((r) => r.status === 'rejected')).toBe(true);
    expect(healthySettled.filter((r) => r.status === 'fulfilled').length).toBe(10);
    expect(await q.getGroupJobsCount('full-g')).toBe(2);
    expect(await q.getWaitingCount()).toBe(12);
  });

  test('defaultJobOptions.group.maxSize also enforces exact counts under default autoBatch', async () => {
    const h = await startTcpHarness();
    const q = new Queue<{ i: number }>(`repro-defcap-${crypto.randomUUID()}`, {
      embedded: false,
      connection: { host: '127.0.0.1', port: h.port },
      defaultJobOptions: { group: { id: 'def-g', maxSize: 3 } },
    });
    h.queues.push(q);
    await q.waitUntilReady();

    const settled = await Promise.allSettled(
      Array.from({ length: 12 }, (_, i) => q.add('item', { i }))
    );
    expect(settled.filter((r) => r.status === 'fulfilled').length).toBe(3);
    expect(settled.filter((r) => r.status === 'rejected').length).toBe(9);
    expect(await q.getGroupJobsCount('def-g')).toBe(3);
  });

  test('direct addBulk() exceeding group.maxSize rejects atomically with zero phantom prefix committed', async () => {
    const h = await startTcpHarness();
    const q = new Queue<{ i: number }>(`repro-bulkcap-${crypto.randomUUID()}`, {
      embedded: false,
      connection: { host: '127.0.0.1', port: h.port },
    });
    h.queues.push(q);
    await q.waitUntilReady();

    await q.add('s1', { i: 1 }, { group: { id: 'bulk-g', maxSize: 3 } });
    await q.add('s2', { i: 2 }, { group: { id: 'bulk-g', maxSize: 3 } });

    await expect(
      q.addBulk([
        { name: 'b3', data: { i: 3 }, opts: { group: { id: 'bulk-g', maxSize: 3 } } },
        { name: 'b4', data: { i: 4 }, opts: { group: { id: 'bulk-g', maxSize: 3 } } },
        { name: 'b5', data: { i: 5 }, opts: { group: { id: 'bulk-g', maxSize: 3 } } },
      ])
    ).rejects.toThrow(/maximum size of 3/);

    expect(await q.getGroupJobsCount('bulk-g')).toBe(2);
    expect(await q.getWaitingCount()).toBe(2);
  });

  test('single-job Queue.add() cross-group dedup.replace cannot bypass group.maxSize', async () => {
    const h = await startTcpHarness();
    const q = new Queue<{ tag: string }>(`repro-cross-rep-${crypto.randomUUID()}`, {
      embedded: false,
      connection: { host: '127.0.0.1', port: h.port },
    });
    h.queues.push(q);
    await q.waitUntilReady();

    await q.add('in-gA', { tag: 'a' }, { group: { id: 'gA' }, deduplication: { id: 'cross-k' } });
    await q.add('in-gB', { tag: 'b' }, { group: { id: 'gB', maxSize: 1 } });

    await expect(
      q.add(
        'move-to-gB',
        { tag: 'moved' },
        { group: { id: 'gB', maxSize: 1 }, deduplication: { id: 'cross-k', replace: true } }
      )
    ).rejects.toThrow(/maximum size of 1/);

    expect(await q.getGroupJobsCount('gB')).toBe(1);
    expect(await q.getGroupJobsCount('gA')).toBe(1);
  });

  test('pushJobBatch pre-validation preserves multi-consumer dependency guard when replacing only one consumer', async () => {
    const h = await startTcpHarness();
    const qName = `repro-multicons-${crypto.randomUUID()}`;
    const dep = await h.manager.push(qName, { data: { k: 'dep' }, uniqueKey: 'dep-k' });
    await h.manager.push(qName, {
      data: { k: 'c1' },
      uniqueKey: 'c1-k',
      dependsOn: [dep.id],
    });
    await h.manager.push(qName, {
      data: { k: 'c2' },
      dependsOn: [dep.id],
    });
    await h.manager.push(qName, {
      data: { k: 'cap' },
      groupId: 'cap-g',
      groupMaxSize: 1,
    });

    await expect(
      h.manager.pushBatch(qName, [
        { data: { k: 'c1-new' }, uniqueKey: 'c1-k', dedup: { replace: true } },
        { data: { k: 'dep-new' }, uniqueKey: 'dep-k', dedup: { replace: true } },
        { data: { k: 'cap-2' }, groupId: 'cap-g', groupMaxSize: 1 },
      ])
    ).rejects.toThrow(/live jobs depend on it/i);
  });

  test('single-job Queue.add() same-group dedup.replace enforces lower group.maxSize when group already exceeds cap', async () => {
    const h = await startTcpHarness();
    const q = new Queue<{ n: number }>(`repro-overcap-rep-${crypto.randomUUID()}`, {
      embedded: false,
      connection: { host: '127.0.0.1', port: h.port },
    });
    h.queues.push(q);
    await q.waitUntilReady();

    await q.add('j1', { n: 1 }, { group: { id: 'over-g' }, deduplication: { id: 'rep-k' } });
    await q.add('j2', { n: 2 }, { group: { id: 'over-g' } });
    await q.add('j3', { n: 3 }, { group: { id: 'over-g' } });

    await expect(
      q.add(
        'j1-new',
        { n: 99 },
        { group: { id: 'over-g', maxSize: 2 }, deduplication: { id: 'rep-k', replace: true } }
      )
    ).rejects.toThrow(/maximum size of 2/);

    expect(await q.getGroupJobsCount('over-g')).toBe(3);
  });
});
