import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue } from '../src/client/index';
import { getSharedManager, shutdownManager } from '../src/client/manager';
import { jobId } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';

function makeTempDb(prefix: string): { dir: string; dataPath: string } {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  return { dir, dataPath: join(dir, 'queue.db') };
}

describe('repro: SQLite/embedded getJob/getJobState error propagation and cold completed returnvalue', () => {
  beforeAll(() => {
    shutdownManager();
  });

  afterAll(() => {
    shutdownManager();
  });

  test('TCP Queue.getJob rejects on real SQLite storage errors instead of returning null, while returning null on genuine Job not found', async () => {
    const { dir, dataPath } = makeTempDb('bq-repro-getjob-err-');
    const manager = new QueueManager({ dataPath });
    const tcp = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
    const queue = new Queue('repro-getjob-err', {
      embedded: false,
      connection: { host: '127.0.0.1', port: tcp.server.port, poolSize: 1 },
    });

    try {
      const added = await queue.add('work', { n: 1 }, { durable: true, removeOnComplete: false });
      const pulled = await manager.pull('repro-getjob-err');
      expect(pulled?.id).toBe(jobId(added.id));
      await manager.ack(pulled!.id, { ok: true });
      manager.flushPersistence();

      const present = await queue.getJob(added.id);
      expect(present).not.toBeNull();
      expect(present?.id).toBe(added.id);

      // Genuine missing job must still return null.
      expect(await queue.getJob('01999999-9999-7999-8999-999999999999')).toBeNull();

      // Trigger a real SQLite read error on completed job lookup by dropping the jobs table.
      const externalDb = new Database(dataPath);
      try {
        externalDb.run('DROP TABLE jobs');
      } finally {
        externalDb.close();
      }
      await expect(queue.getJob(added.id)).rejects.toThrow(/Internal server error/i);
    } finally {
      queue.close();
      tcp.stop();
      try {
        manager.shutdown();
      } catch {
        // Table was intentionally dropped to induce a real SQLite error.
      }
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('TCP Queue.getJobState rejects on real SQLite storage errors instead of returning unknown, while returning unknown for missing jobs', async () => {
    const { dir, dataPath } = makeTempDb('bq-repro-getstate-err-');
    const manager = new QueueManager({ dataPath });
    const tcp = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
    const queue = new Queue('repro-getstate-err', {
      embedded: false,
      connection: { host: '127.0.0.1', port: tcp.server.port, poolSize: 1 },
    });

    try {
      const added = await queue.add('work', { n: 2 }, { durable: true, removeOnComplete: false });
      manager.flushPersistence();
      expect(await queue.getJobState(added.id)).toBe('waiting');
      const coldMissingId = '01999999-9999-7999-8999-999999999998';
      expect(await queue.getJobState(coldMissingId)).toBe('unknown');

      // Trigger a real SQLite error during cold state resolution by dropping the dlq table.
      const externalDb = new Database(dataPath);
      try {
        externalDb.run('DROP TABLE dlq');
      } finally {
        externalDb.close();
      }
      await expect(queue.getJobState(coldMissingId)).rejects.toThrow(/Internal server error/i);
    } finally {
      queue.close();
      tcp.stop();
      try {
        manager.shutdown();
      } catch {
        // Table was intentionally dropped to induce a real SQLite error.
      }
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('TCP Queue.getJob and getJobState reject on authentication failure instead of returning null/unknown', async () => {
    const { dir, dataPath } = makeTempDb('bq-repro-getjob-auth-');
    const manager = new QueueManager({ dataPath });
    const tcp = createTcpServer(manager, {
      port: 0,
      hostname: '127.0.0.1',
      authTokens: ['expected-secret'],
    });
    const queue = new Queue('repro-getjob-auth', {
      embedded: false,
      connection: { host: '127.0.0.1', port: tcp.server.port, poolSize: 1 },
    });

    try {
      await expect(queue.getJob('any-id')).rejects.toThrow(/Not authenticated/i);
      await expect(queue.getJobState('any-id')).rejects.toThrow(/Not authenticated/i);
    } finally {
      queue.close();
      tcp.stop();
      manager.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('Embedded Queue.getJob resolves authoritative returnvalue from SQLite when completed jobs are cold after restart', async () => {
    const { dir, dataPath } = makeTempDb('bq-repro-embedded-getjob-result-');
    let firstQueue: Queue | null = null;
    let secondQueue: Queue | null = null;

    try {
      shutdownManager();
      const firstManager = getSharedManager(dataPath);
      firstQueue = new Queue('repro-embedded-getjob-result', { embedded: true, dataPath });

      const doneJob = await firstQueue.add(
        'done',
        { n: 7 },
        { durable: true, removeOnComplete: false }
      );
      const falsyJob = await firstQueue.add(
        'falsy',
        { n: 8 },
        { durable: true, removeOnComplete: false }
      );

      const pulled1 = await firstManager.pull('repro-embedded-getjob-result');
      const pulled2 = await firstManager.pull('repro-embedded-getjob-result');
      const byId = new Map([pulled1, pulled2].filter(Boolean).map((j) => [String(j!.id), j!]));
      await firstManager.ack(byId.get(doneJob.id)!.id, { owner: 'rescue-embedded' });
      await firstManager.ack(byId.get(falsyJob.id)!.id, 0);
      firstManager.flushPersistence();

      firstQueue.close();
      firstQueue = null;
      shutdownManager();

      // Reopen a fresh embedded manager on the same SQLite database so in-memory result caches are cold.
      getSharedManager(dataPath);
      secondQueue = new Queue('repro-embedded-getjob-result', { embedded: true, dataPath });

      const fetchedDone = await secondQueue.getJob(doneJob.id);
      expect(fetchedDone).not.toBeNull();
      expect(fetchedDone?.returnvalue).toEqual({ owner: 'rescue-embedded' });

      const fetchedFalsy = await secondQueue.getJob(falsyJob.id);
      expect(fetchedFalsy).not.toBeNull();
      expect(fetchedFalsy?.returnvalue).toBe(0);
    } finally {
      firstQueue?.close();
      secondQueue?.close();
      shutdownManager();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
