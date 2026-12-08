import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue } from '../src/client/index';
import { getSharedManager, shutdownManager } from '../src/client/manager';
import { jobId, type JobId } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';

function makeTempDb(prefix: string): { dir: string; dataPath: string } {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  return { dir, dataPath: join(dir, 'queue.db') };
}

function postgresDisconnectError(): Error {
  const err = new Error('terminating connection due to unexpected postmaster exit');
  err.name = 'PostgresError';
  (err as Error & { code?: string }).code = 'ERR_POSTGRES_CONNECTION_CLOSED';
  return err;
}

describe('repro: TCP getJob/getJobState error propagation and authoritative completed returnvalue', () => {
  beforeAll(() => {
    shutdownManager();
  });

  afterAll(() => {
    shutdownManager();
  });

  test('TCP Queue.getJob rejects on server/DB errors instead of returning null, while returning null on genuine Job not found', async () => {
    const { dir, dataPath } = makeTempDb('bq-repro-getjob-err-');
    const manager = new QueueManager({ dataPath });
    let failGetJob = false;
    const origGetJob = manager.getJob.bind(manager);
    manager.getJob = async (id: JobId) => {
      if (failGetJob) throw postgresDisconnectError();
      return await origGetJob(id);
    };

    const tcp = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
    const queue = new Queue('repro-getjob-err', {
      embedded: false,
      connection: { host: '127.0.0.1', port: tcp.server.port, poolSize: 1 },
    });

    try {
      const added = await queue.add('work', { n: 1 }, { durable: true, removeOnComplete: false });
      const present = await queue.getJob(added.id);
      expect(present).not.toBeNull();
      expect(present?.id).toBe(added.id);

      // Genuine missing job must still return null.
      expect(await queue.getJob('01999999-9999-7999-8999-999999999999')).toBeNull();

      // Server/storage outage (e.g., PG primary SIGKILL failover) must reject, never return null.
      failGetJob = true;
      await expect(queue.getJob(added.id)).rejects.toThrow(/Internal server error/i);
    } finally {
      queue.close();
      tcp.stop();
      manager.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('TCP Queue.getJobState rejects on server/DB errors instead of returning unknown, while returning unknown for missing jobs', async () => {
    const { dir, dataPath } = makeTempDb('bq-repro-getstate-err-');
    const manager = new QueueManager({ dataPath });
    let failGetState = false;
    const origGetState = manager.getJobState.bind(manager);
    manager.getJobState = async (id: JobId) => {
      if (failGetState) throw postgresDisconnectError();
      return await origGetState(id);
    };

    const tcp = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
    const queue = new Queue('repro-getstate-err', {
      embedded: false,
      connection: { host: '127.0.0.1', port: tcp.server.port, poolSize: 1 },
    });

    try {
      const added = await queue.add('work', { n: 2 }, { durable: true, removeOnComplete: false });
      expect(await queue.getJobState(added.id)).toBe('waiting');
      expect(await queue.getJobState('01999999-9999-7999-8999-999999999998')).toBe('unknown');

      failGetState = true;
      await expect(queue.getJobState(added.id)).rejects.toThrow(/Internal server error/i);
    } finally {
      queue.close();
      tcp.stop();
      manager.shutdown();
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

  test('TCP GetJob resolves authoritative returnvalue via getResultAsync when completed job misses sync snapshot cache', async () => {
    const { dir, dataPath } = makeTempDb('bq-repro-getjob-pg-result-');
    const manager = new QueueManager({ dataPath });
    const tcp = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
    const queue = new Queue('repro-getjob-pg-result', {
      embedded: false,
      connection: { host: '127.0.0.1', port: tcp.server.port, poolSize: 1 },
    });

    try {
      const waitingJob = await queue.add(
        'wait',
        { n: 0 },
        { durable: true, removeOnComplete: false }
      );
      const doneJob = await queue.add('done', { n: 1 }, { durable: true, removeOnComplete: false });
      const falsyJob = await queue.add(
        'falsy',
        { n: 2 },
        { durable: true, removeOnComplete: false }
      );

      // Pull and complete doneJob + falsyJob via manager directly so both are durably completed.
      const pulled1 = await manager.pull('repro-getjob-pg-result');
      const pulled2 = await manager.pull('repro-getjob-pg-result');
      const pulled3 = await manager.pull('repro-getjob-pg-result');
      const byId = new Map(
        [pulled1, pulled2, pulled3].filter(Boolean).map((j) => [String(j!.id), j!])
      );
      // Requeue waitingJob so it remains waiting.
      await manager.moveActiveToWait(byId.get(waitingJob.id)!.id);
      await manager.ack(byId.get(doneJob.id)!.id, { owner: 'rescue', seq: 42 });
      await manager.ack(byId.get(falsyJob.id)!.id, 0);

      // Simulate PostgresQueueSnapshot cache eviction / superseded refreshManyNow on doneJob only:
      // sync getResult returns undefined, while authoritative getResultAsync returns the durable result.
      let asyncLookups = 0;
      const origGetResult = manager.getResult.bind(manager);
      const origGetResultAsync = manager.getResultAsync.bind(manager);
      manager.getResult = (id: JobId) => {
        if (String(id) === doneJob.id) return undefined;
        return origGetResult(id);
      };
      manager.getResultAsync = async (id: JobId) => {
        asyncLookups++;
        return await origGetResultAsync(id);
      };

      const fetchedDone = await queue.getJob(doneJob.id);
      expect(fetchedDone).not.toBeNull();
      expect(fetchedDone?.returnvalue).toEqual({ owner: 'rescue', seq: 42 });
      expect(asyncLookups).toBe(1);

      // Cached falsy result (0) must be preserved without invoking getResultAsync.
      const fetchedFalsy = await queue.getJob(falsyJob.id);
      expect(fetchedFalsy?.returnvalue).toBe(0);
      expect(asyncLookups).toBe(1);

      // Non-completed job must not invoke getResultAsync.
      const fetchedWaiting = await queue.getJob(waitingJob.id);
      expect(fetchedWaiting?.id).toBe(waitingJob.id);
      expect(asyncLookups).toBe(1);
    } finally {
      queue.close();
      tcp.stop();
      manager.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('Embedded Queue.getJob resolves authoritative returnvalue via getResultAsync when completed job misses sync cache', async () => {
    const queue = new Queue('repro-embedded-getjob-result', { embedded: true });
    const manager = getSharedManager();
    const origGetResult = manager.getResult.bind(manager);
    const origGetResultAsync = manager.getResultAsync.bind(manager);

    try {
      const added = await queue.add('done', { n: 7 }, { removeOnComplete: false });
      const pulled = await manager.pull('repro-embedded-getjob-result');
      expect(pulled?.id).toBe(jobId(added.id));
      await manager.ack(pulled!.id, { owner: 'rescue-embedded' });

      let asyncLookups = 0;
      manager.getResult = (id: JobId) => {
        if (String(id) === added.id) return undefined;
        return origGetResult(id);
      };
      manager.getResultAsync = async (id: JobId) => {
        asyncLookups++;
        return await origGetResultAsync(id);
      };

      const fetched = await queue.getJob(added.id);
      expect(fetched).not.toBeNull();
      expect(fetched?.returnvalue).toEqual({ owner: 'rescue-embedded' });
      expect(asyncLookups).toBe(1);
    } finally {
      manager.getResult = origGetResult;
      manager.getResultAsync = origGetResultAsync;
      queue.close();
    }
  });
});
