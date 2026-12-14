import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { Queue, Worker } from '../src/client';
import { jobId } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { waitForState, waitUntil } from './docs-guide-support';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(prefix: string): string {
  const ns = `v7-ckpt-${prefix}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)('PostgreSQL Observable Checkpointing & Retry Resume', () => {
  test('checkpointResult persists across fail retry, falsy values, lease expiry recovery, and broker restart', async () => {
    const ns = nextNamespace('lifecycle');
    const q = 'pg-ckpt-lifecycle';

    const broker1 = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ckpt-broker-1',
        pollIntervalMs: 25,
      },
    });
    let jobIdStr = '';
    try {
      await broker1.waitUntilReady();

      const job = await broker1.push(q, {
        name: 'pipeline',
        data: { step: 0 },
        maxAttempts: 5,
        backoff: 0,
      });
      jobIdStr = String(job.id);

      // Attempt 1: pull with lock, checkpoint step1 -> step2, inspect active getJob, then fail for retry
      const claim1 = await broker1.pullWithLock(q, 'worker-a', 0, 10_000);
      expect(claim1.job?.id).toBe(job.id);
      expect(await broker1.checkpointResult(job.id, 'step1', claim1.token!)).toBe(true);
      expect(await broker1.checkpointResult(job.id, 'step2', claim1.token!)).toBe(true);

      const activeView = await broker1.getJob(job.id);
      expect(activeView?.checkpointResult).toBe('step2');

      await broker1.fail(job.id, 'attempt 1 error', claim1.token!);
      await waitUntil(
        async () => (await broker1.getJobState(job.id)) === 'waiting',
        'pg job waiting after fail',
        5_000
      );

      // Attempt 2: resumes with 'step2', checkpoints falsy value `false`, tests moveActiveToWait preservation
      const claim2 = await broker1.pullWithLock(q, 'worker-b', 0, 10_000);
      expect(claim2.job?.id).toBe(job.id);
      expect(claim2.job?.checkpointResult).toBe('step2');
      expect(await broker1.checkpointResult(job.id, false, claim2.token!)).toBe(true);
      expect((await broker1.getJob(job.id))?.checkpointResult).toBe(false);
      expect(await broker1.moveActiveToWait(job.id, claim2.token!)).toBe(true);
      await waitUntil(
        async () => (await broker1.getJobState(job.id)) === 'waiting',
        'pg job waiting after moveActiveToWait',
        5_000
      );

      // Re-pull with short lease, verify `false` preserved across MoveToWait, then let lease expire
      const claim2b = await broker1.pullWithLock(q, 'worker-b2', 0, 80);
      expect(claim2b.job?.id).toBe(job.id);
      expect(claim2b.job?.checkpointResult).toBe(false);
      expect(await broker1.checkpointResult(job.id, null, claim2b.token!)).toBe(true);
      expect((await broker1.getJob(job.id))?.checkpointResult).toBe(null);

      // Wait for lease to expire and recover via PG lease recovery
      await Bun.sleep(150);
      const recovered = await (
        broker1 as unknown as { postgresStore: { recoverExpired: () => Promise<number> } }
      ).postgresStore.recoverExpired();
      expect(recovered).toBeGreaterThanOrEqual(1);
      await waitUntil(
        async () => (await broker1.getJobState(job.id)) === 'waiting',
        'pg job waiting after lease recovery',
        5_000
      );

      // Attempt 3: pull and checkpoint `0`, then shut down broker1 to test restart persistence
      const claim3 = await broker1.pullWithLock(q, 'worker-c', 0, 80);
      expect(claim3.job?.checkpointResult).toBe(null);
      expect(await broker1.checkpointResult(job.id, 0, claim3.token!)).toBe(true);
    } finally {
      await broker1.shutdownPostgres();
    }

    // Broker 2 starts fresh against the same PG namespace after lease expires
    await Bun.sleep(140);
    const broker2 = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ckpt-broker-2',
        pollIntervalMs: 25,
      },
    });
    try {
      await broker2.waitUntilReady();
      await (
        broker2 as unknown as { postgresStore: { recoverExpired: () => Promise<number> } }
      ).postgresStore.recoverExpired();
      await waitUntil(
        async () => (await broker2.getJobState(jobId(jobIdStr))) === 'waiting',
        'pg job waiting after broker restart',
        5_000
      );

      const claim4 = await broker2.pullWithLock(q, 'worker-d', 0, 10_000);
      expect(String(claim4.job?.id)).toBe(jobIdStr);
      expect(claim4.job?.checkpointResult).toBe(0);

      // Complete with authoritative final value
      await broker2.ack(claim4.job!.id, 'step3-final', claim4.token!);
      expect(await broker2.getResultAsync(claim4.job!.id)).toBe('step3-final');
      expect((await broker2.getJob(claim4.job!.id))?.checkpointResult).toBeUndefined();
    } finally {
      await broker2.shutdownPostgres();
    }
  }, 30_000);

  test('Review Focus #2: PostgreSQL fenced checkpointResult rejects missing, stale, expired, and post-completion tokens', async () => {
    const ns = nextNamespace('fencing');
    const q = 'pg-ckpt-fencing';
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ckpt-fence-broker',
        pollIntervalMs: 25,
      },
    });
    try {
      await manager.waitUntilReady();
      const job = await manager.push(q, {
        name: 'fenced',
        data: {},
        maxAttempts: 3,
        backoff: 1,
      });

      const claimA = await manager.pullWithLock(q, 'worker-a', 0, 80);
      const tokenA = claimA.token!;

      // Valid token A applies
      expect(await manager.checkpointResult(job.id, 'A1', tokenA)).toBe(true);
      // Omitted token on locked job is rejected
      expect(await manager.checkpointResult(job.id, 'no-token')).toBe(false);
      // Wrong token is rejected
      expect(await manager.checkpointResult(job.id, 'wrong-token', 'bad-tok')).toBe(false);
      expect((await manager.getJob(job.id))?.checkpointResult).toBe('A1');

      // Expire lease A -> expired token A is rejected even before recovery
      await Bun.sleep(140);
      expect(await manager.checkpointResult(job.id, 'expired-A', tokenA)).toBe(false);
      expect((await manager.getJob(job.id))?.checkpointResult).toBe('A1');

      // Recover and let Worker B take over with token B
      await (
        manager as unknown as { postgresStore: { recoverExpired: () => Promise<number> } }
      ).postgresStore.recoverExpired();
      const claimB = await manager.pullWithLock(q, 'worker-b', 0, 10_000);
      const tokenB = claimB.token!;
      expect(claimB.job?.checkpointResult).toBe('A1');
      expect(await manager.checkpointResult(job.id, 'B2', tokenB)).toBe(true);

      // Late stale token A cannot overwrite Worker B's checkpoint
      expect(await manager.checkpointResult(job.id, 'stale-A', tokenA)).toBe(false);
      expect((await manager.getJob(job.id))?.checkpointResult).toBe('B2');

      // Complete -> further checkpoints rejected and completion result preserved
      await manager.ack(job.id, 'B-final', tokenB);
      expect(await manager.checkpointResult(job.id, 'after-done', tokenB)).toBe(false);
      expect(await manager.getResultAsync(job.id)).toBe('B-final');
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('end-to-end TCP Worker Observable processor over PostgreSQL checkpoints, resumes on retry, and reflects active getJob', async () => {
    const ns = nextNamespace('tcp-e2e');
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ckpt-tcp-broker',
        pollIntervalMs: 25,
      },
    });
    let server: ReturnType<typeof createTcpServer> | undefined;
    let queue: Queue<{ id: number }> | undefined;
    let worker: Worker<{ id: number }, string> | undefined;

    try {
      await manager.waitUntilReady();
      server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
      const connection = { host: '127.0.0.1', port: server.server.port };
      queue = new Queue<{ id: number }>('pg-tcp-obs', {
        embedded: false,
        connection,
        autoBatch: { enabled: false },
      });

      const step2Reached = Promise.withResolvers<void>();
      const allowAttempt1Fail = Promise.withResolvers<void>();
      const resumes: unknown[] = [];

      worker = new Worker<{ id: number }, string>(
        queue.name,
        (job) => ({
          subscribe(observer) {
            resumes.push(job.returnvalue);
            if (job.attemptsMade === 0) {
              observer.next('step1');
              observer.next('step2');
              step2Reached.resolve();
              void allowAttempt1Fail.promise.then(() => {
                observer.error(new Error('pg attempt 1 failed'));
              });
            } else {
              observer.next('step3');
              observer.complete();
            }
            return () => undefined;
          },
        }),
        { embedded: false, connection, concurrency: 1 }
      );

      const added = await queue.add('pg-obs', { id: 1 }, { attempts: 3, backoff: 10 });
      await step2Reached.promise;

      await waitUntil(
        async () => (await queue!.getJob(added.id))?.returnvalue === 'step2',
        'pg active getJob returnvalue step2',
        5_000
      );
      expect((await queue.getJob(added.id))?.returnvalue).toBe('step2');

      allowAttempt1Fail.resolve();
      await waitForState(queue, added.id, 'completed', 10_000);

      expect(resumes).toEqual([undefined, 'step2']);
      expect((await queue.getJob(added.id))?.returnvalue).toBe('step3');
    } finally {
      await worker?.close(true);
      queue?.close();
      server?.stop();
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('PG snapshot bootstrap, queue refresh, 2-broker HA propagation, and terminal retry keep checkpointResult consistent', async () => {
    const ns = nextNamespace('ha-snapshot');
    const q = 'pg-ha-snap';

    const brokerA = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ha-ckpt-a',
        pollIntervalMs: 5_000,
      },
    });
    const brokerB = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ha-ckpt-b',
        pollIntervalMs: 5_000,
      },
    });
    const peerBroadcasts: string[] = [];
    let unsubPeer: (() => void) | undefined;

    let pushedId = '';
    try {
      await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);
      unsubPeer = brokerB.subscribe((evt) => {
        if (evt.queue === q) peerBroadcasts.push(evt.eventType);
      });

      const pushed = await brokerA.push(q, {
        name: 'ha-job',
        data: { step: 0 },
        maxAttempts: 2,
        backoff: 0,
      });
      pushedId = String(pushed.id);

      const claimA = await brokerA.pullWithLock(q, 'worker-a', 0, 10_000);
      expect(claimA.job?.id).toBe(pushed.id);

      // Clear broadcasts seen from push/pull before checkpointing
      await waitUntil(
        () => brokerB.getJobs(q, { state: 'active' }).some((j) => j.id === pushed.id),
        'broker B sees active job',
        5_000
      );
      peerBroadcasts.length = 0;

      // Broker A checkpoints -> Broker B's snapshot updates via journal without emitting spurious client events!
      expect(await brokerA.checkpointResult(pushed.id, 'ha-step2', claimA.token!)).toBe(true);
      await waitUntil(
        () =>
          brokerB.getJobs(q, { state: 'active' }).find((j) => j.id === pushed.id)
            ?.checkpointResult === 'ha-step2',
        'broker B snapshot reflects ha-step2',
        5_000
      );
      expect(peerBroadcasts).toEqual([]);

      // Trigger full queue read-model refresh on Broker B (includeResult = false) -> checkpoint must survive!
      await (brokerB as unknown as { refreshQueue(queue: string): Promise<void> }).refreshQueue(q);
      expect(
        brokerB.getJobs(q, { state: 'active' }).find((j) => j.id === pushed.id)?.checkpointResult
      ).toBe('ha-step2');

      // Fail to waiting so the next broker restarts from a persisted non-completed row
      await brokerA.fail(pushed.id, 'attempt 1 fail', claimA.token!);
      await waitUntil(
        async () => (await brokerA.getJobState(pushed.id)) === 'waiting',
        'job waiting after fail',
        5_000
      );
    } finally {
      unsubPeer?.();
      await Promise.allSettled([brokerA.shutdownPostgres(), brokerB.shutdownPostgres()]);
    }

    // Cold broker C bootstraps via loadAllPostgresJobs(includeResult = false) -> snapshot getJobs preserves checkpoint!
    const brokerC = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ha-ckpt-c',
        pollIntervalMs: 5_000,
      },
    });
    try {
      await brokerC.waitUntilReady();
      const jid = jobId(pushedId);
      const bootSnap = brokerC.getJobs(q, { state: 'waiting' }).find((j) => j.id === jid);
      expect(bootSnap?.checkpointResult).toBe('ha-step2');

      // Exhaust final attempt -> failed -> retryPostgresTerminalJob clears both DB result and snapshot checkpointResult
      const claimC = await brokerC.pullWithLock(q, 'worker-c', 0, 10_000);
      expect(claimC.job?.checkpointResult).toBe('ha-step2');
      await brokerC.fail(jid, 'terminal failure', claimC.token!);
      await waitUntil(
        async () => (await brokerC.getJobState(jid)) === 'failed',
        'job failed terminally',
        5_000
      );

      expect(
        await (
          brokerC as unknown as {
            postgresStore: { retry(id: typeof jid): Promise<boolean> };
            refreshJob(id: typeof jid): Promise<void>;
          }
        ).postgresStore.retry(jid)
      ).toBe(true);
      await waitUntil(
        () => brokerC.getJobs(q, { state: 'waiting' }).some((j) => j.id === jid),
        'retried terminal job waiting in snapshot',
        5_000
      );
      expect(
        brokerC.getJobs(q, { state: 'waiting' }).find((j) => j.id === jid)?.checkpointResult
      ).toBeUndefined();
      expect((await brokerC.getJob(jid))?.checkpointResult).toBeUndefined();
    } finally {
      await brokerC.shutdownPostgres();
    }
  }, 30_000);
});
