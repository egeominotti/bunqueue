/**
 * Regression test for Proxmox Soak v3 ("Jepsen Apocalypse") Bug #2:
 * When a TCP client's connection is aborted/shed (e.g. by storageGuard during a PostgreSQL
 * partition), queued or stalled PUSH / PUSHB / PUSHF operations from that dead client must
 * abort before admitting ghost jobs into PostgreSQL after the partition heals.
 */
import { afterAll, afterEach, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { jobId } from '../src/domain/types/job';
import { PostgresOperationGate } from '../src/application/postgres-queue-manager/operationGate';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { QueueManager } from '../src/application/queueManager';
import { TcpClient } from '../src/client/tcpClient';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { cleanupPostgresNamespace, deferred } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];
const servers: TcpServer[] = [];
const managers: QueueManager[] = [];
const clients: TcpClient[] = [];

afterEach(() => {
  for (const c of clients.splice(0)) c.close();
  for (const s of servers.splice(0)) s.stop();
  for (const m of managers.splice(0)) m.shutdown();
});

describe('PostgresOperationGate AbortSignal cancellation', () => {
  test('ejects aborted queued waiter immediately, never runs callback, frees capacity, and drains cleanly', async () => {
    const gate = new PostgresOperationGate(1, 1);
    const releaseRunning = deferred<undefined>();
    const running = gate.run(async () => {
      await releaseRunning.promise;
      return 'running';
    });

    const controller = new AbortController();
    let abortedOpRan = false;
    const queued = gate.run(
      async () => {
        abortedOpRan = true;
        return 'ghost';
      },
      'normal',
      controller.signal
    );

    // Queue is full while `queued` waits.
    await expect(gate.run(async () => 'overflow')).rejects.toThrow(
      'PostgreSQL operation queue is saturated'
    );

    controller.abort();
    const abortOutcome = await Promise.race([
      queued.then(
        () => 'RESOLVED',
        (err: Error) => `REJECTED:${err.message}`
      ),
      Bun.sleep(150).then(() => 'STILL_WAITING'),
    ]);
    expect(abortOutcome).toMatch(/^REJECTED:.*abort/i);

    let replacementRan = false;
    const replacement = gate.run(async () => {
      replacementRan = true;
      return 'replacement';
    });
    let drained = false;
    const drain = gate.closeAndDrain().then(() => {
      drained = true;
    });
    expect(drained).toBe(false);
    releaseRunning.resolve(undefined);
    await expect(running).resolves.toBe('running');
    await expect(replacement).resolves.toBe('replacement');
    await drain;
    expect(abortedOpRan).toBe(false);
    expect(replacementRan).toBe(true);
    expect(drained).toBe(true);
  });

  test('rejects pre-aborted signal immediately without running operation or leaking active count', async () => {
    const gate = new PostgresOperationGate(1, 1);
    const controller = new AbortController();
    controller.abort();

    let ran = false;
    await expect(
      gate.run(
        async () => {
          ran = true;
          return 'never';
        },
        'normal',
        controller.signal
      )
    ).rejects.toThrow(/aborted/i);

    expect(ran).toBe(false);
    await expect(gate.closeAndDrain()).resolves.toBeUndefined();
  });
});

describe('TCP PUSH / PUSHB / PUSHF forward connectionSignal so shed clients cannot admit ghost jobs', () => {
  test('forwards connection AbortSignal to push, pushBatch, and pushFlow and aborts on degraded shed', async () => {
    const manager = new QueueManager();
    managers.push(manager);

    let degraded = false;
    const capturedSignals: Array<{ op: string; signal: AbortSignal | undefined }> = [];
    const entered = deferred<undefined>();
    const release = deferred<undefined>();
    const handlerSettled = deferred<undefined>();

    (manager as unknown as { storageBackend?: string }).storageBackend = 'postgres';
    (manager as unknown as { getStorageStatus: typeof manager.getStorageStatus }).getStorageStatus =
      () => ({
        diskFull: false,
        error: degraded ? 'PostgreSQL connection stalled' : null,
        since: degraded ? Date.now() - 5000 : null,
      });

    const origPush = manager.push.bind(manager);
    const origPushBatch = manager.pushBatch.bind(manager);
    const origPushFlow = manager.pushFlow.bind(manager);

    manager.push = async (queue, input, signal) => {
      capturedSignals.push({ op: 'push', signal });
      return origPush(queue, input, signal);
    };
    manager.pushBatch = async (queue, inputs, signal) => {
      capturedSignals.push({ op: 'pushBatch', signal });
      entered.resolve(undefined);
      try {
        await release.promise;
        if (signal?.aborted) throw new Error('Operation aborted');
        return await origPushBatch(queue, inputs, signal);
      } finally {
        handlerSettled.resolve(undefined);
      }
    };
    manager.pushFlow = async (batch, signal) => {
      capturedSignals.push({ op: 'pushFlow', signal });
      return origPushFlow(batch, signal);
    };

    const tcp = createTcpServer(manager, {
      hostname: '127.0.0.1',
      port: 0,
      storageHealthPollMs: 40,
    });
    servers.push(tcp);

    const client = new TcpClient({
      host: '127.0.0.1',
      port: tcp.server.port,
      commandTimeout: 3_000,
      autoReconnect: false,
    });
    client.on('error', () => {});
    clients.push(client);
    await client.connect();
    const pushRes = await client.send({ cmd: 'PUSH', queue: 'sig-q', data: { seq: 1 } });
    expect(pushRes.ok).toBe(true);
    const flowRes = await client.send({
      cmd: 'PUSHF',
      jobs: [{ id: 'f1', queue: 'sig-q', input: { name: 'f1', data: { v: 1 } } }],
    });
    expect(flowRes.ok).toBe(true);
    const stalledBatch = client.send({
      cmd: 'PUSHB',
      queue: 'sig-q',
      jobs: [{ name: 'ghost', data: { seq: 111 } }],
    });
    await entered.promise;
    degraded = true;
    try {
      await expect(stalledBatch).rejects.toThrow(
        /Connection lost|Connection closed|Storage unavailable/
      );
    } finally {
      release.resolve(undefined);
    }
    await handlerSettled.promise;
    const pushSig = capturedSignals.find((e) => e.op === 'push')?.signal;
    const flowSig = capturedSignals.find((e) => e.op === 'pushFlow')?.signal;
    const batchSig = capturedSignals.find((e) => e.op === 'pushBatch')?.signal;
    expect(pushSig).toBeDefined();
    expect(flowSig).toBeDefined();
    expect(batchSig).toBeDefined();
    expect(batchSig?.aborted).toBe(true);
    expect(manager.getQueueJobCounts('sig-q').waiting).toBe(2);
  });
});

describe.if(Boolean(postgresUrl))(
  'PostgresQueueManager aborts shed PUSH / PUSHB / PUSHF before admitting ghost rows (PostgreSQL)',
  () => {
    afterAll(async () => {
      if (!postgresUrl) return;
      for (const ns of namespaces) {
        await cleanupPostgresNamespace(postgresUrl, ns);
      }
    });

    test('aborted PUSH, PUSHB, and PUSHF queued behind saturated gate or stalled now() insert 0 ghost rows', async () => {
      const namespace = `repro-pg-shed-abort-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const queue = 'pg-shed-abort-q';
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'repro-shed-abort-broker',
          poolSize: 2,
          pollIntervalMs: 50,
          leaseDurationMs: 30_000,
          maxConcurrentOperations: 1,
          maxQueuedOperations: 8,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 1 });
      const releaseNow = deferred<undefined>();

      try {
        await manager.waitUntilReady();

        // Pause postgresStore.now() to simulate a silent partition before insertMany/insert starts.
        const store = (manager as unknown as { postgresStore: { now: () => Promise<number> } })
          .postgresStore;
        const realNow = store.now.bind(store);
        const nowEntered = deferred<undefined>();
        let pauseNow = true;
        store.now = async () => {
          if (pauseNow) {
            pauseNow = false;
            nowEntered.resolve(undefined);
            await releaseNow.promise;
          }
          return realNow();
        };

        const batchAbort = new AbortController();
        const pushAbort = new AbortController();
        const flowAbort = new AbortController();

        const stalledBatch = manager.pushBatch(
          queue,
          [{ data: { ghost: 'batch-1' } }, { data: { ghost: 'batch-2' } }],
          batchAbort.signal
        );
        await nowEntered.promise;

        // While stalledBatch holds the single concurrent slot, queue push & pushFlow behind the gate.
        const queuedPush = manager.push(queue, { data: { ghost: 'single' } }, pushAbort.signal);
        const queuedFlow = manager.pushFlow(
          { jobs: [{ id: jobId('ghost-flow-1'), queue, input: { data: { ghost: 'flow' } } }] },
          flowAbort.signal
        );

        // Simulate connection shed: abort all three signals before the partition heals.
        batchAbort.abort();
        pushAbort.abort();
        flowAbort.abort();

        const raceAbort = (p: Promise<unknown>) =>
          Promise.race([
            p.then(
              () => 'RESOLVED',
              (err: Error) => `REJECTED:${err.message}`
            ),
            Bun.sleep(150).then(() => 'STILL_WAITING'),
          ]);
        const pushAbortOutcome = await raceAbort(queuedPush);
        const flowAbortOutcome = await raceAbort(queuedFlow);
        releaseNow.resolve(undefined);
        const batchOutcome = await stalledBatch.then(
          () => 'RESOLVED',
          (err: Error) => `REJECTED:${err.message}`
        );

        expect(pushAbortOutcome).toMatch(/^REJECTED:.*abort/i);
        expect(flowAbortOutcome).toMatch(/^REJECTED:.*abort/i);
        expect(batchOutcome).toMatch(/^REJECTED:.*abort/i);

        // Verify PostgreSQL contains ZERO ghost rows from any of the three aborted admissions!
        const [row] = await sql<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs
          WHERE namespace = ${namespace} AND queue = ${queue}
        `;
        expect(row.count).toBe(0);
      } finally {
        releaseNow.resolve(undefined);
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    });
  }
);
