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
import { TcpClient } from '../src/client/tcpClient';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import {
  cleanupPostgresNamespace,
  deferred,
  eventually,
  postgresManagerStore,
} from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];
const servers: TcpServer[] = [];
const clients: TcpClient[] = [];

afterEach(() => {
  for (const c of clients.splice(0)) c.close();
  for (const s of servers.splice(0)) s.stop();
});

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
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

describe.if(Boolean(postgresUrl))(
  'TCP PUSH / PUSHB / PUSHF forward connectionSignal so shed clients cannot admit ghost jobs (PostgreSQL)',
  () => {
    test('forwards connection AbortSignal to push, pushBatch, and pushFlow and aborts on degraded shed', async () => {
      const namespace = `repro-pg-shed-tcp-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const queue = 'sig-q';
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'repro-shed-tcp-broker',
          poolSize: 4,
          pollIntervalMs: 25,
          leaseDurationMs: 30_000,
          maxConcurrentOperations: 1,
          maxQueuedOperations: 8,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 1 });
      const entered = deferred<undefined>();
      const release = deferred<undefined>();
      let origSql: SQL | null = null;
      let degradeEvents = false;

      try {
        await manager.waitUntilReady();

        const tcp = createTcpServer(manager, {
          hostname: '127.0.0.1',
          port: 0,
          storageHealthPollMs: 40,
        });
        servers.push(tcp);

        const client1 = new TcpClient({
          host: '127.0.0.1',
          port: tcp.server.port,
          commandTimeout: 5_000,
          autoReconnect: false,
        });
        client1.on('error', () => {});
        clients.push(client1);

        const client2 = new TcpClient({
          host: '127.0.0.1',
          port: tcp.server.port,
          commandTimeout: 5_000,
          autoReconnect: false,
        });
        client2.on('error', () => {});
        clients.push(client2);

        await Promise.all([client1.connect(), client2.connect()]);

        const pushRes = await client1.send({ cmd: 'PUSH', queue, data: { seq: 1 } });
        expect(pushRes.ok).toBe(true);
        const flowRes = await client1.send({
          cmd: 'PUSHF',
          jobs: [{ id: 'f1', queue, input: { name: 'f1', data: { v: 1 } } }],
        });
        expect(flowRes.ok).toBe(true);

        const store = postgresManagerStore(manager);
        origSql = store.context.sql;
        let pauseNextNow = true;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (
              pauseNextNow &&
              sqlText.includes('clock_timestamp()') &&
              sqlText.includes('AS now')
            ) {
              pauseNextNow = false;
              entered.resolve(undefined);
              return { beforeWait: release.promise };
            }
            if (
              degradeEvents &&
              (sqlText.includes('FROM bunqueue_event_prune_watermarks') ||
                sqlText.includes('FROM bunqueue_events'))
            ) {
              return { throwError: createPgError('PostgreSQL connection stalled', '08006') };
            }
            return 'forward';
          },
        }).sql;

        // Mixed explicit/implicit timestamps make resolvePostgresPushClock query databaseNow(),
        // stalling PUSHB in the single concurrent gate slot before any INSERT executes.
        const stalledBatch = client1.send({
          cmd: 'PUSHB',
          queue,
          jobs: [
            { name: 'ghost-b1', data: { seq: 111 }, timestamp: Date.now() },
            { name: 'ghost-b2', data: { seq: 112 } },
          ],
        });
        await entered.promise;

        // Queue PUSH and PUSHF behind the saturated operation gate on a second TCP client.
        const queuedPush = client2.send({
          cmd: 'PUSH',
          queue,
          data: { seq: 222 },
        });
        const queuedFlow = client2.send({
          cmd: 'PUSHF',
          jobs: [{ id: 'ghost-flow-tcp', queue, input: { name: 'ghost-flow', data: { v: 2 } } }],
        });

        const operations = Reflect.get(manager, 'operations') as {
          active: number;
          queued: unknown[];
        };
        expect(await eventually(() => operations.queued.length === 2)).toBe(true);

        // Trigger real PostgreSQL event-stream degradation so the TCP storage watchdog sheds both sockets.
        degradeEvents = true;
        try {
          await expect(stalledBatch).rejects.toThrow(
            /Connection lost|Connection closed|Storage unavailable/
          );
          await expect(queuedPush).rejects.toThrow(
            /Connection lost|Connection closed|Storage unavailable/
          );
          await expect(queuedFlow).rejects.toThrow(
            /Connection lost|Connection closed|Storage unavailable/
          );
        } finally {
          degradeEvents = false;
          release.resolve(undefined);
        }

        expect(await eventually(() => operations.active === 0)).toBe(true);

        // Verify PostgreSQL holds only the two pre-outage jobs and ZERO ghost rows.
        const [row] = await sql<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs
          WHERE namespace = ${namespace} AND queue = ${queue}
        `;
        expect(row.count).toBe(2);
      } finally {
        degradeEvents = false;
        release.resolve(undefined);
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    });
  }
);

describe.if(Boolean(postgresUrl))(
  'PostgresQueueManager aborts shed PUSH / PUSHB / PUSHF before admitting ghost rows (PostgreSQL)',
  () => {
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
      let origSql: SQL | null = null;

      try {
        await manager.waitUntilReady();

        // Pause databaseNow() at the real Bun.SQL boundary to simulate a silent partition before insertMany starts.
        const store = postgresManagerStore(manager);
        origSql = store.context.sql;
        const nowEntered = deferred<undefined>();
        let pauseNow = true;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (pauseNow && sqlText.includes('clock_timestamp()') && sqlText.includes('AS now')) {
              pauseNow = false;
              nowEntered.resolve(undefined);
              return { beforeWait: releaseNow.promise };
            }
            return 'forward';
          },
        }).sql;

        const batchAbort = new AbortController();
        const pushAbort = new AbortController();
        const flowAbort = new AbortController();

        const stalledBatch = manager.pushBatch(
          queue,
          [{ data: { ghost: 'batch-1' }, timestamp: Date.now() }, { data: { ghost: 'batch-2' } }],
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
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    });
  }
);
