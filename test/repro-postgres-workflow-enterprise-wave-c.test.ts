import { afterAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SQL } from 'bun';
import { Database } from 'bun:sqlite';
import { QueueManager } from '../src/application/queueManager';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { Queue } from '../src/client/queue/queue';
import { WorkflowRetentionScheduler } from '../src/client/workflow/engineRuntime';
import { Engine, Workflow } from '../src/client/workflow';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import { removePostgresExecution } from '../src/client/workflow/postgresQueries';
import { updateExecutionFenced } from '../src/client/workflow/postgresLeaseSql';
import { startLeaseRenewalWithWatchdog } from '../src/client/workflow/postgresLeaseWait';
import { startExecution } from '../src/client/workflow/executorLifecycle';
import { WorkflowExecutionClosedError } from '../src/client/workflow/executionFence';
import { WorkflowStore } from '../src/client/workflow/store';
import { toWorkflowStoreBackend } from '../src/client/workflow/storeBackend';
import type { TimerHandle } from '../src/client/workflow/clock';
import type { Execution } from '../src/client/workflow/types';
import { deferred } from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function ns(label: string): string {
  const value = `test-wf-wave-c-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

function withReadOnlySession(urlStr: string): string {
  const parsed = new URL(urlStr);
  const existing = parsed.searchParams.get('options');
  const roFlag = '-c default_transaction_read_only=on';
  parsed.searchParams.set('options', existing ? `${existing} ${roFlag}` : roFlag);
  return parsed.toString();
}

async function startTcpBroker() {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { port: 0 });
  return {
    port: server.server.port,
    close: async () => {
      await server.stop();
      qm.shutdown();
    },
  };
}

afterAll(async () => {
  if (!postgresUrl || namespaces.length === 0) return;
  const sql = new SQL(postgresUrl, { max: 2 });
  try {
    for (const namespace of namespaces) {
      await sql`DELETE FROM bunqueue_workflow_executions WHERE namespace = ${namespace}`;
      await sql`DELETE FROM bunqueue_workflow_executions_archive WHERE namespace = ${namespace}`;
      await sql`DELETE FROM bunqueue_queue_state WHERE namespace = ${namespace}`;
      await sql`DELETE FROM bunqueue_events WHERE namespace = ${namespace}`;
    }
  } finally {
    await sql.close({ timeout: 5 });
  }
});

describe('Wave C Enterprise PG Workflow & Queue Hardening Regressions', () => {
  test.skipIf(!postgresUrl)(
    'C1a: Engine.getHealth() reports unhealthy/storageOk=false on a read-only PostgreSQL session',
    async () => {
      const namespace = ns('readonly-health');
      const broker = await startTcpBroker();
      // Ensure schema exists using RW credentials first
      const rwStore = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      await rwStore.ensureReady();
      await rwStore.close();

      const engine = new Engine({
        connection: { host: '127.0.0.1', port: broker.port },
        queueName: `wf_ro_${Date.now()}`,
        postgres: {
          url: withReadOnlySession(postgresUrl!),
          namespace,
          waitSweepIntervalMs: 0,
          recoverySweepIntervalMs: 0,
        },
      });
      try {
        const health = await engine.getHealth();
        expect(health.storageOk).toBe(false);
        expect(health.healthy).toBe(false);
        expect(health.storageError).toMatch(/read-only/i);
      } finally {
        await engine.close(true);
        await broker.close();
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'C1b: Engine.getHealth() recovers ready=true after a transient autoStart boot failure',
    async () => {
      const namespace = ns('transient-boot');
      const broker = await startTcpBroker();
      const engine = new Engine({
        connection: { host: '127.0.0.1', port: broker.port },
        queueName: `wf_boot_${Date.now()}`,
        postgres: {
          url: postgresUrl!,
          namespace,
          waitSweepIntervalMs: 0,
          recoverySweepIntervalMs: 0,
        },
      });
      try {
        // Simulate a transient startup ensureReady failure leaving isReady=false on an autoStart engine
        (engine as unknown as { isReady: boolean }).isReady = false;
        const health = await engine.getHealth();
        expect(health.storageOk).toBe(true);
        expect(health.ready).toBe(true);
        expect(health.healthy).toBe(true);
      } finally {
        await engine.close(true);
        await broker.close();
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'C1c: Engine.close(false) drains in-flight wait sweeper tick before closing the store',
    async () => {
      const namespace = ns('drain-sweeper');
      const broker = await startTcpBroker();
      const engine = new Engine({
        connection: { host: '127.0.0.1', port: broker.port },
        queueName: `wf_drain_${Date.now()}`,
        autoStart: false,
        postgres: {
          url: postgresUrl!,
          namespace,
          waitSweepIntervalMs: 50,
          recoverySweepIntervalMs: 0,
        },
      });
      engine.register(new Workflow('drain-wf').step('noop', async () => 'ok'));

      const events: string[] = [];
      const tickEntered = deferred<undefined>();
      const releaseSweep = deferred<undefined>();
      const internalStore = (engine as unknown as { store: PostgresWorkflowStore }).store;
      const pool = (internalStore as unknown as { pool: { sql: SQL; closed: boolean } }).pool;
      let origSql: SQL | null = null;
      let intercepted = false;

      try {
        await engine.ready();
        origSql = pool.sql;
        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (!intercepted && sqlText.includes('wait_deadline_at <=')) {
              intercepted = true;
              events.push('sweep-start');
              tickEntered.resolve(undefined);
              return {
                afterWait: releaseSweep.promise.then(() => {
                  events.push('sweep-end');
                }),
              };
            }
            return 'forward';
          },
        });
        pool.sql = faultSql;

        await Promise.race([
          tickEntered.promise,
          Bun.sleep(3_000).then(() => {
            throw new Error('Wait sweeper never started');
          }),
        ]);
        const closing = engine.close(false).then(() => {
          events.push('store-close');
        });
        // While the in-flight sweeper query is still held, close(false) must wait and keep the pool open.
        await Bun.sleep(120);
        expect(events).toEqual(['sweep-start']);
        expect(pool.closed).toBe(false);

        releaseSweep.resolve(undefined);
        await closing;
        expect(events).toEqual(['sweep-start', 'sweep-end', 'store-close']);
        expect(pool.closed).toBe(true);
      } finally {
        releaseSweep.resolve(undefined);
        if (origSql && !pool.closed) pool.sql = origSql;
        await engine.close(true);
        await broker.close();
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'C2: startExecution does not delete an already-enqueued execution on shutdown and removePostgresExecution is guarded',
    async () => {
      const namespace = ns('start-shutdown');
      const broker = await startTcpBroker();
      const queue = new Queue(`wf_start_shutdown_${Date.now()}`, {
        connection: { host: '127.0.0.1', port: broker.port },
      });
      const store = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      const wf = new Workflow('rolling-start').step('work', async () => 'done');
      const sql = new SQL(postgresUrl!, { max: 2 });

      try {
        await store.ensureReady();
        let active = true;
        const assertActive = () => {
          if (!active) throw new WorkflowExecutionClosedError();
        };

        const execId = `wf_rolling_${Date.now()}`;
        await expect(
          startExecution(
            {
              store,
              queue,
              workflows: new Map([['rolling-start', wf]]),
              emitter: null,
              timers: new Map(),
              enqueue: async (exec) => {
                // Publish to the real queue, then simulate shutdown racing right after enqueue succeeds.
                await queue.add('wf:step', {
                  executionId: exec.id,
                  workflowName: exec.workflowName,
                  nodeIndex: exec.currentNodeIndex,
                });
                active = false;
              },
              assertActive,
            },
            'rolling-start',
            { order: 1 },
            undefined,
            { executionId: execId }
          )
        ).rejects.toThrow(WorkflowExecutionClosedError);

        // Step job was genuinely published to the real broker and the row must NOT have been deleted.
        const counts = await queue.getJobCountsAsync();
        expect(counts.waiting).toBe(1);
        const persisted = await store.get(execId);
        expect(persisted).not.toBeNull();
        expect(persisted?.id).toBe(execId);

        // Even a direct removePostgresExecution call must refuse to delete a leased execution
        const claim = await store.acquireNodeClaim(execId, 0);
        expect(claim.kind).toBe('acquired');
        try {
          const deleted = await removePostgresExecution(sql, namespace, execId);
          expect(deleted).toBe(false);
          expect(await store.get(execId)).not.toBeNull();
        } finally {
          if (claim.kind === 'acquired') await claim.lease.release();
        }
      } finally {
        queue.close();
        await Promise.allSettled([store.close(), sql.close({ timeout: 5 }), broker.close()]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'C3: updateExecutionFenced retries transient 40P01 deadlocks and lease renewal retries rapidly on error',
    async () => {
      const namespace = ns('fenced-retry');
      const store = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      const sql = new SQL(postgresUrl!, { max: 2 });
      const timers = new Set<TimerHandle>();

      try {
        await store.ensureReady();
        const now = Date.now();
        const exec: Execution = {
          id: `wf_retry_${now}`,
          workflowName: 'retry-wf',
          state: 'running',
          input: {},
          steps: {},
          currentNodeIndex: 0,
          signals: {},
          createdAt: now,
          updatedAt: now,
        };
        await store.save(exec);
        const claim = await store.acquireNodeClaim(exec.id, 0);
        expect(claim.kind).toBe('acquired');
        const token = claim.kind === 'acquired' ? claim.lease.token! : '';

        // 1. Inject one transient 40P01 deadlock on updateExecutionFenced via real-pg fault proxy
        let attempts = 0;
        const { sql: flakySql } = wrapRealPgWithFaultProxy(sql, {
          onQuery: () => {
            attempts++;
            if (attempts === 1) {
              return {
                throwError: createPgError(
                  'deadlock detected',
                  'ERR_POSTGRES_SERVER_ERROR',
                  '40P01'
                ),
              };
            }
            return 'forward';
          },
        });

        exec.steps.s1 = { status: 'completed', result: 'ok' };
        await updateExecutionFenced(flakySql, namespace, exec, token, false);
        expect(attempts).toBeGreaterThanOrEqual(2);
        const reloaded = await store.get(exec.id);
        expect(reloaded?.steps.s1?.result).toBe('ok');

        // 2. Lease renewal rapid retry after transient error (intervalMs=900ms, retry must happen < 450ms)
        const renewTimestamps: number[] = [];
        let renewFailOnce = true;
        const { sql: flakyRenewSql } = wrapRealPgWithFaultProxy(sql, {
          onQuery: () => {
            renewTimestamps.push(Date.now());
            if (renewFailOnce) {
              renewFailOnce = false;
              return {
                throwError: createPgError('transient connection reset', 'ECONNRESET'),
              };
            }
            return 'forward';
          },
        });

        let lost = false;
        const stop = startLeaseRenewalWithWatchdog({
          sql: flakyRenewSql,
          namespace,
          executionId: exec.id,
          token,
          leaseDurationMs: 2_700, // normal intervalMs = 900ms
          initialLeaseUntil: Date.now() + 2_700,
          isClosed: () => false,
          isReleased: () => false,
          timers,
          onLeaseLost: () => {
            lost = true;
          },
        });
        try {
          for (let i = 0; i < 60 && renewTimestamps.length < 2; i++) {
            await Bun.sleep(40);
          }
          expect(renewTimestamps.length).toBeGreaterThanOrEqual(2);
          const retryGapMs = renewTimestamps[1]! - renewTimestamps[0]!;
          expect(retryGapMs).toBeLessThan(650);
          expect(lost).toBe(false);
        } finally {
          stop();
          if (claim.kind === 'acquired') await claim.lease.release();
        }
      } finally {
        await Promise.allSettled([store.close(), sql.close({ timeout: 5 })]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'C4: Workflow PG leases and orphan recovery are immune to +/-60s pod clock skew',
    async () => {
      const namespace = ns('clock-skew');
      const storeA = new PostgresWorkflowStore({
        url: postgresUrl!,
        namespace,
        leaseDurationMs: 5_000,
      });
      const storeB = new PostgresWorkflowStore({
        url: postgresUrl!,
        namespace,
        leaseDurationMs: 5_000,
      });
      const origDateNow = Date.now;

      try {
        await Promise.all([storeA.ensureReady(), storeB.ensureReady()]);
        const execId = `wf_skew_${origDateNow()}`;
        const now = origDateNow();
        await storeB.save({
          id: execId,
          workflowName: 'skew-wf',
          state: 'running',
          input: {},
          steps: {},
          currentNodeIndex: 0,
          signals: {},
          createdAt: now,
          updatedAt: now,
        });

        // Pod B has host clock skewed -60s behind real time when acquiring lease
        Date.now = () => origDateNow() - 60_000;
        const claimB = await storeB.acquireNodeClaim(execId, 0);
        expect(claimB.kind).toBe('acquired');

        // Pod A has host clock skewed +60s ahead of real time
        Date.now = () => origDateNow() + 60_000;
        try {
          // Pod A must NOT steal Pod B's active lease!
          const claimA = await storeA.acquireNodeClaim(execId, 0);
          expect(claimA.kind).toBe('reject');
          if (claimA.kind === 'reject') {
            expect(claimA.reason).toBe('already-in-flight');
          }

          // Pod A's recovery sweeper must NOT reclaim Pod B's active lease!
          const orphans = await storeA.claimOrphanedRunning(['skew-wf'], 250, 10);
          expect(orphans).toHaveLength(0);

          // Pod B's local watchdog must NOT have prematurely aborted!
          if (claimB.kind === 'acquired') {
            expect(claimB.lease.signal?.aborted).toBe(false);
          }

          // Even when a +60s pod acquires its own lease, its local watchdog must NOT self-abort!
          const execId2 = `wf_skew_plus_${origDateNow()}`;
          await storeA.save({
            id: execId2,
            workflowName: 'skew-wf',
            state: 'running',
            input: {},
            steps: {},
            currentNodeIndex: 0,
            signals: {},
            createdAt: origDateNow(),
            updatedAt: origDateNow(),
          });
          const claimA2 = await storeA.acquireNodeClaim(execId2, 0);
          expect(claimA2.kind).toBe('acquired');
          await Bun.sleep(100);
          if (claimA2.kind === 'acquired') {
            expect(claimA2.lease.signal?.aborted).toBe(false);
            await claimA2.lease.release();
          }
        } finally {
          Date.now = origDateNow;
          if (claimB.kind === 'acquired') await claimB.lease.release();
        }
      } finally {
        Date.now = origDateNow;
        await Promise.allSettled([storeA.close(), storeB.close()]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'C5: Cross-pod cancel() waits for active remote node lease to unwind before running compensation',
    async () => {
      const namespace = ns('cancel-overlap');
      const broker = await startTcpBroker();
      const connection = { host: '127.0.0.1', port: broker.port };
      const queueName = `wf_cancel_overlap_${Date.now()}`;
      const timeline: string[] = [];

      let step2Started!: () => void;
      const inStep2 = new Promise<void>((r) => {
        step2Started = r;
      });

      const makeFlow = () =>
        new Workflow('cancel-order')
          .step('reserve', async () => 'reserved', {
            compensate: async () => {
              timeline.push('comp-reserve-start');
              await Bun.sleep(20);
              timeline.push('comp-reserve-end');
            },
          })
          .step(
            'ship',
            async (ctx) => {
              timeline.push('step2-start');
              step2Started();
              await new Promise<void>((_, reject) => {
                ctx.signal?.addEventListener('abort', () => {
                  // Simulate brief in-flight cleanup before exiting step handler
                  setTimeout(() => {
                    timeline.push('step2-exited');
                    reject(ctx.signal?.reason ?? new Error('aborted'));
                  }, 80);
                });
              });
              return 'shipped';
            },
            { retry: 1, timeout: 10_000 }
          );

      const podA = new Engine({
        connection,
        queueName,
        autoStart: false,
        postgres: {
          url: postgresUrl!,
          namespace,
          leaseDurationMs: 450,
          waitSweepIntervalMs: 0,
          recoverySweepIntervalMs: 0,
        },
      });
      const podB = new Engine({
        connection,
        queueName,
        autoStart: false,
        postgres: {
          url: postgresUrl!,
          namespace,
          leaseDurationMs: 450,
          waitSweepIntervalMs: 0,
          recoverySweepIntervalMs: 0,
        },
      });
      podA.register(makeFlow());
      podB.register(makeFlow());

      try {
        await Promise.all([podA.ready(), podB.ready()]);
        const run = await podA.start('cancel-order', {});
        await Promise.race([
          inStep2,
          Bun.sleep(5_000).then(() => {
            throw new Error('Timed out waiting for step2 to start');
          }),
        ]);

        const res = await podB.cancel(run.id, { reason: 'customer aborted' });
        expect(res.cancelled).toBe(true);

        const finalExec = await podB.getExecutionAsync(run.id);
        expect(finalExec?.state).toBe('cancelled');
        expect(finalExec?.rollbackStatus).toBe('completed');

        // Critical safety invariant: compensation MUST NOT start until step2 has exited!
        const step2ExitIdx = timeline.indexOf('step2-exited');
        const compStartIdx = timeline.indexOf('comp-reserve-start');
        expect(step2ExitIdx).toBeGreaterThanOrEqual(0);
        expect(compStartIdx).toBeGreaterThan(step2ExitIdx);
      } finally {
        await Promise.allSettled([podA.close(true), podB.close(true)]);
        await broker.close();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'C6: PostgresQueueManager.getQueueLimitStatus returns rateLimitTtl=0 when expired and clamps negative clock skew',
    async () => {
      const namespace = ns('ratelimit-ttl');
      const qm = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace },
      });
      const origDateNow = Date.now;
      try {
        await qm.waitUntilReady();
        const queue = `rl_skew_${Date.now()}`;
        await qm.setRateLimitDurable(queue, 10, 5_000, 100);
        await Bun.sleep(160);

        const expiredStatus = qm.getQueueLimitStatus(queue);
        expect(expiredStatus.rateLimit).toBeNull();
        expect(expiredStatus.rateLimitTtl).toBe(0);

        // Active 1000ms window under -60s pod clock skew must clamp rateLimitTtl <= duration (1000ms)
        await qm.setRateLimitDurable(queue, 10, 1_000, 60_000);
        Date.now = () => origDateNow() - 60_000;
        const skewedStatus = qm.getQueueLimitStatus(queue);
        expect(skewedStatus.rateLimit).toEqual({ max: 10, duration: 1_000 });
        expect(skewedStatus.rateLimitTtl).toBeLessThanOrEqual(1_000);
        expect(skewedStatus.rateLimitTtl).toBeGreaterThanOrEqual(0);
      } finally {
        Date.now = origDateNow;
        await qm.shutdownPostgres();
      }
    },
    15_000
  );

  test('C7: WorkflowRetentionScheduler recovers after a synchronous store throw instead of latching inFlightPromise', async () => {
    const tempDir = mkdtempSync(join(tmpdir(), 'bunqueue-wf-c7-'));
    const dbPath = join(tempDir, 'workflow.sqlite');
    const sqliteStore = new WorkflowStore(dbPath);
    const db = sqliteStore.getDatabase();
    // Fail immediately with synchronous SQLITE_BUSY when another connection holds a write lock.
    db.run('PRAGMA busy_timeout = 0');
    const locker = new Database(dbPath);
    let lockHeld = false;

    const staleAt = Date.now() - 10_000;
    for (const id of ['wf-c7-1', 'wf-c7-2']) {
      sqliteStore.save({
        id,
        workflowName: 'retention-c7',
        state: 'completed',
        input: {},
        steps: {},
        currentNodeIndex: 0,
        signals: {},
        createdAt: staleAt,
        updatedAt: staleAt,
      });
    }

    const scheduler = new WorkflowRetentionScheduler(
      toWorkflowStoreBackend(sqliteStore),
      { intervalMs: 50, maxAgeMs: 1_000, mode: 'cleanup', states: ['completed'] },
      () => true
    );
    try {
      // Hold a genuine SQLite write lock so tick 1 hits a real synchronous SQLITE_BUSY throw.
      locker.run('BEGIN IMMEDIATE');
      lockHeld = true;

      scheduler.start();
      await Bun.sleep(130);
      // Still present because cleanup() threw SQLITE_BUSY synchronously while lock was held.
      expect(sqliteStore.get('wf-c7-1')).not.toBeNull();
      expect(sqliteStore.get('wf-c7-2')).not.toBeNull();

      // Release the write lock; scheduler must NOT have latched inFlightPromise and must clean up.
      locker.run('ROLLBACK');
      lockHeld = false;

      for (let i = 0; i < 60 && sqliteStore.get('wf-c7-1') !== null; i++) {
        await Bun.sleep(25);
      }
      expect(sqliteStore.get('wf-c7-1')).toBeNull();
      expect(sqliteStore.get('wf-c7-2')).toBeNull();
    } finally {
      if (lockHeld) {
        try {
          locker.run('ROLLBACK');
        } catch {
          // Ignore rollback failure on cleanup
        }
      }
      scheduler.stop();
      await scheduler.drain();
      locker.close();
      sqliteStore.close();
      rmSync(tempDir, { recursive: true, force: true });
    }
  });
});
