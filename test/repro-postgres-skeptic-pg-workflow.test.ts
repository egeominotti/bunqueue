import { afterAll, afterEach, describe, expect, test } from 'bun:test';
import { SQL, type TransactionSQL } from 'bun';
import { buildAppliedEventRow } from '../src/application/postgres-queue-manager/batchSnapshot';
import {
  canApplyPostgresEventDirectly,
  PostgresDirectEvents,
} from '../src/application/postgres-queue-manager/directEvents';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { resetClock, setClock, simulatedClock } from '../src/client/workflow/clock';
import { resolveWorkflowPostgresOptions } from '../src/client/workflow/postgresConfig';
import { PostgresLeaseCoordinator } from '../src/client/workflow/postgresLeases';
import {
  cancelPostgresExecution,
  updatePostgresExecution,
} from '../src/client/workflow/postgresMutations';
import { PostgresSignalCoordinator } from '../src/client/workflow/postgresSignals';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import { pack } from '../src/client/workflow/storeCodec';
import type { Execution } from '../src/client/workflow/types';
import { createDlqEntry, FailureReason } from '../src/domain/types/dlq';
import { createJob, jobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { recordPostgresJobEvents } from '../src/infrastructure/persistence/postgres/batchEvents';
import { recordPostgresCompletionEvents } from '../src/infrastructure/persistence/postgres/completionEvents';
import {
  recordPostgresEvent,
  type PostgresContext,
} from '../src/infrastructure/persistence/postgres/context';
import { drainDuePostgresCrons } from '../src/infrastructure/persistence/postgres/cronBatch';
import { claimPostgresJobs } from '../src/infrastructure/persistence/postgres/claims';
import { repairResolvedPostgresDependencyConsumers } from '../src/infrastructure/persistence/postgres/dependencyPromotion';
import { appendPostgresJobStreamChunk } from '../src/infrastructure/persistence/postgres/jobStreams';
import { discardPostgresJob } from '../src/infrastructure/persistence/postgres/terminal';
import { createCronJob } from '../src/domain/types/cron';
import { encodePostgresValue } from '../src/infrastructure/persistence/postgres/codec';
import {
  cleanupPostgresNamespace,
  deferred,
  eventually,
  postgresManagerStore,
  postgresRaceContext,
} from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const createdNamespaces: string[] = [];

function makeNamespace(label: string): string {
  const ns = `repro-skeptic-pg-wf-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  createdNamespaces.push(ns);
  return ns;
}

function makeExecution(overrides: Partial<Execution> = {}): Execution {
  return {
    id: `wf_${crypto.randomUUID().slice(0, 8)}`,
    workflowName: 'skeptic-wf',
    state: 'running',
    input: { ok: true },
    steps: {},
    currentNodeIndex: 0,
    signals: {},
    createdAt: 1_700_000_000_000,
    updatedAt: 1_700_000_000_000,
    ...overrides,
  };
}

function createMockTx(
  handler: (sql: string, values: unknown[]) => unknown | Promise<unknown>
): TransactionSQL {
  return Object.assign(
    async (strings: TemplateStringsArray, ...values: unknown[]) => {
      const sql = strings.join(' ').replace(/\s+/g, ' ').trim();
      return await handler(sql, values);
    },
    {
      array: (values: unknown) => values,
      notify: async () => {},
    }
  ) as unknown as TransactionSQL;
}

afterEach(() => {
  resetClock();
});

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of createdNamespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
}, 30_000);

describe('Pre-commit skeptic regressions: PostgreSQL HA & Workflow (unit)', () => {
  test('[SEVERE #4] recordPostgresEvent and recordPostgresCompletionEvents always insert bunqueue_events BEFORE bunqueue_metric_pending', async () => {
    const order: string[] = [];
    const fakeTx = createMockTx((sql) => {
      if (sql.includes('INSERT INTO bunqueue_events')) {
        order.push('events');
        return [{ id: 42 }];
      }
      if (sql.includes('INSERT INTO bunqueue_metric_pending')) {
        order.push('metrics');
        return [];
      }
      if (sql.includes('pg_try_advisory_xact_lock')) {
        return [{ acquired: true, pruned_ids: [], notified: true }];
      }
      return [];
    });
    const ctx = {
      sql: fakeTx as unknown as SQL,
      config: {
        url: 'postgres://unused',
        namespace: 'unit-order',
        brokerId: 'b1',
        maxQueueEvents: 1000,
        maxMetricDataPoints: 100,
      },
    } as unknown as PostgresContext;

    const job = createJob(jobId('ord-1'), 'q-ord', { data: {} }, 1_000);
    await recordPostgresEvent(fakeTx, ctx, {
      queue: job.queue,
      type: 'completed',
      jobId: job.id,
      occurredAt: 2_000,
      job,
      state: 'completed',
      result: 'ok',
    });
    expect(order).toEqual(['events', 'metrics']);

    order.length = 0;
    await recordPostgresCompletionEvents(
      fakeTx,
      ctx,
      [{ job, result: 'ok', removed: false }],
      2_000
    );
    expect(order).toEqual(['events', 'metrics']);
  });

  test('[SEVERE #4] discardPostgresJob retries transient 40P01 deadlock via runPostgresTransactionWithRetry', async () => {
    let attempts = 0;
    const fakeTx = createMockTx((sql) => {
      if (sql.includes('SELECT * FROM bunqueue_jobs')) {
        return [
          {
            namespace: 'unit-discard',
            id: 'disc-1',
            queue: 'q-disc',
            payload: encodePostgresValue(createJob(jobId('disc-1'), 'q-disc', { data: {} }, 1000)),
            state: 'waiting',
            priority: 0,
            lifo: false,
            run_at: 1000,
            created_at: 1000,
            started_at: null,
            completed_at: null,
            attempts: 0,
            max_attempts: 3,
            ttl: null,
            timeout: null,
            unique_key: null,
            unique_expires_at: null,
            custom_id: null,
            group_id: null,
            group_order: null,
            parent_id: null,
            lease_owner: null,
            lease_broker_id: null,
            lease_broker_session_id: null,
            lease_token: null,
            lease_until: null,
            lease_duration_ms: null,
            lease_renewals: 0,
            result: null,
            dlq_entry: null,
            dlq_retry_state: null,
            error: null,
            failure_reason: null,
            version: 1,
          },
        ];
      }
      if (sql.includes('clock_timestamp')) return [{ now: 2000 }];
      if (sql.includes('bunqueue_queue_state')) return [];
      if (sql.includes('UPDATE bunqueue_jobs')) {
        if (attempts === 1) {
          throw Object.assign(new Error('deadlock detected'), { errno: '40P01' });
        }
        return [];
      }
      if (sql.includes('INSERT INTO bunqueue_events')) return [{ id: 1 }];
      if (sql.includes('pg_try_advisory_xact_lock')) {
        return [{ acquired: true, pruned_ids: [], notified: true }];
      }
      return [];
    });
    const fakeSql = Object.assign(fakeTx, {
      begin: async <T>(fn: (tx: TransactionSQL) => Promise<T>): Promise<T> => {
        attempts++;
        return await fn(fakeTx);
      },
    }) as unknown as SQL;
    const ctx = {
      sql: fakeSql,
      config: {
        url: 'postgres://unused',
        namespace: 'unit-discard',
        brokerId: 'b1',
        maxQueueEvents: 1000,
        maxMetricDataPoints: 100,
      },
      postCommitMaintenance: async () => {},
    } as unknown as PostgresContext;

    expect(await discardPostgresJob(ctx, jobId('disc-1'))).toBe(true);
    expect(attempts).toBe(2);
  });

  test('[SEVERE #6] acquireNodeClaim & acquireCompensationClaim sample localBefore BEFORE awaiting DB query and wrap FOR UPDATE in MATERIALIZED CTE', async () => {
    const sim = simulatedClock(1, 10_000);
    setClock(sim);
    const seenSql: string[] = [];

    const makeRow = (state: 'running' | 'failed') => ({
      id: 'wf_fence_1',
      workflow_name: 'orders',
      state,
      input: pack({}),
      steps: pack({}),
      current_node_index: 0,
      resolved_steps: null,
      signals: pack({}),
      meta: null,
      parent_execution_id: null,
      lease_kind: null,
      lease_owner: null,
      lease_token: null,
      lease_node_index: null,
      lease_until: null,
      needs_rollback: false,
      idempotency_key: null,
      definition_hash: null,
      created_at: 9_000,
      updated_at: 9_000,
      __now_ms: 10_500n,
    });

    let currentState: 'running' | 'failed' = 'running';
    let updateDelayMs = 500;
    const txTag = createMockTx((sql) => {
      seenSql.push(sql);
      if (sql.includes('FOR UPDATE')) {
        // Simulate 600ms lock contention wait at LockRows (must NOT shorten the fresh lease).
        sim.advance(600);
        return [makeRow(currentState)];
      }
      if (sql.includes('UPDATE bunqueue_workflow_executions')) {
        // Simulate network stall AFTER localBefore was sampled BEFORE UPDATE.
        sim.advance(updateDelayMs);
        return [makeRow(currentState)];
      }
      return [];
    });
    const fakeSql = Object.assign(txTag, {
      begin: async <T>(fn: (tx: TransactionSQL) => Promise<T>): Promise<T> => await fn(txTag),
    }) as unknown as SQL;

    const cfg = resolveWorkflowPostgresOptions({
      url: 'postgres://u:p@127.0.0.1:5432/db',
      namespace: 'ns',
      leaseDurationMs: 2_000,
    });
    const coordinator = new PostgresLeaseCoordinator(fakeSql, cfg);
    try {
      const nodeClaim = await coordinator.acquireNodeClaim('wf_fence_1', 0);
      expect(nodeClaim.kind).toBe('acquired');
      expect(seenSql[0]).toMatch(/WITH\s+locked\s+AS\s+MATERIALIZED\s*\(/i);
      expect(seenSql[0]).toContain('FOR UPDATE');
      // Lock wait finished at 10_600 -> localBefore = 10_600 -> UPDATE stalled 500ms -> sim is at 11_100.
      // localLeaseUntil = 10_600 + 2_000 = 12_600 (1_500ms left, NEVER 13_100!).
      if (nodeClaim.kind === 'acquired') {
        expect(nodeClaim.lease.signal?.aborted).toBe(false);
        sim.advance(1_501);
        expect(nodeClaim.lease.signal?.aborted).toBe(true);
        await nodeClaim.lease.release();
      }

      // Extreme TCP stall > leaseDurationMs during UPDATE must self-fence synchronously without TDZ crash!
      updateDelayMs = 2_500;
      const stalledClaim = await coordinator.acquireNodeClaim('wf_fence_1', 0);
      expect(stalledClaim.kind).toBe('acquired');
      if (stalledClaim.kind === 'acquired') {
        expect(stalledClaim.lease.signal?.aborted).toBe(true);
        await stalledClaim.lease.release();
      }

      // Verify compensation claim too.
      seenSql.length = 0;
      updateDelayMs = 500;
      currentState = 'failed';
      const compClaim = await coordinator.acquireCompensationClaim('wf_fence_1');
      expect(compClaim.kind).toBe('acquired');
      expect(seenSql[0]).toMatch(/WITH\s+locked\s+AS\s+MATERIALIZED\s*\(/i);
      if (compClaim.kind === 'acquired') {
        expect(compClaim.signal?.aborted).toBe(false);
        sim.advance(1_501);
        expect(compClaim.signal?.aborted).toBe(true);
        await compClaim.release();
      }
    } finally {
      coordinator.stopAll();
    }
  });

  test('[MINOR #32] updatePostgresExecution does not overwrite exec.updatedAt with host clock when 0 rows match', async () => {
    const fakeSql = createMockTx(() => []) as unknown as SQL;
    const exec = makeExecution({ updatedAt: 1_700_000_000_123 });
    await updatePostgresExecution(fakeSql, 'ns', exec);
    expect(exec.updatedAt).toBe(1_700_000_000_123);
  });

  test('[MEDIUM #15 & #16] buildAppliedEventRow clears stale error/dlqEntry/dlqRetryState across transitions and preserves lease metadata from pulled events', () => {
    const job1 = createJob(jobId('gen-job'), 'q-gen', { data: { gen: 1 } }, 1_000);
    const dlqEntry = createDlqEntry(
      job1,
      FailureReason.ExplicitFail,
      'boom-gen-1',
      { autoRetry: false, maxAutoRetries: 0, autoRetryInterval: 0, maxAge: null, maxEntries: 100 },
      1_500
    );
    const failedRow = buildAppliedEventRow(
      {
        id: 1,
        queue: 'q-gen',
        type: 'failed',
        jobId: job1.id,
        occurredAt: 1_500,
        job: job1,
        state: 'failed',
        error: 'boom-gen-1',
        dlqEntry,
        dlqRetryState: {
          enteredAt: 1_500,
          expiresAt: null,
          attempts: [],
          retryCount: 2,
          lastRetryAt: 1_500,
          nextRetryAt: 5_000,
        },
      },
      undefined
    )!;
    expect(failedRow.error).toBe('boom-gen-1');
    expect(failedRow.dlqEntry).toEqual(dlqEntry);

    // Re-push same customId (new generation) without error/dlq fields -> MUST clear all stale fields!
    const job2 = createJob(jobId('gen-job'), 'q-gen', { data: { gen: 2 } }, 2_000);
    const repushed = buildAppliedEventRow(
      {
        id: 2,
        queue: 'q-gen',
        type: 'pushed',
        jobId: job2.id,
        occurredAt: 2_000,
        job: job2,
        state: 'waiting',
      },
      failedRow
    )!;
    expect(repushed.error).toBeNull();
    expect(repushed.dlqEntry).toBeNull();
    expect(repushed.dlqRetryState).toBeNull();

    // Pulled event with lease metadata -> MUST populate lease fields and clear stale error/dlqEntry!
    const pulled = buildAppliedEventRow(
      {
        id: 3,
        queue: 'q-gen',
        type: 'pulled',
        jobId: job2.id,
        occurredAt: 2_100,
        job: job2,
        state: 'active',
        token: 'tok-peer-1',
        leaseOwner: 'worker-b',
        leaseBrokerId: 'broker-b',
        leaseUntil: 32_100,
        leaseDurationMs: 30_000,
      },
      failedRow
    )!;
    expect(pulled.error).toBeNull();
    expect(pulled.dlqEntry).toBeNull();
    expect(pulled.dlqRetryState).toBeNull();
    expect(pulled.token).toBe('tok-peer-1');
    expect(pulled.leaseOwner).toBe('worker-b');
    expect(pulled.leaseBrokerId).toBe('broker-b');
    expect(pulled.leaseUntil).toBe(32_100);
    expect(pulled.leaseDurationMs).toBe(30_000);
    expect(pulled.leaseRenewals).toBe(0);

    // Batch completion event (no dlqEntry/dlqRetryState properties) -> MUST clear error/dlqEntry/dlqRetryState!
    const completed = buildAppliedEventRow(
      {
        id: 4,
        queue: 'q-gen',
        type: 'completed',
        jobId: job2.id,
        occurredAt: 2_500,
        job: job2,
        state: 'completed',
        result: { done: true },
      },
      {
        ...pulled,
        dlqRetryState: {
          enteredAt: 2_000,
          expiresAt: null,
          attempts: [],
          retryCount: 1,
          lastRetryAt: 2_000,
          nextRetryAt: 9_000,
        },
      }
    )!;
    expect(completed.error).toBeNull();
    expect(completed.dlqEntry).toBeNull();
    expect(completed.dlqRetryState).toBeNull();
    expect(completed.token).toBeNull();

    // Rolling-upgrade legacy pulled event WITHOUT lease metadata -> must trigger 'refresh', not direct 'apply'!
    const direct = new PostgresDirectEvents();
    const legacyPulledAction = canApplyPostgresEventDirectly(
      {
        id: 5,
        commitSeq: 5,
        queue: 'q-gen',
        type: 'pulled',
        jobId: job2.id,
        occurredAt: 2_600,
        job: job2,
        state: 'active',
      },
      direct.onEventDelivered({
        id: 5,
        commitSeq: 5,
        queue: 'q-gen',
        type: 'pulled',
        jobId: job2.id,
        occurredAt: 2_600,
        job: job2,
        state: 'active',
      }),
      false,
      false,
      false
    );
    expect(legacyPulledAction).toBe('refresh');
  });

  test('[MEDIUM #18] drainDuePostgresCrons rethrows fatal connection/auth errors instead of running serial fallback loop', async () => {
    let beginCalls = 0;
    const dueRows = Array.from({ length: 10 }, (_, i) => ({
      name: `cron-${i}`,
      next_run: 1_000,
    }));
    const fakeSql = Object.assign(
      async (strings: TemplateStringsArray) => {
        const text = strings.join(' ');
        if (text.includes('clock_timestamp')) return [{ now: 2_000 }];
        if (text.includes('FROM bunqueue_crons')) return dueRows;
        return [];
      },
      {
        array: (v: unknown) => v,
        begin: async () => {
          beginCalls++;
          throw Object.assign(new Error('connection closed'), {
            code: 'ERR_POSTGRES_CONNECTION_CLOSED',
          });
        },
      }
    ) as unknown as SQL;
    const ctx = {
      sql: fakeSql,
      config: { url: 'postgres://unused', namespace: 'unit-cron-fatal', brokerId: 'b1' },
    } as unknown as PostgresContext;

    await expect(drainDuePostgresCrons(ctx, 10)).rejects.toThrow('connection closed');
    // Must fail on the single batch attempt — NOT replay 10 serial fallback transactions!
    expect(beginCalls).toBe(1);
  });

  test('[MINOR #32] batchEvents handles >70k inserted event IDs without spread stack overflow', async () => {
    const count = 70_000;
    const jobs = Array.from({ length: count }, (_, i) =>
      createJob(jobId(`big-${i}`), 'q-big', { data: i }, 1_000)
    );
    const fakeTx = createMockTx((sql) => {
      if (sql.includes('INSERT INTO bunqueue_events')) {
        return Array.from({ length: count }, (_, i) => ({ id: i + 100 }));
      }
      if (sql.includes('pg_try_advisory_xact_lock')) {
        return [{ acquired: true, pruned_ids: [], notified: true }];
      }
      return [];
    });
    const ctx = {
      sql: fakeTx as unknown as SQL,
      config: {
        url: 'postgres://unused',
        namespace: 'unit-big-events',
        brokerId: 'b1',
        maxQueueEvents: 100_000,
      },
    } as unknown as PostgresContext;

    const ids = await recordPostgresJobEvents(
      fakeTx,
      ctx,
      jobs.map((job) => ({ job, type: 'pushed', state: 'waiting' as const })),
      1_000
    );
    expect(ids).toHaveLength(count);
    expect(ids[0]).toBe(100);
    expect(ids[count - 1]).toBe(count + 99);
  });

  test('[MINOR #32] claims.ts bounds exclusiveQueueHints LRU so ephemeral queues cannot grow unboundedly', async () => {
    const lockModes: string[] = [];
    const fakeTx = createMockTx((sql) => {
      if (sql.includes('bunqueue_brokers')) return [{ ok: true }];
      if (sql.includes('clock_timestamp')) return [{ now: 5_000 }];
      if (sql.includes('FROM bunqueue_queue_state')) {
        lockModes.push(sql.includes('FOR UPDATE') ? 'FOR UPDATE' : 'FOR SHARE');
        return [
          {
            queue: 'q',
            paused: true,
            rate_limit: 10,
            rate_duration_ms: 1000,
            rate_window_started_at: 4_500,
            rate_expires_at: null,
            rate_count: 0,
            concurrency_limit: null,
            stall_config: null,
            dlq_config: null,
            group_sequence: 0,
          },
        ];
      }
      return [];
    });
    const fakeSql = Object.assign(fakeTx, {
      begin: async <T>(fn: (tx: TransactionSQL) => Promise<T>): Promise<T> => await fn(fakeTx),
    }) as unknown as SQL;
    const ctx = {
      sql: fakeSql,
      config: {
        url: 'postgres://unused',
        namespace: 'unit-hints-lru',
        brokerId: 'b1',
        brokerSessionId: 's1',
        leaseDurationMs: 30_000,
      },
    } as unknown as PostgresContext;

    // Seed 4,200 distinct rate-limited ephemeral queues (> 4,096 LRU cap).
    for (let i = 0; i < 4_200; i++) {
      await claimPostgresJobs(ctx, {
        queue: `ephemeral-${i}`,
        count: 1,
        owner: 'w1',
        leaseDurationMs: 30_000,
      });
    }
    // Queue 4,199 is still cached -> starts directly with FOR UPDATE (1 lock query).
    lockModes.length = 0;
    await claimPostgresJobs(ctx, {
      queue: 'ephemeral-4199',
      count: 1,
      owner: 'w1',
      leaseDurationMs: 30_000,
    });
    expect(lockModes).toEqual(['FOR UPDATE']);

    // Queue 0 was evicted by the 4,096 LRU cap -> falls back to FOR SHARE first, then FOR UPDATE.
    lockModes.length = 0;
    await claimPostgresJobs(ctx, {
      queue: 'ephemeral-0',
      count: 1,
      owner: 'w1',
      leaseDurationMs: 30_000,
    });
    expect(lockModes).toEqual(['FOR SHARE', 'FOR UPDATE']);
  });
});

describe('Pre-commit skeptic regressions: PostgreSQL HA & Workflow (real PG)', () => {
  test.skipIf(!postgresUrl)(
    '[SEVERE #3] concurrent Promise.all appendPostgresJobStreamChunk produces 0 23505 errors and contiguous seq 1..N',
    async () => {
      const ns = makeNamespace('stream-concurrent');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'stream-conc-b1',
        poolSize: 12,
        pollIntervalMs: 50,
      });
      try {
        await store.initialize();
        const job = createJob(jobId('stream-conc-1'), 'q-stream', { data: { p: 1 } });
        await store.insert(job);
        const [claimed] = await store.claim('q-stream', 1, 'w-stream', 60_000);
        expect(claimed?.job.id).toBe(job.id);

        const total = 16;
        const receipts = await Promise.all(
          Array.from({ length: total }, (_, i) =>
            appendPostgresJobStreamChunk(store.context, job.id, { idx: i }, 'token', claimed.token)
          )
        );
        const seqs = receipts.map((r) => r.seq).sort((a, b) => a - b);
        expect(seqs).toEqual(Array.from({ length: total }, (_, i) => i + 1));
      } finally {
        await store.close();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    '[SEVERE #6] workflow FOR UPDATE queries evaluate clock_timestamp() AFTER LockRows completes on real PG',
    async () => {
      const ns = makeNamespace('wf-lock-ts');
      const store = new PostgresWorkflowStore({
        url: postgresUrl!,
        namespace: ns,
        leaseDurationMs: 30_000,
        poolSize: 4,
      });
      const holder = new SQL(postgresUrl!, { max: 1 });
      const locked = deferred<void>();
      const release = deferred<void>();
      const release2 = deferred<void>();
      const release3 = deferred<void>();
      let holdPromise: Promise<void> | null = null;
      try {
        await store.ensureReady();
        const exec = makeExecution({ id: 'wf_lock_ts_1', state: 'running', currentNodeIndex: 0 });
        await store.save(exec);

        // Hold FOR UPDATE on the row in tx1 for 250ms, then release.
        let releaseDbNowMs = 0;
        holdPromise = holder.begin(async (tx) => {
          await tx`
            SELECT id FROM bunqueue_workflow_executions
            WHERE namespace = ${ns} AND id = ${exec.id}
            FOR UPDATE
          `;
          locked.resolve();
          await release.promise;
          const [tsRow] = await tx<Array<{ now_ms: number | string | bigint }>>`
            SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now_ms
          `;
          releaseDbNowMs = Number(tsRow!.now_ms);
        });
        await locked.promise;

        // Start acquireNodeClaim while tx1 holds the row lock (blocks at LockRows).
        const claimPromise = store.acquireNodeClaim(exec.id, 0);
        await Bun.sleep(250);
        release.resolve();
        await holdPromise;
        holdPromise = null;

        const outcome = await claimPromise;
        expect(outcome.kind).toBe('acquired');
        try {
          const [row] = await holder<Array<{ lease_until: number | string | bigint }>>`
            SELECT lease_until FROM bunqueue_workflow_executions
            WHERE namespace = ${ns} AND id = ${exec.id}
          `;
          // lease_until = postLockNow + 30_000; if clock_timestamp() ran BEFORE LockRows,
          // postLockNow would be ~250ms BEFORE releaseDbNowMs!
          const acquiredNowMs = Number(row!.lease_until) - 30_000;
          expect(acquiredNowMs).toBeGreaterThanOrEqual(releaseDbNowMs - 5);
        } finally {
          if (outcome.kind === 'acquired') await outcome.lease.release();
        }

        // Also verify cancelPostgresExecution evaluates __now_ms AFTER LockRows!
        const locked2 = deferred<void>();
        let releaseDbNowMs2 = 0;
        holdPromise = holder.begin(async (tx) => {
          await tx`
            SELECT id FROM bunqueue_workflow_executions
            WHERE namespace = ${ns} AND id = ${exec.id}
            FOR UPDATE
          `;
          locked2.resolve();
          await release2.promise;
          const [tsRow] = await tx<Array<{ now_ms: number | string | bigint }>>`
            SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now_ms
          `;
          releaseDbNowMs2 = Number(tsRow!.now_ms);
        });
        await locked2.promise;

        const cancelPromise = cancelPostgresExecution(
          (store as unknown as { pool: { sql: SQL } }).pool.sql,
          ns,
          exec.id,
          'cancelled-after-lock',
          () => false
        );
        await Bun.sleep(250);
        release2.resolve();
        await holdPromise;
        holdPromise = null;

        const cancelled = await cancelPromise;
        expect(cancelled.cancelled).toBe(true);
        expect(cancelled.exec!.updatedAt).toBeGreaterThanOrEqual(releaseDbNowMs2 - 5);

        // Also verify PostgresSignalCoordinator.record evaluates __now_ms AFTER LockRows!
        const execSig = makeExecution({
          id: 'wf_lock_sig_1',
          state: 'waiting',
          currentNodeIndex: 0,
        });
        await store.save(execSig);
        const locked3 = deferred<void>();
        let releaseDbNowMs3 = 0;
        holdPromise = holder.begin(async (tx) => {
          await tx`
            SELECT id FROM bunqueue_workflow_executions
            WHERE namespace = ${ns} AND id = ${execSig.id}
            FOR UPDATE
          `;
          locked3.resolve();
          await release3.promise;
          const [tsRow] = await tx<Array<{ now_ms: number | string | bigint }>>`
            SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now_ms
          `;
          releaseDbNowMs3 = Number(tsRow!.now_ms);
        });
        await locked3.promise;

        const sigCoord = new PostgresSignalCoordinator(
          (store as unknown as { pool: { sql: SQL } }).pool.sql,
          ns
        );
        const sigPromise = sigCoord.record(execSig.id, 'go', { v: 1 });
        await Bun.sleep(250);
        release3.resolve();
        await holdPromise;
        holdPromise = null;

        const sigOutcome = await sigPromise;
        expect(sigOutcome.resumed).toBe(true);
        const reloadedSig = await store.get(execSig.id);
        expect(reloadedSig!.updatedAt).toBeGreaterThanOrEqual(releaseDbNowMs3 - 5);
      } finally {
        release.resolve();
        release2.resolve();
        release3.resolve();
        await holdPromise?.catch(() => undefined);
        await Promise.allSettled([store.close(), holder.close({ timeout: 5 })]);
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    '[MEDIUM #15] peer broker receives lease metadata on direct-applied remote pulled event (getLockInfo/verifyLock/renewJobLock/tokenless ack) with 0 SQL reloads',
    async () => {
      const ns = makeNamespace('peer-lease');
      const broker1 = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'peer-b1', pollIntervalMs: 25 },
      });
      const broker2 = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'peer-b2', pollIntervalMs: 25 },
      });
      try {
        await Promise.all([broker1.waitUntilReady(), broker2.waitUntilReady()]);
        let b1Loads = 0;
        const s1 = postgresManagerStore(broker1);
        const origLoad = s1.loadJobProjections.bind(s1);
        s1.loadJobProjections = async (...args) => {
          b1Loads++;
          return await origLoad(...args);
        };

        const job = await broker1.push('peer-lease-q', { data: { k: 1 } });
        const claimed = await broker2.pullWithLock('peer-lease-q', 'worker-on-b2', 0, 45_000);
        expect(claimed.job?.id).toBe(job.id);
        expect(claimed.token).toBeTruthy();

        expect(
          await eventually(() => broker1.getLockInfo(job.id)?.token === claimed.token, 5_000)
        ).toBe(true);
        const lockInfo = broker1.getLockInfo(job.id);
        expect(lockInfo).not.toBeNull();
        expect(lockInfo!.owner).toBe('worker-on-b2');
        expect(broker1.verifyLock(job.id, claimed.token!)).toBe(true);
        expect(broker1.renewJobLock(job.id, claimed.token!, 50_000)).toBe(true);
        await broker1.flushPostgresWrites();
        // Zero loadJobProjections SQL reloads needed on Broker 1!
        expect(b1Loads).toBe(0);

        // Tokenless ack from Broker 1 uses the snapshot lease token synced via the pulled event!
        await broker1.ack(job.id, { peerAcked: true });
        expect(await broker2.getJobState(job.id)).toBe('completed');
        expect(await broker2.getResultAsync(job.id)).toEqual({ peerAcked: true });
      } finally {
        await Promise.all([broker1.shutdownPostgres(), broker2.shutdownPostgres()]);
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    '[MEDIUM #17] repairResolvedPostgresDependencyConsumers skips scanning retained bunqueue_dependencies when queue has no waiting-children rows',
    async () => {
      const ns = makeNamespace('dep-guard');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'dep-guard-b1',
          pollIntervalMs: 60_000,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);

        // Seed 250 retained dependency rows in another queue (already completed / not waiting-children in target queue)
        const depRows = Array.from({ length: 250 }, (_, i) => ({
          namespace: ns,
          job_id: `retained-parent-${String(i).padStart(4, '0')}`,
          dependency_id: `retained-child-${String(i).padStart(4, '0')}`,
        }));
        await sql`
          INSERT INTO bunqueue_dependencies ${sql(depRows, 'namespace', 'job_id', 'dependency_id')}
        `;

        await sql`ANALYZE bunqueue_dependencies`;
        // Use connection-isolated EXPLAIN (ANALYZE) so parallel test traffic on shared tables cannot flake!
        const explainRows = await sql<Array<{ 'QUERY PLAN': string }>>`
          EXPLAIN (ANALYZE)
          WITH RECURSIVE has_waiting AS MATERIALIZED (
            SELECT EXISTS (
              SELECT 1
              FROM bunqueue_jobs
              WHERE namespace = ${ns}
                AND queue = 'q-no-waiting-children'
                AND state = 'waiting-children'
            ) AS present
          ),
          dep_parents(job_id) AS (
            (
              SELECT dep.job_id
              FROM bunqueue_dependencies AS dep
              WHERE (SELECT present FROM has_waiting)
                AND dep.namespace = ${ns}
              ORDER BY dep.job_id ASC
              LIMIT 1
            )
            UNION ALL
            SELECT next_dep.job_id
            FROM dep_parents
            CROSS JOIN LATERAL (
              SELECT dep.job_id
              FROM bunqueue_dependencies AS dep
              WHERE dep.namespace = ${ns}
                AND dep.job_id > dep_parents.job_id
              ORDER BY dep.job_id ASC
              LIMIT 1
            ) AS next_dep
          )
          SELECT parent.id AS parent_id, parent.payload
          FROM dep_parents
          JOIN bunqueue_jobs AS parent
            ON parent.namespace = ${ns}
           AND parent.id = dep_parents.job_id
          WHERE parent.queue = 'q-no-waiting-children'
            AND parent.state = 'waiting-children'
          ORDER BY parent.id
        `;
        const planText = explainRows.map((row) => row['QUERY PLAN']).join('\n');
        expect(planText).toContain('One-Time Filter: (InitPlan');
        expect(planText).toContain('(never executed)');

        await ctx.sql.begin(async (tx) => {
          const repaired = await repairResolvedPostgresDependencyConsumers(
            tx,
            ctx,
            'q-no-waiting-children',
            Date.now()
          );
          expect(repaired).toEqual([]);
        });
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    '[MEDIUM #18] drainDuePostgresCrons honors explicit caller limit instead of clamping up to 1000',
    async () => {
      const ns = makeNamespace('cron-limit');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'cron-lim-b1',
          pollIntervalMs: 60_000,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);
        await manager.shutdownPostgres();

        const past = Date.now() - 5_000;
        const rows = Array.from({ length: 15 }, (_, i) => {
          const name = `lim-cron-${String(i).padStart(2, '0')}`;
          const cron = createCronJob(
            { name, queue: 'q-cron-lim', data: { i }, repeatEvery: 60_000 },
            past
          );
          return {
            namespace: ns,
            name,
            payload: encodePostgresValue(cron),
            next_run: cron.nextRun,
            executions: 0,
            max_limit: null,
            updated_at: past,
          };
        });
        await sql`
          INSERT INTO bunqueue_crons ${sql(
            rows,
            'namespace',
            'name',
            'payload',
            'next_run',
            'executions',
            'max_limit',
            'updated_at'
          )}
        `;

        expect(await drainDuePostgresCrons(ctx, 0)).toBe(0);
        expect(await drainDuePostgresCrons(ctx, Number.NaN)).toBe(0);
        expect(await drainDuePostgresCrons(ctx, -5)).toBe(0);
        expect(await drainDuePostgresCrons(ctx, 5)).toBe(5);

        const [afterFive] = await sql<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs WHERE namespace = ${ns}
        `;
        expect(afterFive.count).toBe(5);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    '[SEVERE #4] concurrent discardPostgresJob vs failPostgresJob & completePostgresJob on same queue commits without AB-BA deadlock',
    async () => {
      const ns = makeNamespace('discard-fail-race');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'race-b1',
        poolSize: 12,
        pollIntervalMs: 50,
      });
      try {
        await store.initialize();
        const queue = 'q-commit-order';
        const jobs = Array.from({ length: 24 }, (_, i) =>
          createJob(jobId(`ord-race-${i}`), queue, { data: { i }, maxAttempts: 1 })
        );
        await store.insertMany(jobs);
        const claimed = await store.claim(queue, 24, 'w-race', 60_000);
        expect(claimed).toHaveLength(24);

        const outcomes = await Promise.all(
          claimed.map((item, idx) => {
            if (idx % 3 === 0) {
              return discardPostgresJob(store.context, item.job.id, item.token);
            }
            if (idx % 3 === 1) {
              return store.fail({
                id: item.job.id,
                token: item.token,
                error: `fail-${idx}`,
              });
            }
            return store.complete(item.job.id, item.token, { ok: idx }, false);
          })
        );
        expect(outcomes).toHaveLength(24);
        const completed = await store.getQueueMetrics(queue, 'completed');
        const failed = await store.getQueueMetrics(queue, 'failed');
        expect(completed.meta.count).toBe(8);
        expect(failed.meta.count).toBe(16);
      } finally {
        await store.close();
      }
    },
    20_000
  );
});
