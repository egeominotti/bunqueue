/**
 * Regression & invariant test for PostgreSQL workflow round-trip optimization:
 * verifies single-statement fenced/unleased writes (zero `sql.begin` + inline
 * `clock_timestamp()` under real clock; deterministic `setClock()` under simulated
 * clock) and `__now_ms` projection inside `SELECT ... FOR UPDATE` multi-statement
 * transactions against a live PostgreSQL database.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { isRealClock, resetClock, setClock, simulatedClock } from '../src/client/workflow/clock';
import { resolveWorkflowPostgresOptions } from '../src/client/workflow/postgresConfig';
import {
  failReleasedExecution,
  updateExecutionFenced,
} from '../src/client/workflow/postgresLeaseSql';
import { PostgresLeaseCoordinator } from '../src/client/workflow/postgresLeases';
import { updatePostgresExecution } from '../src/client/workflow/postgresMutations';
import {
  updateUnleasedPostgresExecution,
  wakeWaitingPostgresExecution,
} from '../src/client/workflow/postgresQueries';
import { PostgresSignalCoordinator } from '../src/client/workflow/postgresSignals';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import { WorkflowLeaseLostError } from '../src/client/workflow/storeBackend';
import type { Execution } from '../src/client/workflow/types';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL ?? Bun.env.POSTGRES_URL;

function makeExecution(overrides: Partial<Execution> = {}): Execution {
  return {
    id: 'wf_exec_1',
    workflowName: 'orders',
    state: 'running',
    input: { orderId: 101 },
    steps: {},
    currentNodeIndex: 0,
    signals: {},
    createdAt: 1_700_000_000_000,
    updatedAt: 1_700_000_000_000,
    ...overrides,
  };
}

afterEach(() => {
  resetClock();
});

describe('PostgreSQL workflow single-round-trip writes and __now_ms transaction projection', () => {
  test.skipIf(!postgresUrl)(
    'single-statement writes eliminate sql.begin + SELECT clock_timestamp() on real clock while honoring simulatedClock',
    async () => {
      expect(isRealClock()).toBe(true);

      const namespace = `repro-wf-roundtrips-${Date.now()}-${crypto.randomUUID()}`;
      const store = new PostgresWorkflowStore({
        url: postgresUrl!,
        namespace,
        leaseDurationMs: 30_000,
      });
      const rawSql = new SQL(postgresUrl!, { max: 2 });
      const pgConfig = resolveWorkflowPostgresOptions({
        url: postgresUrl!,
        namespace,
        leaseDurationMs: 30_000,
      });
      const rawLeaseCoord = new PostgresLeaseCoordinator(rawSql, pgConfig);

      let begins = 0;
      let failNextWithDeadlock = false;
      const { sql: faultSql, queries } = wrapRealPgWithFaultProxy(rawSql, {
        onBegin: () => {
          begins++;
          return 'forward';
        },
        onQuery: () => {
          if (failNextWithDeadlock) {
            failNextWithDeadlock = false;
            return { throwError: createPgError('deadlock detected', '40P01', '40P01') };
          }
          return 'forward';
        },
      });
      const resetCounters = () => {
        queries.length = 0;
        begins = 0;
      };

      const faultLeaseCoord = new PostgresLeaseCoordinator(faultSql, pgConfig);
      const faultSignalCoord = new PostgresSignalCoordinator(faultSql, namespace);

      try {
        await store.ensureReady();

        // 1. updateExecutionFenced under real clock: SINGLE auto-commit UPDATE ... RETURNING id, updated_at
        const exec1 = makeExecution({ id: 'wf_rt_fenced_1', updatedAt: 1000 });
        await store.save(exec1);
        const claim1 = await rawLeaseCoord.acquireNodeClaim(exec1.id, 0);
        expect(claim1.kind).toBe('acquired');
        if (claim1.kind !== 'acquired' || !claim1.lease.token) {
          throw new Error('expected acquired claim with token');
        }

        resetCounters();
        await updateExecutionFenced(faultSql, namespace, exec1, claim1.lease.token, false);
        expect(begins).toBe(0);
        expect(queries.length).toBe(1);
        expect(queries[0]).toContain('UPDATE bunqueue_workflow_executions');
        expect(queries[0]).toContain('FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT');
        expect(queries[0]).toContain('RETURNING id, updated_at');
        expect(exec1.updatedAt).toBeGreaterThan(1_700_000_000_000);
        expect((await store.get(exec1.id))?.updatedAt).toBe(exec1.updatedAt);

        // Clear-lease variant also runs in 1 statement without sql.begin
        resetCounters();
        await updateExecutionFenced(faultSql, namespace, exec1, claim1.lease.token, true);
        claim1.lease.markReleased?.();
        expect(begins).toBe(0);
        expect(queries.length).toBe(1);

        // Miss (0 rows) throws exact WorkflowLeaseLostError without sql.begin
        resetCounters();
        await expect(
          updateExecutionFenced(faultSql, namespace, exec1, 'tok-stale', false)
        ).rejects.toThrow(WorkflowLeaseLostError);
        expect(begins).toBe(0);
        expect(queries.length).toBe(1);

        // Transient 40P01 deadlock still retries cleanly without sql.begin
        const claim2 = await rawLeaseCoord.acquireNodeClaim(exec1.id, 0);
        expect(claim2.kind).toBe('acquired');
        if (claim2.kind !== 'acquired' || !claim2.lease.token) {
          throw new Error('expected acquired claim2 with token');
        }

        resetCounters();
        failNextWithDeadlock = true;
        await updateExecutionFenced(faultSql, namespace, exec1, claim2.lease.token, true);
        claim2.lease.markReleased?.();
        expect(begins).toBe(0);
        expect(queries.length).toBe(2); // 1 injected 40P01 + 1 real PG UPDATE

        // 2. failReleasedExecution, updatePostgresExecution, updateUnleasedPostgresExecution, wakeWaitingPostgresExecution
        const prevUpdatedAt = exec1.updatedAt;
        exec1.state = 'failed';
        resetCounters();
        await failReleasedExecution(faultSql, namespace, exec1, prevUpdatedAt);
        expect(begins).toBe(0);
        expect(queries.length).toBe(1);
        expect((await store.get(exec1.id))?.state).toBe('failed');

        const execPlain = makeExecution({ id: 'wf_rt_plain_1', updatedAt: 1000 });
        await store.save(execPlain);
        resetCounters();
        await updatePostgresExecution(faultSql, namespace, execPlain);
        expect(begins).toBe(0);
        expect(queries.length).toBe(1);
        expect(execPlain.updatedAt).toBeGreaterThan(1_700_000_000_000);

        resetCounters();
        expect(
          await updateUnleasedPostgresExecution(faultSql, namespace, execPlain, 'running', 0)
        ).toBe(true);
        expect(begins).toBe(0);
        expect(queries.length).toBe(1);

        const execWake = makeExecution({ id: 'wf_rt_wake_1', state: 'waiting', updatedAt: 1000 });
        await store.save(execWake);
        resetCounters();
        expect(await wakeWaitingPostgresExecution(faultSql, namespace, execWake, 0)).toBe(true);
        expect(begins).toBe(0);
        expect(queries.length).toBe(1);
        expect(execWake.state).toBe('running');
        expect((await store.get(execWake.id))?.state).toBe('running');

        // 3. Multi-statement sql.begin transactions project __now_ms in initial SELECT ... FOR UPDATE
        const execTx = makeExecution({ id: 'wf_rt_tx_1', state: 'waiting', updatedAt: 1000 });
        await store.save(execTx);

        resetCounters();
        const txClaim = await faultLeaseCoord.acquireNodeClaim(execTx.id, 0);
        expect(txClaim.kind).toBe('acquired');
        expect(begins).toBe(1);
        // Must be strictly 2 queries inside tx: SELECT ... __now_ms ... FOR UPDATE + UPDATE ... RETURNING *
        expect(queries.length).toBe(2);
        expect(queries[0]).toContain('AS __now_ms');
        expect(queries[0]).toContain('FOR UPDATE');
        if (txClaim.kind === 'acquired') await txClaim.lease.release();

        resetCounters();
        const signalOutcome = await faultSignalCoord.record(execTx.id, 'approved', { ok: true });
        expect(signalOutcome.found).toBe(true);
        expect(signalOutcome.resumed).toBe(true);
        expect(begins).toBe(1);
        expect(queries.length).toBe(2);
        expect(queries[0]).toContain('AS __now_ms');

        // 4. Deterministic simulatedClock fallback (!isRealClock())
        const simExec = makeExecution({ id: 'wf_rt_sim_1', state: 'running', updatedAt: 1000 });
        await store.save(simExec);
        const simClaim = await rawLeaseCoord.acquireNodeClaim(simExec.id, 0);
        expect(simClaim.kind).toBe('acquired');
        if (simClaim.kind !== 'acquired' || !simClaim.lease.token) {
          throw new Error('expected acquired simClaim with token');
        }

        const sim = simulatedClock(7, 1_777_000_000_000);
        setClock(sim);
        expect(isRealClock()).toBe(false);

        resetCounters();
        await updateExecutionFenced(faultSql, namespace, simExec, simClaim.lease.token, true);
        simClaim.lease.markReleased?.();
        expect(begins).toBe(0);
        expect(queries.length).toBe(1);
        expect(queries[0]).not.toContain('clock_timestamp()');
        expect(simExec.updatedAt).toBe(1_777_000_000_000);
        expect((await store.get(simExec.id))?.updatedAt).toBe(1_777_000_000_000);

        sim.advance(5_000);
        resetCounters();
        await updatePostgresExecution(faultSql, namespace, simExec);
        expect(begins).toBe(0);
        expect(queries.length).toBe(1);
        expect(simExec.updatedAt).toBe(1_777_000_005_000);
        expect((await store.get(simExec.id))?.updatedAt).toBe(1_777_000_005_000);
      } finally {
        resetClock();
        rawLeaseCoord.stopAll();
        faultLeaseCoord.stopAll();
        await rawSql`DELETE FROM bunqueue_workflow_executions WHERE namespace = ${namespace}`.catch(
          () => undefined
        );
        await rawSql`DELETE FROM bunqueue_workflow_executions_archive WHERE namespace = ${namespace}`.catch(
          () => undefined
        );
        await rawSql.close({ timeout: 5 });
        await store.close();
      }
    }
  );
});
