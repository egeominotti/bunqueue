/**
 * End-to-end PostgreSQL and multi-pod Kubernetes coordination tests for
 * `bunqueue/workflow` (GitHub issue #196).
 *
 * Selected by `bun run test:postgres` (`postgres-*.test.ts`) and CI PostgreSQL legs.
 */

import { afterAll, afterEach, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { Engine, Workflow } from '../src/client/workflow';
import { abandonCompensation, runCompensation } from '../src/client/workflow/compensator';
import { WorkflowDefinitionMismatchError } from '../src/client/workflow/definitionGuard';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import { recoverExecutionCompensation } from '../src/client/workflow/recovery';
import { WorkflowLeaseLostError } from '../src/client/workflow/storeBackend';
import {
  cleanupPostgresNamespace,
  startPostgresProcessCluster,
  stopPostgresProcessCluster,
  type PostgresProcessBroker,
} from './support/postgres-process-cluster';

async function waitUntil<T>(
  check: () => Promise<T | null>,
  timeoutMs = 15_000,
  pollMs = 50
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await check();
    if (value !== null) return value;
    await Bun.sleep(pollMs);
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for workflow condition`);
}

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const workflowNamespaces: string[] = [];
const brokerNamespaces: string[] = [];
const openEngines: Engine[] = [];
const openStores: PostgresWorkflowStore[] = [];
const activeClusters: PostgresProcessBroker[][] = [];

function wfNamespace(label: string): string {
  const ns = `test-wf-pg-${label}-${Date.now()}-${crypto.randomUUID()}`;
  workflowNamespaces.push(ns);
  return ns;
}

function brokerNamespace(label: string): string {
  const ns = `test-wf-broker-${label}-${Date.now()}-${crypto.randomUUID()}`;
  brokerNamespaces.push(ns);
  return ns;
}

function trackEngine(engine: Engine): Engine {
  openEngines.push(engine);
  return engine;
}

function trackStore(store: PostgresWorkflowStore): PostgresWorkflowStore {
  openStores.push(store);
  return store;
}

async function startBrokers(label: string, count = 2): Promise<PostgresProcessBroker[]> {
  const ns = brokerNamespace(label);
  const brokers = await startPostgresProcessCluster(postgresUrl!, ns, count, {
    logLevel: 'warn',
    pollIntervalMs: 25,
    poolSize: 8,
  });
  activeClusters.push(brokers);
  return brokers;
}

async function cleanupWorkflowNamespaces(url: string, namespaces: string[]): Promise<void> {
  if (namespaces.length === 0) return;
  const sql = new SQL(url, { max: 2 });
  try {
    const [exists] = await sql<Array<{ ok: boolean }>>`
      SELECT to_regclass('bunqueue_workflow_executions') IS NOT NULL AS ok
    `;
    if (!exists?.ok) return;
    await sql.begin(async (tx) => {
      await tx`
        DELETE FROM bunqueue_workflow_executions
        WHERE namespace = ANY(${tx.array(namespaces, 'TEXT')})
      `;
      await tx`
        DELETE FROM bunqueue_workflow_executions_archive
        WHERE namespace = ANY(${tx.array(namespaces, 'TEXT')})
      `;
    });
  } finally {
    await sql.close({ timeout: 5 });
  }
}

afterEach(async () => {
  await Promise.allSettled(openEngines.splice(0).map((e) => e.close(true)));
  await Promise.allSettled(openStores.splice(0).map((s) => s.close()));
  for (const cluster of activeClusters.splice(0)) {
    await stopPostgresProcessCluster(cluster);
  }
}, 45_000);

afterAll(async () => {
  if (!postgresUrl) return;
  await cleanupWorkflowNamespaces(postgresUrl, workflowNamespaces.splice(0));
  for (const ns of brokerNamespaces.splice(0)) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
}, 45_000);

describe('PostgreSQL Workflow Engine multi-pod coordination (#196)', () => {
  test.skipIf(!postgresUrl)(
    'executes workflow steps across two pods connected to separate PostgreSQL brokers',
    async () => {
      const brokers = await startBrokers('multipod-steps', 2);
      const ns = wfNamespace('multipod-steps');
      const queueName = `wf-mp-${crypto.randomUUID()}`;
      const executedBy: Record<string, string> = {};

      const makeWorkflow = (pod: string) =>
        new Workflow<{ tier: string; items: number[] }>('order-pipeline')
          .step('validate', (ctx) => {
            executedBy.validate = pod;
            return { ok: true, count: ctx.input.items.length };
          })
          .branch((ctx) => ctx.input.tier)
          .path('pro', (w) =>
            w.step('priority-pack', () => {
              executedBy.branch = pod;
              return { lane: 'fast' };
            })
          )
          .path('std', (w) =>
            w.step('standard-pack', () => {
              executedBy.branch = pod;
              return { lane: 'normal' };
            })
          )
          .parallel((w) =>
            w.step('invoice', () => ({ invoiceId: 'inv-1' })).step('notify', () => ({ sent: true }))
          )
          .forEach(
            (ctx) => ctx.input.items,
            'process-item',
            (ctx) => ({ doubled: Number(ctx.steps.__item) * 2 })
          )
          .map('summary', (ctx) => ({
            lane: (ctx.steps['priority-pack'] as { lane: string }).lane,
            invoice: (ctx.steps.invoice as { invoiceId: string }).invoiceId,
            last: ctx.steps['process-item'],
          }));

      const podA = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[0].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );
      const podB = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[1].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );

      podA.register(makeWorkflow('pod-a'));
      podB.register(makeWorkflow('pod-b'));
      await Promise.all([podA.ready(), podB.ready()]);

      const run = await podA.start('order-pipeline', { tier: 'pro', items: [10, 20] });

      const completed = await waitUntil(
        async () => {
          const exec = await podB.getExecutionAsync(run.id);
          return exec?.state === 'completed' ? exec : null;
        },
        15_000,
        50
      );

      expect(completed.state).toBe('completed');
      expect(completed.steps.validate?.result).toEqual({ ok: true, count: 2 });
      expect(completed.steps['priority-pack']?.result).toEqual({ lane: 'fast' });
      expect(completed.steps.invoice?.result).toEqual({ invoiceId: 'inv-1' });
      expect(completed.steps.notify?.result).toEqual({ sent: true });
      expect(completed.steps['process-item:0']?.result).toEqual({ doubled: 20 });
      expect(completed.steps['process-item:1']?.result).toEqual({ doubled: 40 });
      expect(completed.steps.summary?.result).toEqual({
        lane: 'fast',
        invoice: 'inv-1',
        last: { doubled: 40 },
      });

      const fromPodA = await podA.listExecutionsAsync('order-pipeline', 'completed');
      const fromPodB = await podB.listExecutionsAsync('order-pipeline', 'completed');
      expect(fromPodA.map((e) => e.id)).toEqual([run.id]);
      expect(fromPodB.map((e) => e.id)).toEqual([run.id]);
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'delivers signals across pods atomically (concurrent race, payload-less signal, no lost update)',
    async () => {
      const brokers = await startBrokers('multipod-signals', 2);
      const ns = wfNamespace('multipod-signals');
      const queueName = `wf-sig-${crypto.randomUUID()}`;

      let releaseStep1 = (): void => undefined;
      let step1Entered = (): void => undefined;
      const entered = new Promise<void>((r) => {
        step1Entered = r;
      });
      const gate = new Promise<void>((r) => {
        releaseStep1 = r;
      });

      const buildWf = () =>
        new Workflow('approval-flow')
          .step('prepare', async () => {
            step1Entered();
            await gate;
            return { prepared: true };
          })
          .waitFor('early-ack')
          .waitFor('human-approval')
          .step('finalize', (ctx) => ({
            hadEarlyAck: Object.hasOwn(ctx.signals, 'early-ack'),
            approver: ctx.signals['human-approval'],
          }));

      const podA = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[0].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );
      const podB = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[1].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );
      podA.register(buildWf());
      podB.register(buildWf());
      await Promise.all([podA.ready(), podB.ready()]);

      const run = await podA.start('approval-flow', {});
      await entered;

      // Deliver a payload-less signal from Pod B WHILE Pod A is still inside step 1.
      // Pod A's step-completion update must not overwrite the delivered signal.
      await podB.signal(run.id, 'early-ack');
      releaseStep1();

      // Execution must pass `early-ack` immediately and park at `human-approval` (node index 2).
      await waitUntil(
        async () => {
          const exec = await podA.getExecutionAsync(run.id);
          return exec?.state === 'waiting' && exec.currentNodeIndex === 2 ? exec : null;
        },
        15_000,
        50
      );

      // Concurrent duplicate signals from both pods: strictly first-writer-wins.
      const outcomes = await Promise.allSettled([
        podA.signal(run.id, 'human-approval', { by: 'alice' }),
        podB.signal(run.id, 'human-approval', { by: 'bob' }),
      ]);
      const fulfilled = outcomes.filter((o) => o.status === 'fulfilled');
      const rejected = outcomes.filter((o) => o.status === 'rejected');
      expect(fulfilled).toHaveLength(1);
      expect(rejected).toHaveLength(1);

      const done = await waitUntil(
        async () => {
          const exec = await podB.getExecutionAsync(run.id);
          return exec?.state === 'completed' ? exec : null;
        },
        15_000,
        50
      );
      const finalResult = done.steps.finalize?.result as {
        hadEarlyAck: boolean;
        approver: { by: string };
      };
      expect(finalResult.hadEarlyAck).toBe(true);
      expect(['alice', 'bob']).toContain(finalResult.approver.by);
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'sweeps expired waitFor gate and compensates on surviving pod after parking pod is killed',
    async () => {
      const brokers = await startBrokers('multipod-wait-sweep', 2);
      const ns = wfNamespace('multipod-wait-sweep');
      const queueName = `wf-sweep-${crypto.randomUUID()}`;
      const compensatedOn: string[] = [];

      const makeWf = (pod: string) =>
        new Workflow('timed-approval')
          .step('reserve', () => ({ reserved: true }), {
            compensate: () => {
              compensatedOn.push(pod);
            },
          })
          .waitFor('approval', { timeout: 300 })
          .step('commit', () => ({ committed: true }));

      const podA = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[0].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );
      podA.register(makeWf('pod-a'));
      await podA.ready();

      const run = await podA.start('timed-approval', {});
      await waitUntil(
        async () => {
          const exec = await podA.getExecutionAsync(run.id);
          return exec?.state === 'waiting' ? exec : null;
        },
        15_000,
        50
      );

      // Simulate Kubernetes SIGKILL / pod eviction of Pod A right after parking.
      await podA.close(true);

      // Pod B boots with the background wait sweeper enabled and NEVER calls recover().
      const podB = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[1].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 100 },
          queueName,
        })
      );
      podB.register(makeWf('pod-b'));
      await podB.ready();

      const failed = await waitUntil(
        async () => {
          const exec = await podB.getExecutionAsync(run.id);
          return exec?.state === 'failed' && exec.rollbackStatus === 'completed' ? exec : null;
        },
        15_000,
        50
      );

      expect(failed.failureReason).toContain('timed out');
      expect(failed.steps.reserve?.compensation?.status).toBe('compensated');
      expect(compensatedOn).toEqual(['pod-b']);
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'enforces cross-pod node leases, stale-write fencing, and exclusive compensation claims',
    async () => {
      const ns = wfNamespace('leases');
      const storeA = trackStore(
        new PostgresWorkflowStore({
          url: postgresUrl!,
          namespace: ns,
          leaseDurationMs: 400,
          waitSweepIntervalMs: 0,
        })
      );
      const storeB = trackStore(
        new PostgresWorkflowStore({
          url: postgresUrl!,
          namespace: ns,
          leaseDurationMs: 400,
          waitSweepIntervalMs: 0,
        })
      );
      await Promise.all([storeA.ensureReady(), storeB.ensureReady()]);

      const now = Date.now();
      const execId = `wf_lease_${crypto.randomUUID()}`;
      await storeA.save({
        id: execId,
        workflowName: 'lease-wf',
        state: 'running',
        input: {},
        steps: {},
        currentNodeIndex: 0,
        signals: {},
        createdAt: now,
        updatedAt: now,
      });

      const claimA = await storeA.acquireNodeClaim(execId, 0);
      expect(claimA.kind).toBe('acquired');
      if (claimA.kind !== 'acquired') throw new Error('expected claimA acquired');

      // Pod B cannot claim the same active node while Pod A holds a live lease.
      const blockedB = await storeB.acquireNodeClaim(execId, 0);
      expect(blockedB).toEqual({ kind: 'reject', reason: 'already-in-flight' });

      // Simulate lease expiry (e.g. Pod A hung past leaseDurationMs) and takeover by Pod B.
      const rawSql = new SQL(postgresUrl!, { max: 1 });
      try {
        await rawSql`
          UPDATE bunqueue_workflow_executions
          SET lease_until = ${Date.now() - 100}
          WHERE namespace = ${ns} AND id = ${execId}
        `;
      } finally {
        await rawSql.close({ timeout: 5 });
      }

      const claimB = await storeB.acquireNodeClaim(execId, 0);
      expect(claimB.kind).toBe('acquired');
      if (claimB.kind !== 'acquired') throw new Error('expected claimB acquired');

      // Pod B writes step progress; stale Pod A attempting update MUST be fenced out.
      claimB.exec.steps.step1 = { status: 'completed', result: 'from-pod-b' };
      await claimB.lease.update(claimB.exec);

      claimA.exec.steps.step1 = { status: 'completed', result: 'stale-pod-a' };
      await expect(claimA.lease.update(claimA.exec)).rejects.toBeInstanceOf(WorkflowLeaseLostError);

      // Authoritative row still holds Pod B's write.
      const authoritative = await storeB.get(execId);
      expect(authoritative?.steps.step1?.result).toBe('from-pod-b');

      await claimA.lease.release();
      // Releasing stale Pod A must not revoke Pod B's active lease.
      claimB.exec.currentNodeIndex = 1;
      await claimB.lease.advanceAndRelease(claimB.exec);

      // Live running executions must NOT be granted a compensation lease.
      const liveComp = await storeA.acquireCompensationClaim(execId);
      expect(liveComp).toEqual({ kind: 'not-compensatable', state: 'running' });

      // Transition to failed before testing cross-pod compensation claim exclusivity.
      const claimFail = await storeA.acquireNodeClaim(execId, 1);
      expect(claimFail.kind).toBe('acquired');
      if (claimFail.kind !== 'acquired') throw new Error('expected claimFail acquired');
      claimFail.exec.state = 'failed';
      claimFail.exec.failureReason = 'boom';
      await claimFail.lease.failAndRelease(claimFail.exec);

      // Compensation claim exclusivity across two stores.
      const compA = await storeA.acquireCompensationClaim(execId);
      expect(compA.kind).toBe('acquired');
      if (compA.kind !== 'acquired') throw new Error('expected compA acquired');

      const compB = await storeB.acquireCompensationClaim(execId);
      expect(compB.kind).toBe('claim-lost');
      if (compB.kind !== 'claim-lost') throw new Error('expected compB claim-lost');
      expect(compB.remoteActive).toBe(true);

      await compA.release();
      await compB.settled;

      const compBAfter = await storeB.acquireCompensationClaim(execId);
      expect(compBAfter.kind).toBe('acquired');
      if (compBAfter.kind === 'acquired') await compBAfter.release();
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'supports cross-pod saga compensation, compensation-stuck resume/abandon, nested sub-workflows, and live-lease-safe recovery',
    async () => {
      const brokers = await startBrokers('multipod-saga', 2);
      const ns = wfNamespace('multipod-saga');
      const queueName = `wf-saga-${crypto.randomUUID()}`;
      let failUndo = true;
      let undoCalls = 0;

      const buildChild = () =>
        new Workflow<{ amount: number }>('charge-child').step(
          'charge',
          (ctx) => ({
            charged: ctx.input.amount,
          }),
          {
            compensate: () => {
              undoCalls++;
              if (failUndo) throw new Error('refund gateway down');
            },
          }
        );

      const buildParent = () =>
        new Workflow<{ amount: number }>('checkout-parent')
          .step('reserve-stock', () => ({ reserved: true }), {
            compensate: () => undefined,
          })
          .subWorkflow('charge-child', (ctx) => ({ amount: ctx.input.amount }), {
            pollInterval: 25,
            timeout: 10_000,
          })
          .step(
            'ship',
            () => {
              throw new Error('carrier rejected');
            },
            { retry: 1 }
          );

      const podA = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[0].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );
      const podB = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[1].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );
      podA.register(buildChild()).register(buildParent());
      podB.register(buildChild()).register(buildParent());
      await Promise.all([podA.ready(), podB.ready()]);

      const run = await podA.start('checkout-parent', { amount: 99 });

      const stuck = await waitUntil(
        async () => {
          const exec = await podB.getExecutionAsync(run.id);
          return exec?.state === 'compensation-stuck' ? exec : null;
        },
        15_000,
        50
      );
      expect(stuck.rollbackStatus).toBe('stuck');
      expect(undoCalls).toBe(1);

      // Operator resumes compensation from Pod B once gateway recovers.
      failUndo = false;
      await podB.resumeCompensation(run.id);

      const recovered = await podA.getExecutionAsync(run.id);
      expect(recovered?.state).toBe('failed');
      expect(recovered?.rollbackStatus).toBe('completed');
      expect(undoCalls).toBe(2);

      // Second run: park again and abandon from Pod B.
      failUndo = true;
      const run2 = await podA.start('checkout-parent', { amount: 50 });
      await waitUntil(
        async () => {
          const exec = await podB.getExecutionAsync(run2.id);
          return exec?.state === 'compensation-stuck' ? exec : null;
        },
        15_000,
        50
      );
      await podB.abandonCompensation(run2.id);
      const abandoned = await podA.getExecutionAsync(run2.id);
      expect(abandoned?.state).toBe('failed');
      expect(abandoned?.rollbackStatus).toBe('stuck');
      expect(abandoned?.steps['sub:charge-child']?.compensation?.status).toBe(
        'compensation-failed'
      );
      expect(abandoned?.steps['reserve-stock']?.compensation?.status).toBe('compensation-skipped');
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'isolates namespaces, enforces definition hash on ready(), handles concurrent schema init, and archives/cleans safely',
    async () => {
      const nsA = wfNamespace('ns-a');
      const nsB = wfNamespace('ns-b');

      // 5 stores initializing concurrently must not collide on DDL.
      const stores = Array.from({ length: 5 }, () =>
        trackStore(
          new PostgresWorkflowStore({ url: postgresUrl!, namespace: nsA, waitSweepIntervalMs: 0 })
        )
      );
      await Promise.all(stores.map((s) => s.ensureReady()));

      const storeB = trackStore(
        new PostgresWorkflowStore({ url: postgresUrl!, namespace: nsB, waitSweepIntervalMs: 0 })
      );
      await storeB.ensureReady();

      const now = Date.now();
      await stores[0].save({
        id: 'wf_active_1',
        workflowName: 'versioned-wf',
        state: 'running',
        input: {},
        steps: {},
        currentNodeIndex: 0,
        signals: {},
        definitionHash: 'old-hash',
        createdAt: now - 5_000,
        updatedAt: now - 5_000,
      });
      await stores[0].save({
        id: 'wf_done_1',
        workflowName: 'versioned-wf',
        state: 'completed',
        input: {},
        steps: {},
        currentNodeIndex: 1,
        signals: {},
        createdAt: now - 4_000,
        updatedAt: now - 4_000,
      });
      // Uncompensated failed row must be retained by cleanup and archive!
      await stores[0].save({
        id: 'wf_unwound_pending',
        workflowName: 'versioned-wf',
        state: 'failed',
        input: {},
        steps: {},
        currentNodeIndex: 0,
        signals: {},
        createdAt: now - 3_000,
        updatedAt: now - 3_000,
      });

      // Namespace B sees zero rows from Namespace A.
      expect(await storeB.list()).toEqual([]);

      // Registering a mismatched definition fails fast in engine.ready().
      const engine = trackEngine(
        new Engine({
          embedded: true,
          queueName: `wf-def-${crypto.randomUUID()}`,
          postgres: { url: postgresUrl!, namespace: nsA, waitSweepIntervalMs: 0 },
        })
      );
      engine.register(new Workflow('versioned-wf').step('new-step', () => ({ v: 2 })));
      await expect(engine.ready()).rejects.toBeInstanceOf(WorkflowDefinitionMismatchError);

      // Archive moves only eligible terminal rows (retains uncompensated failure and running row).
      expect(await stores[0].archive(0)).toBe(1);
      expect(await stores[0].getArchivedCount()).toBe(1);
      expect(await stores[0].get('wf_done_1')).toBeNull();
      expect(await stores[0].get('wf_unwound_pending')).not.toBeNull();
      expect(await stores[0].get('wf_active_1')).not.toBeNull();

      // Cleanup also retains uncompensated failure.
      expect(await stores[0].cleanup(0)).toBe(0);
      expect(await stores[0].get('wf_unwound_pending')).not.toBeNull();
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'recover() skips executions actively leased by another pod and recovers unleased orphans',
    async () => {
      const brokers = await startBrokers('multipod-recover', 2);
      const ns = wfNamespace('multipod-recover');
      const queueName = `wf-rec-${crypto.randomUUID()}`;

      let releaseSlow = (): void => undefined;
      let enteredSlow = (): void => undefined;
      const slowStarted = new Promise<void>((r) => {
        enteredSlow = r;
      });
      const slowGate = new Promise<void>((r) => {
        releaseSlow = r;
      });
      let slowRuns = 0;

      const buildWf = () =>
        new Workflow<{ mode: 'slow' | 'orphan' }>('recover-wf').step('work', async (ctx) => {
          if (ctx.input.mode === 'slow') {
            slowRuns++;
            enteredSlow();
            await slowGate;
          }
          return { mode: ctx.input.mode };
        });

      const podA = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[0].port, pingInterval: 0 },
          postgres: {
            url: postgresUrl!,
            namespace: ns,
            leaseDurationMs: 10_000,
            waitSweepIntervalMs: 0,
          },
          queueName,
        })
      );
      const podB = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[1].port, pingInterval: 0 },
          postgres: {
            url: postgresUrl!,
            namespace: ns,
            leaseDurationMs: 10_000,
            waitSweepIntervalMs: 0,
          },
          queueName,
        })
      );
      podA.register(buildWf());
      podB.register(buildWf());
      await Promise.all([podA.ready(), podB.ready()]);

      const liveRun = await podA.start('recover-wf', { mode: 'slow' });
      await slowStarted;

      // Insert an orphaned unleased running execution directly in Postgres (as if a pod crashed
      // after persisting the row before publishing the job).
      const orphanStore = trackStore(
        new PostgresWorkflowStore({ url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 })
      );
      const orphanId = `wf_orphan_${crypto.randomUUID()}`;
      const now = Date.now();
      await orphanStore.save({
        id: orphanId,
        workflowName: 'recover-wf',
        state: 'running',
        input: { mode: 'orphan' },
        steps: {},
        currentNodeIndex: 0,
        signals: {},
        createdAt: now,
        updatedAt: now,
      });

      const recovered = await podB.recover();
      expect(recovered.running).toBe(1);

      const orphanDone = await waitUntil(
        async () => {
          const exec = await podB.getExecutionAsync(orphanId);
          return exec?.state === 'completed' ? exec : null;
        },
        15_000,
        50
      );
      expect(orphanDone.steps.work?.result).toEqual({ mode: 'orphan' });

      releaseSlow();
      const liveDone = await waitUntil(
        async () => {
          const exec = await podA.getExecutionAsync(liveRun.id);
          return exec?.state === 'completed' ? exec : null;
        },
        15_000,
        50
      );
      expect(liveDone.steps.work?.result).toEqual({ mode: 'slow' });
      expect(slowRuns).toBe(1);
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'arbitrates concurrent recordSignal versus expireWait across pods first-writer-wins',
    async () => {
      const ns = wfNamespace('signal-vs-expiry');
      const storeA = trackStore(
        new PostgresWorkflowStore({ url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 })
      );
      const storeB = trackStore(
        new PostgresWorkflowStore({ url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 })
      );
      await Promise.all([storeA.ensureReady(), storeB.ensureReady()]);

      for (let round = 0; round < 5; round++) {
        const now = Date.now();
        const id = `wf_race_${round}_${crypto.randomUUID()}`;
        const base = {
          id,
          workflowName: 'race-wf',
          state: 'waiting' as const,
          input: {},
          steps: { '__waitFor:go': { status: 'running' as const, startedAt: now - 10_000 } },
          currentNodeIndex: 0,
          signals: {},
          createdAt: now - 10_000,
          updatedAt: now - 10_000,
        };
        await storeA.save(base);

        const failedCopy = {
          ...base,
          state: 'failed' as const,
          failureReason: 'Signal "go" timed out',
        };

        const [sigRes, expRes] = await Promise.allSettled([
          storeA.recordSignal(id, 'go', { round }),
          storeB.expireWait(failedCopy, 'go', 0),
        ]);

        if (expRes.status === 'fulfilled' && expRes.value.kind === 'expired') {
          // Expiry won: signal MUST have been rejected as non-live.
          expect(sigRes.status).toBe('rejected');
          const row = await storeA.get(id);
          expect(row?.state).toBe('failed');
          expect(Object.hasOwn(row?.signals ?? {}, 'go')).toBe(false);
        } else {
          // Signal won: expiry MUST see 'signalled' (or 'moved'), never 'expired'.
          expect(sigRes.status).toBe('fulfilled');
          expect(expRes.status).toBe('fulfilled');
          if (expRes.status === 'fulfilled') {
            expect(['signalled', 'moved']).toContain(expRes.value.kind);
          }
          const row = await storeB.get(id);
          expect(row?.state).toBe('running');
          expect(row?.signals.go).toEqual({ round });
        }
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'rejects overlapping resumeCompensation from a second pod while first pod is actively unwinding',
    async () => {
      const brokers = await startBrokers('multipod-concurrent-resume', 2);
      const ns = wfNamespace('multipod-concurrent-resume');
      const queueName = `wf-cresume-${crypto.randomUUID()}`;
      let failUndo = true;
      let releaseResume = (): void => undefined;
      let resumeEntered = (): void => undefined;
      const entered = new Promise<void>((r) => {
        resumeEntered = r;
      });
      const gate = new Promise<void>((r) => {
        releaseResume = r;
      });
      let undoRuns = 0;

      const buildWf = () =>
        new Workflow('concurrent-resume')
          .step('debit', () => ({ debited: true }), {
            compensate: async () => {
              undoRuns++;
              if (failUndo) throw new Error('bank unreachable');
              resumeEntered();
              await gate;
            },
          })
          .step(
            'deliver',
            () => {
              throw new Error('delivery failed');
            },
            { retry: 1 }
          );

      const podA = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[0].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );
      const podB = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[1].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );
      podA.register(buildWf());
      podB.register(buildWf());
      await Promise.all([podA.ready(), podB.ready()]);

      const run = await podA.start('concurrent-resume', {});
      await waitUntil(
        async () => {
          const exec = await podB.getExecutionAsync(run.id);
          return exec?.state === 'compensation-stuck' ? exec : null;
        },
        15_000,
        50
      );
      expect(undoRuns).toBe(1);

      failUndo = false;
      const resumeA = podA.resumeCompensation(run.id);
      await entered;

      // While Pod A holds the PG compensation lease, Pod B must fail fast instead of double-compensating.
      await expect(podB.resumeCompensation(run.id)).rejects.toThrow(
        /not a parked unwind|already being rolled back/
      );
      await expect(podB.abandonCompensation(run.id)).rejects.toThrow(
        /not a parked unwind|already being rolled back/
      );

      releaseResume();
      await resumeA;

      const finalRow = await podB.getExecutionAsync(run.id);
      expect(finalRow?.state).toBe('failed');
      expect(finalRow?.rollbackStatus).toBe('completed');
      expect(undoRuns).toBe(2);
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'fences recovery wakeWaiting, unleased updates, listRecoverable active waits, and restoreSignalWait against live pod leases',
    async () => {
      const ns = wfNamespace('fenced-recovery-and-signals');
      const storeA = trackStore(
        new PostgresWorkflowStore({
          url: postgresUrl!,
          namespace: ns,
          leaseDurationMs: 10_000,
          waitSweepIntervalMs: 0,
        })
      );
      const storeB = trackStore(
        new PostgresWorkflowStore({
          url: postgresUrl!,
          namespace: ns,
          leaseDurationMs: 10_000,
          waitSweepIntervalMs: 0,
        })
      );
      await Promise.all([storeA.ensureReady(), storeB.ensureReady()]);

      const now = Date.now();
      const id = `wf_fence_rec_${crypto.randomUUID()}`;
      const waitingExec = {
        id,
        workflowName: 'fenced-wait',
        state: 'waiting' as const,
        input: {},
        steps: { '__waitFor:go': { status: 'running' as const, startedAt: now } },
        currentNodeIndex: 0,
        signals: {},
        createdAt: now,
        updatedAt: now,
      };
      await storeA.save(waitingExec);

      // Pod A claims node 0 while the row is still 'waiting' (e.g. re-entering runWaitFor).
      const claimA = await storeA.acquireNodeClaim(id, 0);
      expect(claimA.kind).toBe('acquired');
      if (claimA.kind !== 'acquired') throw new Error('expected claimA acquired');

      // Pod B must NOT see a leased waiting row as recoverable, and conditional recovery writes must fail.
      const recoverableWhileLeased = await storeB.listRecoverable({ includeOwnedWaits: true });
      expect(recoverableWhileLeased.some((e) => e.id === id)).toBe(false);
      expect(await storeB.wakeWaiting({ ...waitingExec }, 0)).toBe(false);
      expect(await storeB.updateIfUnleased({ ...waitingExec }, 'waiting', 0)).toBe(false);

      // Complete the execution on Pod A; a stale recovery snapshot on Pod B must never resurrect it.
      claimA.exec.state = 'completed';
      claimA.exec.currentNodeIndex = 1;
      await claimA.lease.advanceAndRelease(claimA.exec);

      expect(await storeB.wakeWaiting({ ...waitingExec }, 0)).toBe(false);
      expect(await storeB.updateIfUnleased({ ...waitingExec }, 'waiting', 0)).toBe(false);
      const afterComplete = await storeB.get(id);
      expect(afterComplete?.state).toBe('completed');
      expect(afterComplete?.currentNodeIndex).toBe(1);

      // Signal + restoreSignalWait race: once Pod B claims the resumed row, Pod A cannot revert it to 'waiting'.
      const sigId = `wf_restore_race_${crypto.randomUUID()}`;
      await storeA.save({
        id: sigId,
        workflowName: 'restore-wait',
        state: 'waiting',
        input: {},
        steps: {},
        currentNodeIndex: 0,
        signals: {},
        createdAt: now,
        updatedAt: now,
      });
      const sigOutcome = await storeA.recordSignal(sigId, 'go', { ok: true });
      expect(sigOutcome.resumed).toBe(true);

      const claimB = await storeB.acquireNodeClaim(sigId, 0);
      expect(claimB.kind).toBe('acquired');
      if (claimB.kind !== 'acquired') throw new Error('expected claimB acquired');

      expect(await storeA.restoreSignalWait(sigId, 'go', 0)).toBe(false);
      const stillRunning = await storeB.get(sigId);
      expect(stillRunning?.state).toBe('running');
      await claimB.lease.release();
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'reloads authoritative row under compensation lease so stale snapshots cannot double-compensate or reopen abandoned rollbacks',
    async () => {
      const ns = wfNamespace('comp-toctou');
      const storeA = trackStore(
        new PostgresWorkflowStore({ url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 })
      );
      const storeB = trackStore(
        new PostgresWorkflowStore({ url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 })
      );
      await Promise.all([storeA.ensureReady(), storeB.ensureReady()]);

      let refundCalls = 0;
      const wf = new Workflow('comp-toctou-wf')
        .step('charge', () => ({ ok: true }), {
          compensate: () => {
            refundCalls++;
          },
        })
        .step('ship', () => ({ ok: true }));

      // Case 1: Pod A finishes compensation; Pod B holds stale pre-unwind snapshot -> zero double refund.
      const now = Date.now();
      const id1 = `wf_toctou_done_${crypto.randomUUID()}`;
      await storeA.save({
        id: id1,
        workflowName: 'comp-toctou-wf',
        state: 'failed',
        input: {},
        steps: {
          charge: {
            status: 'completed',
            startedAt: now - 20,
            completedAt: now - 10,
            result: { ok: true },
          },
          ship: { status: 'failed', startedAt: now - 5, error: 'ship failed' },
        },
        currentNodeIndex: 1,
        signals: {},
        definitionHash: wf.seal(),
        createdAt: now - 20,
        updatedAt: now - 5,
      });

      const staleBeforeUnwind = await storeB.get(id1);
      expect(staleBeforeUnwind).not.toBeNull();
      const firstRun = await runCompensation(staleBeforeUnwind!, wf, storeA, null);
      expect(firstRun).toBe('ran');
      expect(refundCalls).toBe(1);

      // Re-run with a stale pre-unwind copy representing Pod B winning the lease right after Pod A released it.
      const staleCopy = {
        ...staleBeforeUnwind!,
        state: 'failed' as const,
        rollbackStatus: undefined,
        steps: {
          charge: {
            status: 'completed' as const,
            startedAt: now - 20,
            completedAt: now - 10,
            result: { ok: true },
          },
          ship: { status: 'failed' as const, startedAt: now - 5, error: 'ship failed' },
        },
      };
      const secondRun = await runCompensation(staleCopy, wf, storeB, null);
      expect(secondRun).toBe('already-settled');
      expect(refundCalls).toBe(1);

      // Case 2: Pod A abandons a parked unwind; Pod B holds stale 'compensation-stuck' snapshot -> rejected.
      const id2 = `wf_toctou_abandon_${crypto.randomUUID()}`;
      await storeA.save({
        id: id2,
        workflowName: 'comp-toctou-wf',
        state: 'compensation-stuck',
        rollbackStatus: 'stuck',
        input: {},
        steps: {
          charge: {
            status: 'completed',
            startedAt: now - 20,
            completedAt: now - 10,
            result: { ok: true },
            compensation: { status: 'compensation-failed', error: 'bank down', at: now - 3 },
          },
          ship: { status: 'failed', startedAt: now - 5, error: 'ship failed' },
        },
        currentNodeIndex: 1,
        signals: {},
        definitionHash: wf.seal(),
        createdAt: now - 20,
        updatedAt: now - 5,
      });

      const staleParked = await storeB.get(id2);
      expect(staleParked?.state).toBe('compensation-stuck');

      const abandonClaim = await storeA.acquireCompensationClaim(id2);
      expect(abandonClaim.kind).toBe('acquired');
      if (abandonClaim.kind !== 'acquired') throw new Error('expected abandonClaim acquired');
      try {
        const freshForAbandon = (await storeA.get(id2))!;
        await abandonCompensation(freshForAbandon, wf, storeA, null, undefined, (v) =>
          abandonClaim.update(v)
        );
      } finally {
        await abandonClaim.release();
      }

      await expect(
        runCompensation(staleParked!, wf, storeB, null, undefined, {
          retryFailed: true,
          requireParked: true,
        })
      ).rejects.toThrow(/not a parked unwind/);
      expect(refundCalls).toBe(1);
      const afterAbandon = await storeB.get(id2);
      expect(afterAbandon?.state).toBe('failed');
      expect(afterAbandon?.rollbackStatus).toBe('stuck');
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'protects failReleasedExecution from successor pod takeover, serializes parallel lease writes, resolves settled on close, and validates maintenance cutoffs',
    async () => {
      const ns = wfNamespace('lease-and-maintenance-hardening');
      const storeA = trackStore(
        new PostgresWorkflowStore({
          url: postgresUrl!,
          namespace: ns,
          leaseDurationMs: 10_000,
          waitSweepIntervalMs: 0,
        })
      );
      const storeB = trackStore(
        new PostgresWorkflowStore({
          url: postgresUrl!,
          namespace: ns,
          leaseDurationMs: 10_000,
          waitSweepIntervalMs: 0,
        })
      );
      await Promise.all([storeA.ensureReady(), storeB.ensureReady()]);

      const now = Date.now();
      const id = `wf_fail_rel_${crypto.randomUUID()}`;
      await storeA.save({
        id,
        workflowName: 'hardening-wf',
        state: 'running',
        input: {},
        steps: {},
        currentNodeIndex: 0,
        signals: {},
        createdAt: now,
        updatedAt: now,
      });

      // Serialized concurrent lease.update() writes (parallel branch safety).
      const claim0 = await storeA.acquireNodeClaim(id, 0);
      expect(claim0.kind).toBe('acquired');
      if (claim0.kind !== 'acquired') throw new Error('expected claim0 acquired');
      await Promise.all(
        Array.from({ length: 20 }, (_, i) => {
          claim0.exec.steps[`branch_${i}`] = { status: 'completed', result: i };
          return claim0.lease.update(claim0.exec);
        })
      );
      const afterParallel = await storeB.get(id);
      for (let i = 0; i < 20; i++) {
        expect(afterParallel?.steps[`branch_${i}`]?.result).toBe(i);
      }

      // Advance to node 1 on Pod A, then Pod B claims node 1 and its lease expires (token still set).
      claim0.exec.currentNodeIndex = 1;
      await claim0.lease.advanceAndRelease(claim0.exec);

      const claim1 = await storeB.acquireNodeClaim(id, 1);
      expect(claim1.kind).toBe('acquired');
      if (claim1.kind !== 'acquired') throw new Error('expected claim1 acquired');

      const rawSql = new SQL(postgresUrl!, { max: 1 });
      try {
        await rawSql`
          UPDATE bunqueue_workflow_executions
          SET lease_until = ${Date.now() - 100}
          WHERE namespace = ${ns} AND id = ${id}
        `;
      } finally {
        await rawSql.close({ timeout: 5 });
      }

      // Pod A's post-advance failAndRelease MUST reject even though Pod B's lease timestamp expired.
      claim0.exec.state = 'failed';
      claim0.exec.failureReason = 'late enqueue error';
      await expect(claim0.lease.failAndRelease(claim0.exec)).rejects.toBeInstanceOf(
        WorkflowLeaseLostError
      );
      const stillRunningAt1 = await storeB.get(id);
      expect(stillRunningAt1?.state).toBe('running');
      expect(stillRunningAt1?.currentNodeIndex).toBe(1);

      // Transition to failed and verify close() interrupts pending remote compensation settled waiters.
      claim1.exec.state = 'failed';
      claim1.exec.rollbackStatus = undefined;
      await claim1.lease.failAndRelease(claim1.exec);

      const compA = await storeA.acquireCompensationClaim(id);
      expect(compA.kind).toBe('acquired');
      if (compA.kind !== 'acquired') throw new Error('expected compA acquired');

      const waiterStore = new PostgresWorkflowStore({
        url: postgresUrl!,
        namespace: ns,
        leaseDurationMs: 10_000,
        waitSweepIntervalMs: 0,
      });
      await waiterStore.ensureReady();
      const compWaiter = await waiterStore.acquireCompensationClaim(id);
      expect(compWaiter.kind).toBe('claim-lost');
      if (compWaiter.kind !== 'claim-lost') throw new Error('expected claim-lost');

      const settledPromise = compWaiter.settled;
      const closeStart = Date.now();
      await waiterStore.close();
      await settledPromise;
      expect(Date.now() - closeStart).toBeLessThan(2_000);
      await compA.release();

      // Maintenance maxAgeMs validation & fractional cutoff safety.
      await expect(storeA.cleanup(Number.NaN)).rejects.toThrow(RangeError);
      await expect(storeA.archive(Number.POSITIVE_INFINITY)).rejects.toThrow(RangeError);
      expect(await storeA.cleanup(0.5)).toBeGreaterThanOrEqual(0);
      expect(await storeA.archive(0.5)).toBeGreaterThanOrEqual(0);
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'stamps fresh post-lock lease_until after FOR UPDATE contention and survives isolated child lease loss during parent unwind',
    async () => {
      const ns = wfNamespace('post-lock-lease-and-child-loss');
      const storeA = trackStore(
        new PostgresWorkflowStore({
          url: postgresUrl!,
          namespace: ns,
          leaseDurationMs: 500,
          waitSweepIntervalMs: 0,
        })
      );
      const storeB = trackStore(
        new PostgresWorkflowStore({
          url: postgresUrl!,
          namespace: ns,
          leaseDurationMs: 500,
          waitSweepIntervalMs: 0,
        })
      );
      await Promise.all([storeA.ensureReady(), storeB.ensureReady()]);

      // MEDIUM-1: hold a row lock longer than leaseDurationMs before releasing; the
      // waiting acquireNodeClaim MUST stamp lease_until from AFTER lock acquisition.
      const now = Date.now();
      const contendedId = `wf_contended_${crypto.randomUUID()}`;
      await storeA.save({
        id: contendedId,
        workflowName: 'contended-wf',
        state: 'running',
        input: {},
        steps: {},
        currentNodeIndex: 0,
        signals: {},
        createdAt: now,
        updatedAt: now,
      });

      const lockerSql = new SQL(postgresUrl!, { max: 1 });
      let acquiredAfterLockMs = 0;
      try {
        let lockHeld!: () => void;
        const locked = new Promise<void>((r) => {
          lockHeld = r;
        });
        const holdTx = lockerSql.begin(async (tx) => {
          await tx`
            SELECT id FROM bunqueue_workflow_executions
            WHERE namespace = ${ns} AND id = ${contendedId}
            FOR UPDATE
          `;
          lockHeld();
          await Bun.sleep(600);
        });
        await locked;

        const claimPromise = storeA.acquireNodeClaim(contendedId, 0);
        await holdTx;
        const claim = await claimPromise;
        acquiredAfterLockMs = Date.now();
        expect(claim.kind).toBe('acquired');
        if (claim.kind !== 'acquired') throw new Error('expected contended claim acquired');

        // Immediately checking from storeB MUST see a live lease, not a pre-expired one!
        const blocked = await storeB.acquireNodeClaim(contendedId, 0);
        expect(blocked).toEqual({ kind: 'reject', reason: 'already-in-flight' });

        const [row] = await lockerSql<Array<{ lease_until: string | number | bigint }>>`
          SELECT lease_until FROM bunqueue_workflow_executions
          WHERE namespace = ${ns} AND id = ${contendedId}
        `;
        expect(Number(row?.lease_until ?? 0)).toBeGreaterThan(acquiredAfterLockMs + 250);
        await claim.lease.release();
      } finally {
        await lockerSql.close({ timeout: 5 });
      }

      // MEDIUM-2: during nested parent unwind, losing ONLY the child's compensation
      // lease must NOT abort the parent's valid compensation lease or strand the parent.
      let parentStepCompensated = 0;
      let childStepCompensated = 0;
      let childCompensationInjectedLoss = false;

      const childWf = new Workflow('loss-child').step('c1', () => ({ ok: true }), {
        compensate: async () => {
          childStepCompensated++;
          if (!childCompensationInjectedLoss) {
            childCompensationInjectedLoss = true;
            // Simulate Pod B taking over and settling ONLY the child row while Pod A runs.
            const stealSql = new SQL(postgresUrl!, { max: 1 });
            try {
              await stealSql`
                UPDATE bunqueue_workflow_executions
                SET lease_token = 'stolen-by-pod-b', lease_until = ${Date.now() - 100}
                WHERE namespace = ${ns} AND id = ${childId}
              `;
            } finally {
              await stealSql.close({ timeout: 5 });
            }
          }
        },
      });
      const parentWf = new Workflow('loss-parent')
        .step('p1', () => ({ ok: true }), {
          compensate: () => {
            parentStepCompensated++;
          },
        })
        .subWorkflow('loss-child', (ctx) => ctx.input)
        .step('p2', () => ({ ok: true }));

      const workflows = new Map<string, Workflow>([
        ['loss-parent', parentWf],
        ['loss-child', childWf],
      ]);

      const childId = `wf_loss_child_${crypto.randomUUID()}`;
      const parentId = `wf_loss_parent_${crypto.randomUUID()}`;
      const ts = Date.now();
      await storeA.save({
        id: childId,
        workflowName: 'loss-child',
        parentExecutionId: parentId,
        state: 'completed',
        input: {},
        steps: {
          c1: {
            status: 'completed',
            startedAt: ts - 20,
            completedAt: ts - 15,
            result: { ok: true },
          },
        },
        currentNodeIndex: 1,
        signals: {},
        definitionHash: childWf.seal(),
        createdAt: ts - 20,
        updatedAt: ts - 15,
      });
      await storeA.save({
        id: parentId,
        workflowName: 'loss-parent',
        state: 'failed',
        failureReason: 'p2 failed',
        input: {},
        steps: {
          p1: {
            status: 'completed',
            startedAt: ts - 30,
            completedAt: ts - 25,
            result: { ok: true },
          },
          'sub:loss-child': {
            status: 'completed',
            startedAt: ts - 20,
            completedAt: ts - 15,
            childExecutionId: childId,
            result: { ok: true },
          },
          p2: { status: 'failed', startedAt: ts - 5, error: 'p2 failed' },
        },
        currentNodeIndex: 2,
        signals: {},
        definitionHash: parentWf.seal(),
        createdAt: ts - 30,
        updatedAt: ts - 5,
      });

      const parentOutcome = await runCompensation(
        (await storeA.get(parentId))!,
        parentWf,
        storeA,
        null,
        workflows
      );
      expect(parentOutcome).toBe('ran');

      // Both child and earlier parent step p1 must finish cleanly instead of stranding parent in 'compensating'.
      const finalParent = await storeB.get(parentId);
      const finalChild = await storeB.get(childId);
      expect(finalParent?.state).toBe('failed');
      expect(finalParent?.rollbackStatus).toBe('completed');
      expect(finalParent?.steps['sub:loss-child']?.compensation?.status).toBe('compensated');
      expect(finalParent?.steps.p1?.compensation?.status).toBe('compensated');
      expect(finalChild?.state).toBe('failed');
      expect(finalChild?.rollbackStatus).toBe('completed');
      expect(parentStepCompensated).toBe(1);
      expect(childStepCompensated).toBe(2);
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'recover() continues past a remotely stolen compensation lease and adoptExistingChild does not strand parent on child compensation lease loss',
    async () => {
      const brokers = await startBrokers('recover-comp-lease-loss', 1);
      const ns = wfNamespace('recover-comp-lease-loss');
      const queueName = `wf-rcomploss-${crypto.randomUUID()}`;
      const store = trackStore(
        new PostgresWorkflowStore({ url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 })
      );
      await store.ensureReady();

      const firstId = `wf_rec_loss_1_${crypto.randomUUID()}`;
      const secondId = `wf_rec_loss_2_${crypto.randomUUID()}`;
      const compensated: string[] = [];

      const wf = new Workflow('rec-loss-wf')
        .step('s1', () => ({ ok: true }), {
          compensate: async (ctx) => {
            compensated.push(ctx.executionId);
            if (ctx.executionId === firstId) {
              // Simulate Pod B taking over firstId's compensation lease mid-handler.
              const stealSql = new SQL(postgresUrl!, { max: 1 });
              try {
                await stealSql`
                  UPDATE bunqueue_workflow_executions
                  SET lease_token = 'stolen-by-pod-b', lease_until = ${Date.now() + 10_000}
                  WHERE namespace = ${ns} AND id = ${firstId}
                `;
              } finally {
                await stealSql.close({ timeout: 5 });
              }
            }
          },
        })
        .step('s2', () => ({ ok: true }));

      const ts = Date.now();
      for (const [idx, id] of [firstId, secondId].entries()) {
        await store.save({
          id,
          workflowName: 'rec-loss-wf',
          state: 'failed',
          failureReason: 's2 failed',
          input: {},
          steps: {
            s1: {
              status: 'completed',
              startedAt: ts - 20 + idx,
              completedAt: ts - 15 + idx,
              result: { ok: true },
            },
            s2: { status: 'failed', startedAt: ts - 5 + idx, error: 's2 failed' },
          },
          currentNodeIndex: 1,
          signals: {},
          definitionHash: wf.seal(),
          createdAt: ts - 20 + idx,
          updatedAt: ts - 10 + idx,
        });
      }

      const engine = trackEngine(
        new Engine({
          embedded: false,
          connection: { host: '127.0.0.1', port: brokers[0].port, pingInterval: 0 },
          postgres: { url: postgresUrl!, namespace: ns, waitSweepIntervalMs: 0 },
          queueName,
        })
      );
      engine.register(wf);
      await engine.ready();

      // recover() MUST NOT abort when firstId loses its compensation lease; it must
      // count only secondId (which actually finished) and finish compensating secondId.
      const recovered = await engine.recover();
      expect(recovered.compensating).toBe(1);

      const secondRow = await engine.getExecutionAsync(secondId);
      expect(secondRow?.state).toBe('failed');
      expect(secondRow?.rollbackStatus).toBe('completed');
      expect(compensated).toContain(firstId);
      expect(compensated).toContain(secondId);

      // Direct child-recovery helper (used by adoptExistingChild) returns false instead of
      // leaking WorkflowLeaseLostError into the parent's node execution handler.
      const childId = `wf_adopt_child_${crypto.randomUUID()}`;
      const childWf = new Workflow('adopt-loss-child')
        .step('c1', () => ({ ok: true }), {
          compensate: async () => {
            const stealSql = new SQL(postgresUrl!, { max: 1 });
            try {
              await stealSql`
                UPDATE bunqueue_workflow_executions
                SET lease_token = 'stolen-child-lease', lease_until = ${Date.now() + 10_000}
                WHERE namespace = ${ns} AND id = ${childId}
              `;
            } finally {
              await stealSql.close({ timeout: 5 });
            }
          },
        })
        .step('c2', () => ({ ok: true }));

      await store.save({
        id: childId,
        workflowName: 'adopt-loss-child',
        state: 'failed',
        failureReason: 'c2 failed',
        input: {},
        steps: {
          c1: {
            status: 'completed',
            startedAt: ts - 10,
            completedAt: ts - 5,
            result: { ok: true },
          },
          c2: { status: 'failed', startedAt: ts - 2, error: 'c2 failed' },
        },
        currentNodeIndex: 1,
        signals: {},
        definitionHash: childWf.seal(),
        createdAt: ts - 10,
        updatedAt: ts - 2,
      });

      const childRecovered = await recoverExecutionCompensation(childId, childWf, {
        store,
        workflows: new Map([['adopt-loss-child', childWf]]),
        emitter: null,
        assertActive: () => undefined,
      });
      expect(childRecovered).toBe(false);
    },
    30_000
  );
});
