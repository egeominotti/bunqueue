import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { Engine, Workflow, WorkflowLeaseLostError } from '../src/client/workflow';
import { runCompensation } from '../src/client/workflow/compensator';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function ns(label: string): string {
  const value = `test-wf-w2-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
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
    }
  } finally {
    await sql.close({ timeout: 5 });
  }
});

describe('Workflow Engine Wave 2 (PostgreSQL multi-pod): lease-loss abort, cross-pod cancel, pod-death sleep', () => {
  test.skipIf(!postgresUrl)(
    'lease loss aborts ctx.signal immediately on stalled pod and cross-pod cancel() compensates safely',
    async () => {
      const namespace = ns('lease-abort');
      const broker = await startTcpBroker();
      const connection = { host: '127.0.0.1', port: broker.port };
      const queueName = `wf_w2_abort_${Date.now()}`;
      const sql = new SQL(postgresUrl!, { max: 2 });

      let abortReason: unknown = null;
      let startedSlow!: () => void;
      const inSlow = new Promise<void>((r) => {
        startedSlow = r;
      });
      let slowAborted!: () => void;
      const abortedDone = new Promise<void>((r) => {
        slowAborted = r;
      });

      const compensated: string[] = [];

      const makeLeaseFlow = () =>
        new Workflow('pg-lease-abort').step(
          'slow',
          async (ctx) => {
            startedSlow();
            await new Promise<void>((_, reject) => {
              ctx.signal?.addEventListener('abort', () => {
                abortReason = ctx.signal?.reason;
                slowAborted();
                reject(ctx.signal?.reason ?? new Error('aborted'));
              });
            });
            return 'never';
          },
          { retry: 1, timeout: 15_000 }
        );

      const makeCancelFlow = () =>
        new Workflow('pg-cross-cancel')
          .step('book', async () => ({ ref: 'b1' }), {
            compensate: async () => {
              compensated.push('book');
            },
          })
          .waitFor('confirm');

      const podA = new Engine({
        connection,
        queueName,
        postgres: {
          url: postgresUrl!,
          namespace,
          leaseDurationMs: 450,
          waitSweepIntervalMs: 100,
        },
      });
      const podB = new Engine({
        connection,
        queueName,
        postgres: {
          url: postgresUrl!,
          namespace,
          leaseDurationMs: 450,
          waitSweepIntervalMs: 100,
        },
      });
      podA.register(makeLeaseFlow()).register(makeCancelFlow());
      podB.register(makeLeaseFlow()).register(makeCancelFlow());

      try {
        await Promise.all([podA.ready(), podB.ready()]);

        // 1. Simulate lease theft in Postgres -> renewal fails -> ctx.signal aborts with WorkflowLeaseLostError
        const leaseRun = await podA.start('pg-lease-abort', {});
        await inSlow;
        await sql`
          UPDATE bunqueue_workflow_executions
          SET lease_token = 'stolen-by-other-pod', lease_owner = 'other-pod'
          WHERE namespace = ${namespace} AND id = ${leaseRun.id}
        `;
        await Promise.race([
          abortedDone,
          Bun.sleep(3_000).then(() => {
            throw new Error('Timed out waiting for ctx.signal abort on lease loss');
          }),
        ]);
        expect(abortReason).toBeInstanceOf(WorkflowLeaseLostError);

        // 2. Cross-pod cancel() on a waiting execution compensates on Pod B
        const cancelRun = await podA.start('pg-cross-cancel', {});
        for (let i = 0; i < 100; i++) {
          const cur = await podB.getExecutionAsync(cancelRun.id);
          if (cur?.state === 'waiting') break;
          await Bun.sleep(25);
        }
        const cancelRes = await podB.cancel(cancelRun.id, { reason: 'cancelled from podB' });
        expect(cancelRes.cancelled).toBe(true);
        const settled = await podA.waitForCompletion(cancelRun.id, {
          timeoutMs: 10_000,
          pollIntervalMs: 30,
        });
        expect(settled.state).toBe('cancelled');
        expect(settled.rollbackStatus).toBe('completed');
        expect(settled.failureReason).toBe('cancelled from podB');
        expect(compensated).toEqual(['book']);
      } finally {
        await Promise.allSettled([
          podA.close(true),
          podB.close(true),
          sql.close({ timeout: 5 }),
          broker.close(),
        ]);
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'durable sleep() survives parking-pod death and completes on surviving pod via PostgresWaitSweeper',
    async () => {
      const namespace = ns('sleep-pod-kill');
      const broker = await startTcpBroker();
      const connection = { host: '127.0.0.1', port: broker.port };
      const queueName = `wf_w2_sleep_${Date.now()}`;

      const makeSleepFlow = (podTag: string) =>
        new Workflow('pg-durable-sleep')
          .step('step1', async () => ({ by: podTag }))
          .sleep('nap', 350)
          .step('step2', async (ctx) => ({
            by: podTag,
            fromStep1: ctx.steps.step1,
          }));

      const podA = new Engine({
        connection,
        queueName,
        postgres: { url: postgresUrl!, namespace, waitSweepIntervalMs: 100 },
      });
      podA.register(makeSleepFlow('pod-a'));

      let podB: Engine | null = null;
      try {
        await podA.ready();
        const run = await podA.start('pg-durable-sleep', {});
        // Wait for podA to finish step1 and park at sleep('nap')
        for (let i = 0; i < 100; i++) {
          const cur = await podA.getExecutionAsync(run.id);
          if (cur?.state === 'waiting') break;
          await Bun.sleep(20);
        }
        expect((await podA.getExecutionAsync(run.id))?.state).toBe('waiting');

        // Kill podA completely (its local timer disappears)
        await podA.close(true);

        // Boot podB: its PostgresWaitSweeper picks up the due sleep and completes step2!
        podB = new Engine({
          connection,
          queueName,
          postgres: { url: postgresUrl!, namespace, waitSweepIntervalMs: 100 },
        });
        podB.register(makeSleepFlow('pod-b'));
        await podB.ready();

        const completed = await podB.waitForCompletion(run.id, {
          timeoutMs: 10_000,
          pollIntervalMs: 40,
        });
        expect(completed.state).toBe('completed');
        expect(completed.steps.step1?.result).toEqual({ by: 'pod-a' });
        expect(completed.steps.nap?.status).toBe('completed');
        expect(completed.steps.step2?.result).toEqual({
          by: 'pod-b',
          fromStep1: { by: 'pod-a' },
        });
      } finally {
        await Promise.allSettled([podA.close(true), podB?.close(true), broker.close()]);
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'parking a compensation-stuck run atomically clears its PostgreSQL lease before claim.release() runs',
    async () => {
      const namespace = ns('atomic-comp-release');
      const storeA = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      const storeB = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      const wf = new Workflow('pg-atomic-comp').step('reserve', () => ({ ok: true }), {
        retry: 1,
        compensate: () => {
          throw new Error('gateway down');
        },
      });

      try {
        await Promise.all([storeA.ensureReady(), storeB.ensureReady()]);
        const now = Date.now();
        const exec = {
          id: 'wf_pg_atomic_comp_stuck',
          workflowName: 'pg-atomic-comp',
          state: 'failed' as const,
          failureReason: 'downstream boom',
          input: {},
          steps: {
            reserve: {
              status: 'completed' as const,
              result: { ok: true },
              compensatable: true,
              startedAt: now,
              completedAt: now,
            },
          },
          currentNodeIndex: 1,
          signals: {},
          createdAt: now,
          updatedAt: now,
        };
        await storeA.save(exec);

        let releaseEntered!: () => void;
        const enteredRelease = new Promise<void>((r) => {
          releaseEntered = r;
        });
        let allowRelease!: () => void;
        const releaseGate = new Promise<void>((r) => {
          allowRelease = r;
        });

        const origAcquire = storeA.acquireCompensationClaim.bind(storeA);
        storeA.acquireCompensationClaim = async (executionId: string) => {
          const claim = await origAcquire(executionId);
          if (claim.kind !== 'acquired') return claim;
          return {
            ...claim,
            release: async () => {
              releaseEntered();
              await releaseGate;
              await claim.release();
            },
          };
        };

        const unwindDone = runCompensation(exec, wf, storeA, null);
        await enteredRelease;

        // Pod A has committed state='compensation-stuck' but its finally claim.release() has NOT run yet.
        const observed = await storeB.get(exec.id);
        expect(observed?.state).toBe('compensation-stuck');

        // Pod B immediately resuming/abandoning MUST acquire the claim without hitting remoteActive!
        const claimB = await storeB.acquireCompensationClaim(exec.id);
        try {
          expect(claimB.kind).toBe('acquired');
        } finally {
          if (claimB.kind === 'acquired') await claimB.release();
          allowRelease();
          await unwindDone;
        }
      } finally {
        await Promise.allSettled([storeA.close(), storeB.close()]);
      }
    },
    15_000
  );
});
