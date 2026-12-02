/**
 * REPRO: A silently blackholed network partition (hung TCP socket on lease renewal)
 * must still self-fence and abort `lease.signal` once the lease's local expiry passes,
 * without waiting for the hung SQL renewal query to time out.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresLeaseCoordinator } from '../src/client/workflow/postgresLeases';
import { resolveWorkflowPostgresOptions } from '../src/client/workflow/postgresConfig';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import { WorkflowLeaseLostError } from '../src/client/workflow/storeBackend';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function ns(label: string): string {
  const value = `test-wf-blackhole-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

/** Wrap a Bun.SQL handle so lease renewal UPDATE statements hang indefinitely (TCP blackhole). */
function createBlackholeRenewalSql(real: SQL): SQL {
  const hang = new Promise<never>(() => {
    // Intentionally never resolves until test cleanup
  });
  const proxy = new Proxy(real, {
    apply(target, thisArg, argArray) {
      const [strings] = argArray as [TemplateStringsArray];
      const text = Array.isArray(strings) ? strings.join('') : '';
      if (text.includes('SET lease_until =')) {
        return hang;
      }
      return Reflect.apply(target as unknown as (...args: unknown[]) => unknown, thisArg, argArray);
    },
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  return proxy as unknown as SQL;
}

afterAll(async () => {
  if (!postgresUrl || namespaces.length === 0) return;
  const sql = new SQL(postgresUrl, { max: 2 });
  try {
    for (const namespace of namespaces) {
      await sql`DELETE FROM bunqueue_workflow_executions WHERE namespace = ${namespace}`;
    }
  } finally {
    await sql.close({ timeout: 5 });
  }
});

describe('REPRO: PostgreSQL workflow lease self-fences during a silent TCP blackhole', () => {
  test.skipIf(!postgresUrl)(
    'aborts node lease.signal when leaseExpiresAt passes even while renewLeaseToken hangs forever',
    async () => {
      const namespace = ns('node');
      const store = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      const rawSql = new SQL(postgresUrl!, { max: 4 });
      const blackholedSql = createBlackholeRenewalSql(rawSql);
      const config = resolveWorkflowPostgresOptions({
        url: postgresUrl!,
        namespace,
        leaseDurationMs: 500,
      });
      const coordinator = new PostgresLeaseCoordinator(blackholedSql, config);

      try {
        await store.ensureReady();
        const now = Date.now();
        await store.save({
          id: 'wf_blackhole_node',
          workflowName: 'bh',
          state: 'running',
          input: {},
          steps: {},
          currentNodeIndex: 0,
          signals: {},
          createdAt: now,
          updatedAt: now,
        });

        const claim = await coordinator.acquireNodeClaim('wf_blackhole_node', 0);
        expect(claim.kind).toBe('acquired');
        if (claim.kind !== 'acquired') return;

        let abortedAt: number | null = null;
        let abortReason: unknown;
        claim.lease.signal?.addEventListener(
          'abort',
          () => {
            abortedAt = Date.now();
            abortReason = claim.lease.signal?.reason;
          },
          { once: true }
        );

        const started = Date.now();
        while (abortedAt === null && Date.now() - started < 1_500) {
          await Bun.sleep(25);
        }

        expect(abortedAt).not.toBeNull();
        expect(abortReason).toBeInstanceOf(WorkflowLeaseLostError);
        expect(abortedAt! - started).toBeLessThan(1_200);
      } finally {
        coordinator.stopAll();
        await Promise.allSettled([store.close(), rawSql.close({ timeout: 5 })]);
      }
    },
    10_000
  );

  test.skipIf(!postgresUrl)(
    'aborts compensation claim.signal when leaseExpiresAt passes while renewLeaseToken hangs forever',
    async () => {
      const namespace = ns('comp');
      const store = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      const rawSql = new SQL(postgresUrl!, { max: 4 });
      const blackholedSql = createBlackholeRenewalSql(rawSql);
      const config = resolveWorkflowPostgresOptions({
        url: postgresUrl!,
        namespace,
        leaseDurationMs: 500,
      });
      const coordinator = new PostgresLeaseCoordinator(blackholedSql, config);

      try {
        await store.ensureReady();
        const now = Date.now();
        await store.save({
          id: 'wf_blackhole_comp',
          workflowName: 'bh',
          state: 'failed',
          input: {},
          steps: {},
          currentNodeIndex: 0,
          signals: {},
          createdAt: now,
          updatedAt: now,
        });

        const claim = await coordinator.acquireCompensationClaim('wf_blackhole_comp');
        expect(claim.kind).toBe('acquired');
        if (claim.kind !== 'acquired') return;

        let abortedAt: number | null = null;
        let abortReason: unknown;
        claim.signal?.addEventListener(
          'abort',
          () => {
            abortedAt = Date.now();
            abortReason = claim.signal?.reason;
          },
          { once: true }
        );

        const started = Date.now();
        while (abortedAt === null && Date.now() - started < 1_500) {
          await Bun.sleep(25);
        }

        expect(abortedAt).not.toBeNull();
        expect(abortReason).toBeInstanceOf(WorkflowLeaseLostError);
        expect(abortedAt! - started).toBeLessThan(1_200);
      } finally {
        coordinator.stopAll();
        await Promise.allSettled([store.close(), rawSql.close({ timeout: 5 })]);
      }
    },
    10_000
  );

  test.skipIf(!postgresUrl)(
    'failAndRelease refuses to overwrite an unleased running execution after lease loss',
    async () => {
      const namespace = ns('fail-fenced');
      const store = new PostgresWorkflowStore({ url: postgresUrl!, namespace });
      const rawSql = new SQL(postgresUrl!, { max: 4 });
      const blackholedSql = createBlackholeRenewalSql(rawSql);
      const config = resolveWorkflowPostgresOptions({
        url: postgresUrl!,
        namespace,
        leaseDurationMs: 400,
      });
      const coordinator = new PostgresLeaseCoordinator(blackholedSql, config);

      try {
        await store.ensureReady();
        const now = Date.now();
        const exec = {
          id: 'wf_blackhole_fail_fenced',
          workflowName: 'bh',
          state: 'running' as const,
          input: {},
          steps: {},
          currentNodeIndex: 0,
          signals: {},
          createdAt: now,
          updatedAt: now,
        };
        await store.save(exec);

        const claim = await coordinator.acquireNodeClaim(exec.id, 0);
        expect(claim.kind).toBe('acquired');
        if (claim.kind !== 'acquired') return;

        // Wait for local watchdog to fire handleLeaseLost()
        const deadline = Date.now() + 1_500;
        while (!claim.lease.signal?.aborted && Date.now() < deadline) {
          await Bun.sleep(20);
        }
        expect(claim.lease.signal?.aborted).toBe(true);

        // Simulate PostgresRecoverySweeper clearing the expired lease to re-enqueue on a healthy pod
        await rawSql`
          UPDATE bunqueue_workflow_executions
          SET lease_kind = NULL, lease_owner = NULL, lease_token = NULL, lease_node_index = NULL, lease_until = NULL
          WHERE namespace = ${namespace} AND id = ${exec.id}
        `;

        // Stale pod's failAndRelease MUST be fenced with WorkflowLeaseLostError and leave DB row running!
        await expect(
          claim.lease.failAndRelease({ ...exec, state: 'failed', failureReason: 'stale pod boom' })
        ).rejects.toBeInstanceOf(WorkflowLeaseLostError);

        const persisted = await store.get(exec.id);
        expect(persisted?.state).toBe('running');
        expect(persisted?.failureReason).toBeUndefined();
      } finally {
        coordinator.stopAll();
        await Promise.allSettled([store.close(), rawSql.close({ timeout: 5 })]);
      }
    },
    10_000
  );
});
