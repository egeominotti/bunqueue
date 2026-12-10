import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresDirectEvents } from '../src/application/postgres-queue-manager/directEvents';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { WorkerManager } from '../src/application/workerManager';
import { jobId } from '../src/domain/types/job';
import { repairResolvedPostgresDependencyConsumers } from '../src/infrastructure/persistence/postgres/dependencyPromotion';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = process.env.BUNQUEUE_TEST_POSTGRES_URL;

describe('Round-2 profiling second-tier optimizations', () => {
  const managers: PostgresQueueManager[] = [];
  const workerManagers: WorkerManager[] = [];
  const namespaces: string[] = [];

  afterAll(async () => {
    for (const wm of workerManagers) wm.stop();
    await Promise.all(managers.map((m) => m.shutdownPostgres()));
    if (postgresUrl) {
      for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
    }
  });

  test('1. PostgresDirectEvents bounds invalidationEpochs under high-cardinality ephemeral queues while preserving epoch fencing', () => {
    const direct = new PostgresDirectEvents();
    const idEarly = jobId('job-early');
    const startEarly = direct.epoch('ephemeral-q-0');

    // Invalidate 6,000 distinct ephemeral queues (> 4,096 bound)
    for (let i = 0; i < 6000; i++) {
      direct.onInvalidation(`ephemeral-q-${i}`);
    }

    const internalEpochs = (direct as unknown as { invalidationEpochs: { size: number } })
      .invalidationEpochs;
    expect(internalEpochs.size).toBeLessThanOrEqual(4096);

    // Operation that started before eviction/invalidation must conservatively reject fast-path
    expect(direct.settleDirectWrite(idEarly, 'ephemeral-q-0', 10, startEarly, [], false)).toBe(
      false
    );

    // Fresh operation on an evicted queue succeeds when uncontended and detects new invalidation
    const idFresh = jobId('job-fresh');
    const startFresh = direct.epoch('ephemeral-q-0');
    expect(direct.settleDirectWrite(idFresh, 'ephemeral-q-0', 11, startFresh, [11], false)).toBe(
      true
    );

    const idInvalidated = jobId('job-inv');
    const startInv = direct.epoch('ephemeral-q-0');
    direct.onInvalidation('ephemeral-q-0');
    expect(
      direct.settleDirectWrite(idInvalidated, 'ephemeral-q-0', 12, startInv, [12], false)
    ).toBe(false);
  });

  test('2. WorkerManager.unregisterByClientId is O(1) via reverse clientId index and preserves active counters across reassignment and stale cleanup', () => {
    const wm = new WorkerManager();
    workerManagers.push(wm);

    for (let i = 0; i < 400; i++) {
      const w = wm.register(`worker-${i}`, ['q'], 2, { clientId: `worker-client-${i}` });
      wm.incrementActive(w.id);
    }
    expect(wm.getStats().total).toBe(400);
    expect(wm.getStats().activeJobs).toBe(400);

    // Count iterations over internal workers Map during producer-only disconnects
    const internalWorkers = (wm as unknown as { workers: Map<string, unknown> }).workers;
    let iteratorCalls = 0;
    const origIter = internalWorkers[Symbol.iterator].bind(internalWorkers);
    internalWorkers[Symbol.iterator] = function () {
      iteratorCalls++;
      return origIter();
    };

    for (let i = 0; i < 200; i++) {
      expect(wm.unregisterByClientId(`producer-client-${i}`)).toBe(0);
    }
    expect(iteratorCalls).toBe(0);

    // Reassign an existing workerId to a new clientId and verify exact removal
    const multi1 = wm.register('multi-1', ['q'], 1, {
      workerId: 'reassigned-worker',
      clientId: 'old-client',
    });
    wm.incrementActive(multi1.id);
    wm.register('multi-1', ['q'], 1, {
      workerId: 'reassigned-worker',
      clientId: 'new-client',
    });
    const multi2 = wm.register('multi-2', ['q'], 1, { clientId: 'new-client' });
    wm.incrementActive(multi2.id);

    expect(wm.unregisterByClientId('old-client')).toBe(0);
    expect(wm.get('reassigned-worker')).toBeDefined();
    expect(wm.unregisterByClientId('new-client')).toBe(2);
    expect(wm.get('reassigned-worker')).toBeUndefined();
    expect(wm.get(multi2.id)).toBeUndefined();
    expect(wm.getStats().activeJobs).toBe(400);
  });

  test.skipIf(!postgresUrl)(
    '3. repairResolvedPostgresDependencyConsumers avoids scanning bunqueue_jobs when no dependencies exist and still repairs resolved waiting-children parents',
    async () => {
      const ns = `r2_dep_opt_${Date.now()}`;
      namespaces.push(ns);
      const qm = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, poolSize: 6 },
      });
      managers.push(qm);
      await qm.waitUntilReady();

      // Seed 600 ordinary waiting jobs with zero dependencies
      for (let i = 0; i < 600; i += 50) {
        await qm.pushBatch(
          'q-plain',
          Array.from({ length: 50 }, (_, k) => ({ data: { n: i + k } }))
        );
      }

      const store = (
        qm as unknown as {
          postgresStore: {
            context: Parameters<typeof repairResolvedPostgresDependencyConsumers>[1];
            removeClientWorkers: (clientId: string) => Promise<number>;
          };
        }
      ).postgresStore;

      // Also verify producer-only clientId disconnect skips removeClientWorkers SQL, while worker clientId runs it
      let removeClientSqlCalls = 0;
      const origRemoveClient = store.removeClientWorkers.bind(store);
      store.removeClientWorkers = async (cid: string) => {
        removeClientSqlCalls++;
        return await origRemoveClient(cid);
      };
      expect(qm.unregisterWorkersByClientId('producer-only-tcp-client')).toBe(0);
      await qm.flushPostgresWrites();
      expect(removeClientSqlCalls).toBe(0);

      const registered = await qm.registerWorkerDurable('pg-w1', ['q-plain'], 1, {
        clientId: 'real-worker-tcp-client',
      });
      // Even if cleanupStale removed it from RAM first, disconnect must still clean PG!
      const wm = (qm as unknown as { workerManager: WorkerManager }).workerManager;
      wm.get(registered.id)!.lastSeen = 0;
      (wm as unknown as { cleanupStale: () => void }).cleanupStale();
      expect(qm.unregisterWorkersByClientId('real-worker-tcp-client')).toBe(0);
      await qm.flushPostgresWrites();
      expect(removeClientSqlCalls).toBe(1);

      const sql = new SQL(postgresUrl!);
      try {
        await sql`ANALYZE bunqueue_jobs, bunqueue_dependencies`;

        let capturedRepairQuery: { strings: TemplateStringsArray; values: unknown[] } | null = null;
        // Run repairResolvedPostgresDependencyConsumers 10 times on the 600-job dependency-free queue
        for (let r = 0; r < 10; r++) {
          await store.context.sql.begin(async (tx) => {
            const wrappedTx =
              r === 0
                ? new Proxy(tx, {
                    apply(txTarget, thisArg, argArray) {
                      const first = argArray[0];
                      if (
                        Array.isArray(first) &&
                        'raw' in first &&
                        first.join(' ').includes('has_waiting')
                      ) {
                        capturedRepairQuery = {
                          strings: first as unknown as TemplateStringsArray,
                          values: argArray.slice(1),
                        };
                      }
                      return Reflect.apply(
                        txTarget as unknown as (...a: unknown[]) => unknown,
                        thisArg,
                        argArray
                      );
                    },
                  })
                : tx;
            const repaired = await repairResolvedPostgresDependencyConsumers(
              wrappedTx,
              store.context,
              'q-plain',
              Date.now()
            );
            expect(repaired).toEqual([]);
          });
        }
        expect(capturedRepairQuery).not.toBeNull();

        type PlanNode = {
          'Node Type'?: string;
          'Relation Name'?: string;
          'Index Name'?: string;
          'Actual Rows'?: number;
          'Actual Loops'?: number;
          'Rows Removed by Filter'?: number;
          'Rows Removed by Index Recheck'?: number;
          Plans?: PlanNode[];
        };
        const rollbackSentinel = Symbol('explain-rollback');
        let rootPlan: PlanNode | null = null;
        try {
          await sql.begin(async (planTx) => {
            const { strings, values } = capturedRepairQuery!;
            const explainSql =
              'EXPLAIN (ANALYZE, FORMAT JSON) ' +
              strings
                .map((part, idx) => (idx < values.length ? `${part}$${idx + 1}` : part))
                .join('');
            const planRows = (await planTx.unsafe(explainSql, values)) as Array<{
              'QUERY PLAN': Array<{ Plan: PlanNode }>;
            }>;
            rootPlan = planRows[0]['QUERY PLAN'][0].Plan;
            throw rollbackSentinel;
          });
        } catch (err) {
          if (err !== rollbackSentinel) throw err;
        }
        expect(rootPlan).not.toBeNull();

        const nodes: PlanNode[] = [];
        const walk = (node: PlanNode) => {
          nodes.push(node);
          for (const child of node.Plans ?? []) walk(child);
        };
        walk(rootPlan!);

        const jobTuplesScanned = nodes
          .filter((n) => n['Relation Name'] === 'bunqueue_jobs')
          .reduce(
            (sum, n) =>
              sum +
              ((n['Actual Rows'] ?? 0) +
                (n['Rows Removed by Filter'] ?? 0) +
                (n['Rows Removed by Index Recheck'] ?? 0)) *
                (n['Actual Loops'] ?? 0),
            0
          );
        // With 0 waiting-children rows and 0 dependencies, bunqueue_jobs and bunqueue_dependencies
        // must not scan rows, run Seq Scans, or hit bunqueue_jobs_non_completed_idx.
        expect(jobTuplesScanned).toBe(0);
        expect(
          nodes.filter(
            (n) =>
              n['Node Type'] === 'Seq Scan' &&
              n['Relation Name'] === 'bunqueue_jobs' &&
              (n['Actual Loops'] ?? 0) > 0
          )
        ).toEqual([]);
        expect(
          nodes.filter(
            (n) =>
              n['Index Name'] === 'bunqueue_jobs_non_completed_idx' && (n['Actual Loops'] ?? 0) > 0
          )
        ).toEqual([]);
        expect(
          nodes.filter(
            (n) => n['Relation Name'] === 'bunqueue_dependencies' && (n['Actual Loops'] ?? 0) > 0
          )
        ).toEqual([]);

        // Now create a real dependency parent -> child, mark child completed in bunqueue_completions
        // while leaving parent in waiting-children, and verify pull repairs & claims parent!
        const childJob = await qm.push('q-dag-child', { data: { role: 'child' } });
        const parentJob = await qm.push('q-dag', {
          data: { role: 'parent' },
          dependsOn: [childJob.id],
        });
        const claimedChild = await qm.pullWithLock('q-dag-child', 'w-child', 0, 30_000);
        expect(claimedChild.job?.id).toBe(childJob.id);

        // Simulate legacy/interrupted completion: insert bunqueue_completions without promoting parent
        await sql`
          INSERT INTO bunqueue_completions (namespace, job_id, queue, completed_at, result)
          VALUES (${ns}, ${String(childJob.id)}, 'q-dag-child', ${Date.now()}, NULL)
          ON CONFLICT (namespace, job_id) DO NOTHING
        `;
        const [stateBefore] = await sql<Array<{ state: string }>>`
          SELECT state FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(parentJob.id)}
        `;
        expect(stateBefore.state).toBe('waiting-children');

        // Pulling q-dag invokes repairResolvedPostgresDependencyConsumers and claims parentJob!
        const claimedParent = await qm.pullWithLock('q-dag', 'w-parent', 0, 30_000);
        expect(claimedParent.job?.id).toBe(parentJob.id);
      } finally {
        await sql.close();
      }
    }
  );
});
