import { expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { planFlows } from '../src/client/flowPlan';
import type { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

test.skipIf(!postgresUrl)(
  'pushFlow refreshes only affected job IDs instead of reloading full queue read models',
  async () => {
    const namespace = `test-pushflow-linear-${Date.now()}-${crypto.randomUUID()}`;
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace,
        brokerId: `pushflow-linear-${crypto.randomUUID().slice(0, 8)}`,
      },
    });
    try {
      await manager.waitUntilReady();
      const internals = manager as unknown as { postgresStore: PostgresQueueStore };
      const originalLoadQueue = internals.postgresStore.loadQueueReadModel.bind(
        internals.postgresStore
      );
      let fullQueueReloads = 0;
      internals.postgresStore.loadQueueReadModel = async (...args) => {
        fullQueueReloads++;
        return await originalLoadQueue(...args);
      };

      const planned = planFlows([
        {
          name: 'ship',
          queueName: 'pf-parent-q',
          data: { order: 1 },
          children: [
            { name: 'inv', queueName: 'pf-child-q', data: { order: 1 } },
            { name: 'pay', queueName: 'pf-child-q', data: { order: 1 } },
          ],
        },
      ]);

      const res = await manager.pushFlow(planned.batch);

      expect(res.jobs).toHaveLength(3);
      expect(fullQueueReloads).toBe(0);
      expect(manager.getQueueJobCounts('pf-parent-q')).toMatchObject({ 'waiting-children': 1 });
      expect(manager.getQueueJobCounts('pf-child-q')).toMatchObject({ waiting: 2 });
      const parentJob = res.jobs.find((job) => job.queue === 'pf-parent-q');
      const childJobs = res.jobs.filter((job) => job.queue === 'pf-child-q');
      expect(parentJob).toBeDefined();
      expect(childJobs).toHaveLength(2);
      expect(await manager.getJob(parentJob!.id)).toMatchObject({
        id: parentJob!.id,
        queue: 'pf-parent-q',
        childrenIds: expect.arrayContaining(childJobs.map((job) => job.id)),
      });
      for (const child of childJobs) {
        expect(await manager.getJob(child.id)).toMatchObject({
          id: child.id,
          queue: 'pf-child-q',
          parentId: parentJob!.id,
        });
      }
    } finally {
      await manager.shutdownPostgres();
      await cleanupPostgresNamespace(postgresUrl!, namespace);
    }
  }
);
