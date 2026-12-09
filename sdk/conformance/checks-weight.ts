import { assertCondition as assert, type Check, queueName as q, waitFor } from './check-support';

export const WEIGHT_CHECKS: Check[] = [
  {
    id: 'C20',
    title: 'weighted PUSH and PUSHB propagate weight and enforce weighted rate limits',
    run: async (d, w) => {
      const queue = q('c20-weight');
      await w.call({ cmd: 'RateLimit', queue, limit: 1000, duration: 60_000 });

      const first = await d.must('add', {
        queue,
        name: 'prompt-a',
        data: { tokens: 600 },
        opts: { weight: 600 },
      });
      const firstId = String(first.jobId);

      const bulk = await d.must('addBulk', {
        queue,
        entries: [
          {
            name: 'prompt-b',
            data: { tokens: 600 },
            opts: { weight: 600 },
          },
        ],
      });
      const bulkIds = bulk.ids as unknown[];
      assert(Array.isArray(bulkIds) && bulkIds.length === 1, 'weighted PUSHB must return 1 id');
      const secondId = String(bulkIds[0]);

      await waitFor(async () =>
        Boolean((await w.call({ cmd: 'GetJob', id: firstId }).catch(() => null))?.job)
      );
      const wireFirst = (await w.call({ cmd: 'GetJob', id: firstId })).job as {
        weight?: unknown;
      };
      assert(
        Number(wireFirst.weight) === 600,
        `weighted PUSH dropped weight on wire: got ${String(wireFirst.weight)}`
      );

      await waitFor(async () =>
        Boolean((await w.call({ cmd: 'GetJob', id: secondId }).catch(() => null))?.job)
      );
      const wireSecond = (await w.call({ cmd: 'GetJob', id: secondId })).job as {
        weight?: unknown;
      };
      assert(
        Number(wireSecond.weight) === 600,
        `weighted PUSHB dropped weight on wire: got ${String(wireSecond.weight)}`
      );

      const pulled = (await w.call({ cmd: 'PULLB', queue, count: 5, timeout: 0 })) as {
        jobs?: Array<{ id?: unknown; weight?: unknown }>;
      };
      const jobs = pulled.jobs ?? [];
      assert(
        jobs.length === 1,
        `weighted rate limit (1000/60s) must admit 1 job of weight 600, got ${jobs.length}`
      );
      assert(
        Number(jobs[0]?.weight) === 600,
        `pulled job lost weight: got ${String(jobs[0]?.weight)}`
      );

      const blocked = (await w.call({ cmd: 'PULL', queue, timeout: 0 })) as { job?: unknown };
      assert(
        blocked.job === null || blocked.job === undefined,
        `second weighted job (600) must wait while only 400 tokens remain, got ${JSON.stringify(blocked.job)}`
      );
    },
  },
];
