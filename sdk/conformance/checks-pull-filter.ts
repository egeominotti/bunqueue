import { assertCondition as assert, type Check, queueName as q } from './check-support';

export const PULL_FILTER_CHECKS: Check[] = [
  {
    id: 'C19',
    title: 'worker minWaitMs and minWaiting pull predicates reach the broker',
    run: async (d, w) => {
      const ageQueue = q('c19-age');
      const { jobId: ageId } = await d.must('add', {
        queue: ageQueue,
        name: 'aged',
        data: { v: 1 },
      });
      const t0 = performance.now();
      await d.must(
        'process',
        {
          queue: ageQueue,
          behavior: 'ok',
          result: 'aged-ok',
          minWaitMs: 350,
          until: { completed: 1 },
          timeoutMs: 20_000,
        },
        30_000
      );
      const elapsed = performance.now() - t0;
      assert(elapsed >= 280, `minWaitMs dropped: completed in ${Math.round(elapsed)}ms`);
      assert(
        (await w.call({ cmd: 'GetState', id: ageId })).state === 'completed',
        'aged job incomplete'
      );

      const depthQueue = q('c19-depth');
      await d.must('addBulk', {
        queue: depthQueue,
        entries: [
          { name: 'a', data: { n: 1 } },
          { name: 'b', data: { n: 2 } },
        ],
      });
      const waiting = d.must(
        'process',
        {
          queue: depthQueue,
          behavior: 'ok',
          result: 'depth-ok',
          minWaiting: 3,
          until: { completed: 1 },
          timeoutMs: 20_000,
        },
        30_000
      );
      await Bun.sleep(350);
      const before = (await w.call({ cmd: 'GetJobCounts', queue: depthQueue })).counts as Record<
        string,
        number
      >;
      assert(
        (before.completed ?? 0) === 0 && (before.active ?? 0) === 0,
        `minWaiting dropped at depth 2: ${JSON.stringify(before)}`
      );
      await w.call({ cmd: 'PUSH', queue: depthQueue, name: 'c', data: { n: 3 } });
      await waiting;
    },
  },
];
