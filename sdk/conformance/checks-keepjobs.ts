import { assertCondition as assert, type Check, queueName as q, waitFor } from './check-support';

export const KEEP_JOBS_CHECKS: Check[] = [
  {
    id: 'C25',
    title: 'KeepJobs retention (number and { age, count, limit }) on completion and failure',
    run: async (d, w) => {
      // 1. Job-level removeOnComplete: 0 removes immediately after completion.
      const zeroQueue = q('c25-zero');
      const { jobId: zeroId } = await d.must('add', {
        queue: zeroQueue,
        name: 'zero-job',
        data: { n: 0 },
        opts: { removeOnComplete: 0 },
      });
      await d.must(
        'process',
        {
          queue: zeroQueue,
          behavior: 'ok',
          result: 'gone',
          until: { processed: 1 },
          timeoutMs: 15_000,
        },
        20_000
      );
      await waitFor(
        async () => (await w.call({ cmd: 'GetState', id: zeroId })).state === 'unknown'
      );
      const zeroJob = await w.call({ cmd: 'GetJob', id: zeroId }).catch(() => ({ job: null }));
      assert(!zeroJob.job, `removeOnComplete: 0 must delete job ${String(zeroId)} immediately`);

      // 2. Job-level removeOnComplete: 2 keeps the newest 2 of 4 completed jobs.
      const countQueue = q('c25-count');
      const countIds: string[] = [];
      for (let i = 1; i <= 4; i++) {
        const { jobId } = await d.must('add', {
          queue: countQueue,
          name: `c-${i}`,
          data: { i },
          opts: { removeOnComplete: 2 },
        });
        countIds.push(String(jobId));
        await d.must(
          'process',
          {
            queue: countQueue,
            behavior: 'ok',
            result: i,
            until: { processed: 1 },
            timeoutMs: 15_000,
          },
          20_000
        );
        await Bun.sleep(10);
      }
      for (const prunedId of countIds.slice(0, 2)) {
        const res = await w.call({ cmd: 'GetState', id: prunedId });
        assert(
          res.state === 'unknown',
          `expected oldest completed job ${prunedId} pruned, got ${String(res.state)}`
        );
      }
      for (const keptId of countIds.slice(2)) {
        const res = await w.call({ cmd: 'GetState', id: keptId });
        assert(
          res.state === 'completed',
          `expected newest completed job ${keptId} kept, got ${String(res.state)}`
        );
      }

      // 3. Worker-level removeOnComplete: { count: 2 } trims completed jobs via ACK/ACKB.
      const workerQueue = q('c25-worker-roc');
      for (let i = 1; i <= 4; i++) {
        await d.must('add', { queue: workerQueue, name: `w-${i}`, data: { i } });
      }
      await d.must(
        'process',
        {
          queue: workerQueue,
          behavior: 'ok',
          result: 'ok',
          removeOnComplete: { count: 2 },
          until: { processed: 4 },
          timeoutMs: 15_000,
        },
        20_000
      );
      await waitFor(async () => {
        const counts = (await w.call({ cmd: 'GetJobCounts', queue: workerQueue })) as {
          counts?: { completed?: number };
        };
        return counts.counts?.completed === 2;
      }, 10_000);

      // 4. Job-level removeOnFail: { count: 2 } keeps newest 2 of 4 failed jobs.
      const failQueue = q('c25-fail-count');
      const failIds: string[] = [];
      for (let i = 1; i <= 4; i++) {
        const { jobId } = await d.must('add', {
          queue: failQueue,
          name: `f-${i}`,
          data: { i },
          opts: { removeOnFail: { count: 2 } },
        });
        failIds.push(String(jobId));
        await d.must(
          'process',
          {
            queue: failQueue,
            behavior: 'unrecoverable',
            until: { processed: 1 },
            timeoutMs: 15_000,
          },
          20_000
        );
        await Bun.sleep(10);
      }
      for (const prunedId of failIds.slice(0, 2)) {
        const res = await w.call({ cmd: 'GetState', id: prunedId });
        assert(
          res.state === 'unknown',
          `expected oldest failed job ${prunedId} pruned, got ${String(res.state)}`
        );
      }
      for (const keptId of failIds.slice(2)) {
        const res = await w.call({ cmd: 'GetState', id: keptId });
        assert(
          res.state === 'failed',
          `expected newest failed job ${keptId} kept, got ${String(res.state)}`
        );
      }

      // 5. Age + limit pruning ({ age: 0.1, limit: 1 }) deletes the oldest expired completed job only.
      await Bun.sleep(160);
      const { jobId: ageTriggerId } = await d.must('add', {
        queue: countQueue,
        name: 'age-trigger',
        data: { trigger: true },
        opts: { removeOnComplete: { age: 0.1, limit: 1 } },
      });
      await d.must(
        'process',
        {
          queue: countQueue,
          behavior: 'ok',
          result: 'aged',
          until: { processed: 1 },
          timeoutMs: 15_000,
        },
        20_000
      );
      await waitFor(
        async () => (await w.call({ cmd: 'GetState', id: countIds[2] })).state === 'unknown'
      );
      const keptAfterAge = await w.call({ cmd: 'GetState', id: countIds[3] });
      assert(
        keptAfterAge.state === 'completed',
        `expected newer job ${countIds[3]} preserved by limit: 1, got ${String(keptAfterAge.state)}`
      );
      const triggerState = await w.call({ cmd: 'GetState', id: ageTriggerId });
      assert(
        triggerState.state === 'completed',
        `expected fresh trigger job ${String(ageTriggerId)} kept, got ${String(triggerState.state)}`
      );

      // 6. Worker-level removeOnFail: 0 deletes unrecoverable failed job immediately.
      const workerFailQueue = q('c25-worker-rof');
      const { jobId: wfId } = await d.must('add', {
        queue: workerFailQueue,
        name: 'wf-zero',
        data: { n: 1 },
      });
      await d.must(
        'process',
        {
          queue: workerFailQueue,
          behavior: 'unrecoverable',
          removeOnFail: 0,
          until: { processed: 1 },
          timeoutMs: 15_000,
        },
        20_000
      );
      await waitFor(async () => (await w.call({ cmd: 'GetState', id: wfId })).state === 'unknown');
    },
  },
];
