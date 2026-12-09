import { assertCondition as assert, type Check, queueName as q } from './check-support';

export const PULL_TAGS_CHECKS: Check[] = [
  {
    id: 'C21',
    title: 'worker capability tags route PULL/PULLB via ALL (@>) containment',
    run: async (d, w) => {
      const queue = q('c21-tags');
      const { jobId: h100EuId } = await d.must('add', {
        queue,
        name: 'h100-eu',
        data: { gpu: 'h100', region: 'eu' },
        opts: { tags: ['gpu:h100', 'region:eu', 'model:llama3'] },
      });
      const { jobId: a100EuId } = await d.must('add', {
        queue,
        name: 'a100-eu',
        data: { gpu: 'a100', region: 'eu' },
        opts: { tags: ['gpu:a100', 'region:eu'] },
      });
      const { jobId: plainId } = await d.must('add', {
        queue,
        name: 'plain',
        data: { gpu: 'any' },
      });

      await d.must(
        'process',
        {
          queue,
          behavior: 'ok',
          result: 'h100-done',
          tags: ['gpu:h100', 'region:eu'],
          until: { completed: 1 },
          timeoutMs: 20_000,
        },
        30_000
      );
      assert(
        (await w.call({ cmd: 'GetState', id: h100EuId })).state === 'completed',
        'matching gpu:h100+region:eu job was not completed'
      );
      assert(
        (await w.call({ cmd: 'GetState', id: a100EuId })).state === 'waiting',
        'non-matching gpu:a100 job must stay waiting during gpu:h100+region:eu pull'
      );
      assert(
        (await w.call({ cmd: 'GetState', id: plainId })).state === 'waiting',
        'untagged job must stay waiting during tagged pull'
      );

      await d.must(
        'process',
        {
          queue,
          behavior: 'ok',
          result: 'a100-done',
          tags: ['gpu:a100'],
          until: { completed: 2 },
          timeoutMs: 20_000,
        },
        30_000
      );
      assert(
        (await w.call({ cmd: 'GetState', id: a100EuId })).state === 'completed',
        'matching gpu:a100 job was not completed'
      );
      assert(
        (await w.call({ cmd: 'GetState', id: plainId })).state === 'waiting',
        'untagged job must stay waiting during gpu:a100 pull'
      );

      await d.must(
        'process',
        {
          queue,
          behavior: 'ok',
          result: 'plain-done',
          until: { completed: 3 },
          timeoutMs: 20_000,
        },
        30_000
      );
      assert(
        (await w.call({ cmd: 'GetState', id: plainId })).state === 'completed',
        'unfiltered worker must drain remaining untagged job'
      );
    },
  },
];
