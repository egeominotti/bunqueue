import { assertCondition as assert, type Check, queueName as q, waitFor } from './check-support';

export const BACKOFF_CHECKS: Check[] = [
  {
    id: 'C26',
    title: 'BackoffOptions.jitter (0..1) and Worker custom backoffStrategy (+delay, 0, -1)',
    run: async (d, w) => {
      // 1. Deterministic jitter: 0 persists backoffConfig.jitter and retries with exact delay.
      const jitQueue = q('c26-jitter');
      const { jobId: fixedId } = await d.must('add', {
        queue: jitQueue,
        name: 'fixed-j0',
        data: { n: 1 },
        opts: { attempts: 2, backoff: { type: 'fixed', delay: 200, jitter: 0 } },
      });
      const fetchedFixed = (await w.call({ cmd: 'GetJob', id: fixedId })) as {
        job?: { backoffConfig?: { type?: string; delay?: number; jitter?: number } };
      };
      assert(
        fetchedFixed.job?.backoffConfig?.type === 'fixed' &&
          fetchedFixed.job?.backoffConfig?.delay === 200 &&
          fetchedFixed.job?.backoffConfig?.jitter === 0,
        `expected backoffConfig {type:fixed,delay:200,jitter:0}, got ${JSON.stringify(fetchedFixed.job?.backoffConfig)}`
      );
      const t0 = Date.now();
      await d.must(
        'process',
        {
          queue: jitQueue,
          behavior: 'failOnce',
          result: 'fixed-ok',
          until: { completed: 1 },
          timeoutMs: 15_000,
        },
        20_000
      );
      const elapsedFixed = Date.now() - t0;
      assert(
        elapsedFixed >= 170,
        `fixed jitter:0 delay=200 must wait ~200ms before retry, elapsed=${elapsedFixed}ms`
      );

      // 2. Custom backoffStrategy returning positive delay (linear150 -> 150ms on 1st fail).
      const linearQueue = q('c26-linear');
      await d.must('add', {
        queue: linearQueue,
        name: 'lin-job',
        data: { n: 2 },
        opts: { attempts: 3, backoff: { type: 'custom-linear' } },
      });
      const tLin = Date.now();
      await d.must(
        'process',
        {
          queue: linearQueue,
          behavior: 'failOnce',
          result: 'lin-ok',
          backoffStrategy: 'linear150',
          until: { completed: 1 },
          timeoutMs: 15_000,
        },
        20_000
      );
      const elapsedLin = Date.now() - tLin;
      assert(
        elapsedLin >= 120,
        `custom backoffStrategy linear150 must wait ~150ms, elapsed=${elapsedLin}ms`
      );

      // 3. Custom backoffStrategy returning 0 retries immediately without delay.
      const zeroQueue = q('c26-zero');
      await d.must('add', {
        queue: zeroQueue,
        name: 'zero-job',
        data: { n: 3 },
        opts: { attempts: 3, backoff: { type: 'custom-zero' } },
      });
      await d.must(
        'process',
        {
          queue: zeroQueue,
          behavior: 'failOnce',
          result: 'zero-ok',
          backoffStrategy: 'zero',
          until: { completed: 1 },
          timeoutMs: 15_000,
        },
        20_000
      );

      // 4. Custom backoffStrategy returning -1 cancels retry immediately (moves to failed on 1st attempt).
      const abortQueue = q('c26-abort');
      const { jobId: abortId } = await d.must('add', {
        queue: abortQueue,
        name: 'abort-job',
        data: { n: 4 },
        opts: { attempts: 5, backoff: { type: 'custom-abort' } },
      });
      await d.must(
        'process',
        {
          queue: abortQueue,
          behavior: 'failOnce',
          backoffStrategy: 'abort',
          until: { failed: 1 },
          timeoutMs: 15_000,
        },
        20_000
      );
      await waitFor(
        async () => (await w.call({ cmd: 'GetState', id: abortId })).state === 'failed'
      );
      const abortSnap = (await w.call({ cmd: 'GetJob', id: abortId })) as {
        job?: { attempts?: number };
      };
      assert(
        abortSnap.job?.attempts === 1,
        `backoffStrategy -1 must stop after 1 attempt, got attempts=${String(abortSnap.job?.attempts)}`
      );

      // 5. Broker rejects out-of-range jitter (> 1 and < 0) on wire PUSH.
      let highRejected = false;
      try {
        await w.call({
          cmd: 'PUSH',
          queue: jitQueue,
          name: 'bad-jit',
          data: {},
          backoff: { type: 'fixed', delay: 100, jitter: 1.5 },
        });
      } catch {
        highRejected = true;
      }
      assert(highRejected, 'PUSH must reject jitter > 1');

      let lowRejected = false;
      try {
        await w.call({
          cmd: 'PUSH',
          queue: jitQueue,
          name: 'bad-jit-neg',
          data: {},
          backoff: { type: 'fixed', delay: 100, jitter: -0.1 },
        });
      } catch {
        lowRejected = true;
      }
      assert(lowRejected, 'PUSH must reject jitter < 0');
    },
  },
];
