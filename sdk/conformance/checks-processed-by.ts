import { assertCondition as assert, type Check, queueName as q, waitFor } from './check-support';

interface JobProcessedByView {
  id?: unknown;
  processedBy?: unknown;
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0;
}

export const PROCESSED_BY_CHECKS: Check[] = [
  {
    id: 'C23',
    title: 'job.processedBy and WorkerOptions.name propagate across claim, retry, and fallback',
    run: async (d, w) => {
      // 1. Waiting job has no processedBy on both wire GetJob and SDK getJob
      const namedQueue = q('c23-named');
      const { jobId } = await d.must('add', {
        queue: namedQueue,
        name: 'named-task',
        data: { step: 1 },
      });
      await waitFor(async () =>
        Boolean((await w.call({ cmd: 'GetJob', id: jobId }).catch(() => null))?.job)
      );

      const wireWaiting = (await w.call({ cmd: 'GetJob', id: jobId })).job as JobProcessedByView;
      assert(
        wireWaiting.processedBy === undefined || wireWaiting.processedBy === null,
        `waiting job must not have processedBy on wire, got ${JSON.stringify(wireWaiting.processedBy)}`
      );
      const sdkWaiting = (await d.must('getJob', { jobId })).job as JobProcessedByView | null;
      assert(sdkWaiting !== null, 'SDK getJob must find waiting job');
      assert(
        sdkWaiting.processedBy === undefined || sdkWaiting.processedBy === null,
        `waiting job must not have processedBy via SDK, got ${JSON.stringify(sdkWaiting.processedBy)}`
      );

      // 2. Named worker observes job.processedBy inside processor and persists it across GetJob/GetJobs
      await d.must(
        'process',
        {
          queue: namedQueue,
          workerName: 'conf-worker-alpha',
          behavior: 'returnProcessedBy',
          until: { completed: 1 },
          timeoutMs: 20_000,
        },
        30_000
      );

      const activeResult = (await w.call({ cmd: 'GetResult', id: jobId })).result;
      assert(
        activeResult === 'conf-worker-alpha',
        `expected active job.processedBy === 'conf-worker-alpha', got ${JSON.stringify(activeResult)}`
      );

      const wireCompleted = (await w.call({ cmd: 'GetJob', id: jobId })).job as JobProcessedByView;
      assert(
        wireCompleted.processedBy === 'conf-worker-alpha',
        `wire GetJob processedBy mismatch: got ${JSON.stringify(wireCompleted.processedBy)}`
      );
      const sdkCompleted = (await d.must('getJob', { jobId })).job as JobProcessedByView | null;
      assert(sdkCompleted !== null, 'SDK getJob must find completed job');
      assert(
        sdkCompleted.processedBy === 'conf-worker-alpha',
        `SDK getJob processedBy mismatch: got ${JSON.stringify(sdkCompleted.processedBy)}`
      );

      let listedJob: JobProcessedByView | undefined;
      await waitFor(async () => {
        const res = (await w.call({
          cmd: 'GetJobs',
          queue: namedQueue,
          state: 'completed',
          limit: 20,
        })) as { jobs?: JobProcessedByView[] };
        listedJob = (res.jobs ?? []).find((item) => String(item.id) === String(jobId));
        return Boolean(listedJob);
      });
      assert(
        listedJob?.processedBy === 'conf-worker-alpha',
        `wire GetJobs processedBy mismatch: got ${JSON.stringify(listedJob?.processedBy)}`
      );

      // 3. Retry handoff (attempts: 2): conf-worker-fail fails once -> conf-worker-recover completes
      const retryQueue = q('c23-retry');
      const { jobId: retryId } = await d.must('add', {
        queue: retryQueue,
        name: 'handoff',
        data: { retry: true },
        opts: { attempts: 2, backoff: 60_000 },
      });

      let failPhaseError: unknown;
      const failPhase = d
        .must(
          'process',
          {
            queue: retryQueue,
            workerName: 'conf-worker-fail',
            behavior: 'failOnce',
            until: { dlq: 1 },
            timeoutMs: 20_000,
          },
          30_000
        )
        .catch((err: unknown) => {
          failPhaseError = err;
        });

      await waitFor(async () => {
        if (failPhaseError) throw failPhaseError;
        return (await w.call({ cmd: 'GetState', id: retryId })).state === 'delayed';
      });

      // Push a single-attempt sentinel so conf-worker-fail exits cleanly before retry handoff
      await w.call({
        cmd: 'PUSH',
        queue: retryQueue,
        name: 'stop-sentinel',
        data: { sentinel: true },
        maxAttempts: 1,
      });
      await failPhase;
      if (failPhaseError) throw failPhaseError;

      await w.call({ cmd: 'Promote', id: retryId });
      await waitFor(
        async () => (await w.call({ cmd: 'GetState', id: retryId })).state === 'waiting'
      );

      await d.must(
        'process',
        {
          queue: retryQueue,
          workerName: 'conf-worker-recover',
          behavior: 'returnProcessedBy',
          until: { completed: 1 },
          timeoutMs: 20_000,
        },
        30_000
      );

      assert(
        (await w.call({ cmd: 'GetState', id: retryId })).state === 'completed',
        'retried job did not complete on recovering worker'
      );
      const retryActiveResult = (await w.call({ cmd: 'GetResult', id: retryId })).result;
      assert(
        retryActiveResult === 'conf-worker-recover',
        `expected retry active processedBy === 'conf-worker-recover', got ${JSON.stringify(retryActiveResult)}`
      );
      const wireRetry = (await w.call({ cmd: 'GetJob', id: retryId })).job as JobProcessedByView;
      assert(
        wireRetry.processedBy === 'conf-worker-recover',
        `wire GetJob retry processedBy mismatch: got ${JSON.stringify(wireRetry.processedBy)}`
      );
      const sdkRetry = (await d.must('getJob', { jobId: retryId }))
        .job as JobProcessedByView | null;
      assert(sdkRetry !== null, 'SDK getJob must find retried completed job');
      assert(
        sdkRetry.processedBy === 'conf-worker-recover',
        `SDK getJob retry processedBy mismatch: got ${JSON.stringify(sdkRetry.processedBy)}`
      );

      // 4. Unnamed worker completes a job and broker populates non-empty fallback processedBy
      const unnamedQueue = q('c23-unnamed');
      const { jobId: unnamedId } = await d.must('add', {
        queue: unnamedQueue,
        name: 'unnamed-task',
        data: { fallback: true },
      });

      await d.must(
        'process',
        {
          queue: unnamedQueue,
          behavior: 'returnProcessedBy',
          until: { completed: 1 },
          timeoutMs: 20_000,
        },
        30_000
      );

      const unnamedActive = (await w.call({ cmd: 'GetResult', id: unnamedId })).result;
      assert(
        isNonEmptyString(unnamedActive),
        `unnamed worker must observe non-empty active processedBy, got ${JSON.stringify(unnamedActive)}`
      );
      const wireUnnamed = (await w.call({ cmd: 'GetJob', id: unnamedId }))
        .job as JobProcessedByView;
      assert(
        isNonEmptyString(wireUnnamed.processedBy),
        `unnamed worker wire GetJob must have non-empty processedBy, got ${JSON.stringify(wireUnnamed.processedBy)}`
      );
      assert(
        wireUnnamed.processedBy === unnamedActive,
        `unnamed worker active vs wire processedBy mismatch: ${JSON.stringify(unnamedActive)} vs ${JSON.stringify(wireUnnamed.processedBy)}`
      );
      const sdkUnnamed = (await d.must('getJob', { jobId: unnamedId }))
        .job as JobProcessedByView | null;
      assert(sdkUnnamed !== null, 'SDK getJob must find unnamed-worker completed job');
      assert(
        sdkUnnamed.processedBy === wireUnnamed.processedBy,
        `unnamed worker SDK getJob processedBy mismatch: got ${JSON.stringify(sdkUnnamed.processedBy)}, expected ${JSON.stringify(wireUnnamed.processedBy)}`
      );
    },
  },
];
