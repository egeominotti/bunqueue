import { assertCondition as assert, type Check, queueName as q, waitFor } from './check-support';

export const LOCK_RENEWAL_CHECKS: Check[] = [
  {
    id: 'C24',
    title: 'JobHeartbeatB stale reporting and Worker lockRenewalFailed fire once per lost lease',
    run: async (d, w) => {
      // 1. Wire-level JobHeartbeatB contract: omit stale on full success, include exact stale on loss.
      const wireQueue = q('c24-wire');
      const a = await d.must('add', { queue: wireQueue, name: 'lease-a', data: { n: 1 } });
      const b = await d.must('add', { queue: wireQueue, name: 'lease-b', data: { n: 2 } });
      await waitFor(
        async () => Number((await w.call({ cmd: 'Count', queue: wireQueue })).count) >= 2
      );

      const p1 = (await w.call({
        cmd: 'PULL',
        queue: wireQueue,
        owner: 'c24-wire-owner',
        lockTtl: 30_000,
        timeout: 0,
      })) as { job?: { id?: string }; token?: string };
      const p2 = (await w.call({
        cmd: 'PULL',
        queue: wireQueue,
        owner: 'c24-wire-owner',
        lockTtl: 30_000,
        timeout: 0,
      })) as { job?: { id?: string }; token?: string };
      const id1 = String(p1.job?.id ?? '');
      const id2 = String(p2.job?.id ?? '');
      const tok1 = String(p1.token ?? '');
      const tok2 = String(p2.token ?? '');
      assert(
        [id1, id2].sort().join(',') === [String(a.jobId), String(b.jobId)].sort().join(','),
        `expected both pushed jobs pulled, got ${id1}, ${id2}`
      );

      const fullOk = (await w.call({
        cmd: 'JobHeartbeatB',
        ids: [id1, id2],
        tokens: [tok1, tok2],
      })) as { data?: { count?: number; stale?: unknown } };
      assert(
        fullOk.data?.count === 2 && fullOk.data?.stale === undefined,
        `full renewal must omit stale and return count=2, got ${JSON.stringify(fullOk.data)}`
      );

      const partial = (await w.call({
        cmd: 'JobHeartbeatB',
        ids: [id1, id2],
        tokens: [tok1, 'c24-invalid-token'],
      })) as { data?: { count?: number; stale?: string[] } };
      assert(
        partial.data?.count === 1 &&
          Array.isArray(partial.data?.stale) &&
          partial.data.stale.length === 1 &&
          partial.data.stale[0] === id2,
        `partial renewal must return count=1 and stale=[${id2}], got ${JSON.stringify(partial.data)}`
      );

      // 2. SDK Worker E2E: short lease expires before delayed heartbeat -> lockRenewalFailed fires once.
      const workerQueue = q('c24-worker');
      const { jobId } = await d.must('add', {
        queue: workerQueue,
        name: 'long-gpu-task',
        data: { epoch: 1 },
      });
      await waitFor(async () =>
        Boolean((await w.call({ cmd: 'GetJob', id: jobId }).catch(() => null))?.job)
      );

      const observed = (await d.must(
        'observeLockRenewalFailed',
        {
          queue: workerQueue,
          lockTtlMs: 120,
          heartbeatIntervalMs: 320,
          extraWaitMs: 450,
          timeoutMs: 15_000,
        },
        25_000
      )) as { events?: string[][] };

      const events = observed.events ?? [];
      assert(
        events.length === 1,
        `expected lockRenewalFailed exactly once per lost delivery, got ${JSON.stringify(events)}`
      );
      assert(
        Array.isArray(events[0]) && events[0].includes(String(jobId)),
        `expected lockRenewalFailed payload to contain ${String(jobId)}, got ${JSON.stringify(events[0])}`
      );
    },
  },
];
