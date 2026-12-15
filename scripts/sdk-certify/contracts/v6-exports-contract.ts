import { CoverageTracker, ensure, type CoverageMode } from '../../../test/core-e2e/support/tracker';
import type { SdkClientModule, TcpConn } from './types';

function createDetachingTelemetry() {
  const spans: Array<{ name: string; ended: boolean; exceptions: unknown[] }> = [];
  const rootCtx = { traceId: 'root-trace', spanId: 'root-span' };
  let activeCtx = rootCtx;
  return {
    spans,
    rootCtx,
    telemetry: {
      tracer: {
        startSpan(name: string) {
          const rec = { name, ended: false, exceptions: [] as unknown[] };
          spans.push(rec);
          return {
            setSpanOnContext: (ctx: typeof rootCtx) => ({ ...ctx, spanId: name }),
            setAttribute: () => undefined,
            setAttributes: () => undefined,
            addEvent: () => undefined,
            recordException: (err: unknown) => {
              rec.exceptions.push(err);
            },
            end: () => {
              rec.ended = true;
            },
          };
        },
      },
      contextManager: {
        active: () => activeCtx,
        root: () => rootCtx,
        with: <T>(ctx: typeof rootCtx, fn: () => T): T => {
          const prev = activeCtx;
          activeCtx = ctx;
          try {
            return fn();
          } finally {
            activeCtx = prev;
          }
        },
        getMetadataFromContext: (ctx: typeof rootCtx) => JSON.stringify(ctx),
        fromMetadata: (ctx: typeof rootCtx, meta: string) => ({
          ...ctx,
          ...(JSON.parse(meta) as Partial<typeof rootCtx>),
        }),
      },
    },
  };
}

export async function runV6ExportsContract(
  client: SdkClientModule,
  conn: TcpConn | null,
  mode: CoverageMode
): Promise<CoverageTracker> {
  const tracker = new CoverageTracker(mode, 'v6-exports-contract');

  tracker.callKey('ErrorCode', () => {
    const ec = client.ErrorCode;
    ensure(
      ec.JobNotExist === -1 &&
        ec.JobLockNotExist === -2 &&
        ec.JobNotInState === -3 &&
        ec.JobPendingChildren === -4 &&
        ec.ParentJobNotExist === -5 &&
        ec.JobLockMismatch === -6 &&
        ec.ParentJobCannotBeReplaced === -7 &&
        ec.JobBelongsToJobScheduler === -8 &&
        ec.JobHasFailedChildren === -9 &&
        ec.SchedulerJobIdCollision === -10 &&
        ec.SchedulerJobSlotsBusy === -11,
      'ErrorCode values mismatch'
    );
    const coded = new client.BunqueueError('missing', { code: ec.JobNotExist });
    ensure(coded.code === ec.JobNotExist, 'BunqueueError.code mismatch');
  });

  tracker.callKey('RelayErrorCode', () => {
    const rc = client.RelayErrorCode;
    ensure(
      rc.InvalidTopic === -1 &&
        rc.InvalidPattern === -2 &&
        rc.NodeNotRegistered === -3 &&
        rc.DataTooLarge === -4 &&
        rc.InvalidId === -5 &&
        rc.IncompatibleLayout === -6,
      'RelayErrorCode values mismatch'
    );
  });

  tracker.callKey('RelayError', () => {
    const err = new client.RelayError(client.RelayErrorCode.InvalidTopic, 'bad..topic');
    ensure(
      err instanceof client.RelayError &&
        err instanceof Error &&
        err.name === 'RelayError' &&
        err.code === client.RelayErrorCode.InvalidTopic &&
        err.message.includes('bad..topic'),
      'RelayError metadata mismatch'
    );
  });

  tracker.callKey('DEFAULT_RELAY_NAMESPACE', () =>
    ensure(client.DEFAULT_RELAY_NAMESPACE === 'default', 'DEFAULT_RELAY_NAMESPACE mismatch')
  );
  tracker.callKey('DEFAULT_RELAY_LEASE_DURATION_MS', () =>
    ensure(client.DEFAULT_RELAY_LEASE_DURATION_MS === 30_000, 'DEFAULT_RELAY_LEASE_DURATION_MS')
  );
  tracker.callKey('DEFAULT_RELAY_MAX_MESSAGE_SIZE', () =>
    ensure(client.DEFAULT_RELAY_MAX_MESSAGE_SIZE === 512 * 1024, 'DEFAULT_RELAY_MAX_MESSAGE_SIZE')
  );
  tracker.callKey('DEFAULT_RELAY_INBOX_MAX_LENGTH', () =>
    ensure(client.DEFAULT_RELAY_INBOX_MAX_LENGTH === 10_000, 'DEFAULT_RELAY_INBOX_MAX_LENGTH')
  );
  tracker.callKey('DEFAULT_RELAY_BLOCK_TIMEOUT_MS', () =>
    ensure(client.DEFAULT_RELAY_BLOCK_TIMEOUT_MS === 5_000, 'DEFAULT_RELAY_BLOCK_TIMEOUT_MS')
  );

  tracker.callKey('resolveRelayDefaults', () => {
    const def = client.resolveRelayDefaults();
    ensure(
      def.namespace === 'default' &&
        def.leaseDuration === 30_000 &&
        def.heartbeatInterval === 10_000 &&
        def.sweepInterval === 30_000 &&
        def.maxMessageSize === 512 * 1024 &&
        def.inboxMaxLength === 10_000 &&
        def.lagThreshold === 5_000 &&
        def.blockTimeout === 5_000,
      'resolveRelayDefaults defaults mismatch'
    );
    const custom = client.resolveRelayDefaults({
      namespace: 'ops',
      leaseDuration: 9_000,
      inboxMaxLength: 100,
    });
    ensure(
      custom.namespace === 'ops' &&
        custom.heartbeatInterval === 3_000 &&
        custom.sweepInterval === 9_000 &&
        custom.lagThreshold === 50,
      'resolveRelayDefaults overrides mismatch'
    );
  });

  tracker.callKey('MetricNames', () => {
    const m = client.MetricNames;
    ensure(
      Object.keys(m).length === 8 &&
        m.QueueJobsCount === 'bunqueue.queue.jobs' &&
        m.JobsCompleted === 'bunqueue.jobs.completed' &&
        m.JobsFailed === 'bunqueue.jobs.failed' &&
        m.JobDuration === 'bunqueue.job.duration',
      'MetricNames mismatch'
    );
  });

  tracker.callKey('TelemetryAttributes', () => {
    const a = client.TelemetryAttributes;
    ensure(
      Object.keys(a).length === 37 &&
        a.QueueName === 'bunqueue.queue.name' &&
        a.JobSchedulerId === 'bunqueue.job.scheduler.id' &&
        a.QueueJobsState === 'bunqueue.queue.jobs.state',
      'TelemetryAttributes mismatch'
    );
  });

  const tel = createDetachingTelemetry();
  tracker.callKey('withDetachedContext', () => {
    const reqCtx = { traceId: 'req-1', spanId: 'span-1' };
    let detachedId = '';
    const res = tel.telemetry.contextManager.with(reqCtx, () =>
      client.withDetachedContext(tel.telemetry, () => {
        detachedId = tel.telemetry.contextManager.active().traceId;
        return 'detached-ok';
      })
    );
    ensure(res === 'detached-ok' && detachedId === 'root-trace', 'withDetachedContext failed');
    ensure(client.withDetachedContext(undefined, () => 7) === 7, 'withDetachedContext undefined');
  });

  await tracker.invokeKey('trace', async () => {
    const out = await client.trace(
      tel.telemetry,
      client.SpanKind.PRODUCER,
      'cert-q',
      'add',
      'cert-q',
      async (_span, meta) => {
        ensure(typeof meta === 'string' && meta.includes('add cert-q'), 'trace dstMeta bad');
        return 99;
      },
      JSON.stringify({ traceId: 'up', spanId: 'sp' })
    );
    ensure(out === 99 && tel.spans.length === 1 && tel.spans[0]?.ended === true, 'trace span bad');
    let cfCaught: unknown;
    try {
      await client.trace(
        tel.telemetry,
        client.SpanKind.CONSUMER,
        'cert-q',
        'proc',
        'cert-q',
        () => {
          throw new client.DelayedError('later');
        }
      );
    } catch (err) {
      cfCaught = err;
    }
    ensure(
      cfCaught instanceof client.DelayedError && tel.spans[1]?.exceptions.length === 0,
      'trace must not record control-flow exception'
    );
  });

  tracker.call('Job', 'optsFromJSON', () => {
    const parsed = client.Job.optsFromJSON(
      '{"attempts":4,"fpof":true,"kl":25,"__proto__":{"polluted":true}}'
    );
    ensure(
      parsed.attempts === 4 &&
        parsed.failParentOnFailure === true &&
        parsed.keepLogs === 25 &&
        !Object.hasOwn(parsed, '__proto__'),
      `Job.optsFromJSON mismatch: ${JSON.stringify(parsed)}`
    );
    ensure(Object.keys(client.Job.optsFromJSON(undefined)).length === 0, 'optsFromJSON undefined');
  });

  const qName = `cert-v6-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`;
  const queue = new client.Queue<{ v: number }>(
    qName,
    conn ? { connection: { ...conn, poolSize: 1 } } : { embedded: true }
  );
  const scheduler = new client.JobScheduler(
    qName,
    conn ? { connection: { ...conn, poolSize: 1 } } : { embedded: true }
  );
  try {
    tracker.callKey('isJobScheduler', () => {
      ensure(client.isJobScheduler(scheduler) === true, 'isJobScheduler(scheduler)');
      ensure(client.isJobScheduler(queue) === false, 'isJobScheduler(queue)');
      ensure(client.isJobScheduler(null) === false, 'isJobScheduler(null)');
    });
    const staticAdded = await client.Job.addJob(queue, 'static-add-job', { v: 11 });
    ensure(staticAdded.id.length > 0 && staticAdded.data.v === 11, 'Job.addJob static failed');
  } finally {
    await scheduler.close().catch(() => {});
    await queue.obliterateAsync().catch(() => {});
    queue.close();
  }

  return tracker;
}
