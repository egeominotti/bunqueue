import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import {
  FlowProducer,
  Job,
  Queue,
  SandboxedWorker,
  UnrecoverableError,
  Worker,
} from '../src/client';
import { paginateFlowDependencies } from '../src/client/flowJobDependencies';
import { formatQueueQualifiedName } from '../src/client/jobJson';
import type { Span, Telemetry } from '../src/client/telemetry';
import { SpanKind } from '../src/client/telemetry';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import {
  type CoreE2eHarness,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
} from './docs-guide-support';

let harness: CoreE2eHarness | null = null;
const tempDirs: string[] = [];
const extraCleanups: Array<() => Promise<void> | void> = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  for (const fn of extraCleanups.splice(0).reverse()) {
    try {
      await fn();
    } catch {}
  }
  await closeHarness(harness);
  harness = null;
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('BullMQ v6 Job statics, prefix, queueQualifiedName, toFlowEntry, addJob, optsFromJSON', () => {
  test('Job.optsFromJSON parses JSON strings, BullMQ short aliases, plain objects, and rejects __proto__', () => {
    const parsed = Job.optsFromJSON(
      JSON.stringify({
        attempts: 4,
        priority: 5,
        fpof: true,
        idof: true,
        cpof: false,
        rdof: true,
        kl: 20,
        sl: 1024,
      })
    );
    expect(parsed.attempts).toBe(4);
    expect(parsed.priority).toBe(5);
    expect(parsed.failParentOnFailure).toBe(true);
    expect(parsed.ignoreDependencyOnFailure).toBe(true);
    expect(parsed.continueParentOnFailure).toBe(false);
    expect(parsed.removeDependencyOnFailure).toBe(true);
    expect(parsed.keepLogs).toBe(20);
    expect(parsed.sizeLimit).toBe(1024);

    const safe = Job.optsFromJSON('{"__proto__":{"polluted":true},"attempts":2}');
    expect(Object.hasOwn(safe, '__proto__')).toBe(false);
    expect((safe as Record<string, unknown>).polluted).toBeUndefined();
    expect(safe.attempts).toBe(2);

    expect(Job.optsFromJSON(undefined)).toEqual({});
    expect(Job.optsFromJSON('not-valid-json')).toEqual({});
    expect(Job.optsFromJSON('[1,2,3]')).toEqual({});
    expect(Job.optsFromJSON({ attempts: 3, delay: 500 })).toEqual({ attempts: 3, delay: 500 });
  });

  test('Job prefix, queueQualifiedName, toFlowEntry, instance addJob and static Job.addJob', async () => {
    harness = await startHarness('v6-job-statics', 'embedded');
    const defaultQueue = harness.queue<{ x: number }, string, 'task'>('default-q');
    const added = await Job.addJob(defaultQueue, 'task', { x: 1 }, { durable: true, delay: 250 });
    expect(added).toBeInstanceOf(Job);
    expect(added.prefix).toBe('bull');
    expect(added.queueQualifiedName).toBe(`bull:${defaultQueue.name}`);
    expect(added.toJSON().queueQualifiedName).toBe(`bull:${defaultQueue.name}`);
    expect(added.asJSONSandbox().prefix).toBe('bull');

    const flowEntry = added.toFlowEntry({ parentKey: 'bull:parent:1' });
    expect(flowEntry.jobId).toBe(added.id);
    expect(flowEntry.prefix).toBe('bull');
    expect(flowEntry.queueName).toBe(defaultQueue.name);
    expect(flowEntry.parentKeyOpts).toEqual({ parentKey: 'bull:parent:1' });
    expect(flowEntry.jobData.id).toBe(added.id);
    expect(flowEntry.jobData.name).toBe('task');

    // Instance job.addJob() on a manually constructed Job
    const manualJob = new Job(defaultQueue, 'task', { x: 42 }, { durable: true });
    const returnedId = await manualJob.addJob();
    expect(returnedId).toBeTruthy();
    expect(manualJob.id).toBe(returnedId);
    const fetched = await defaultQueue.getJob(returnedId);
    expect(fetched?.data).toEqual({ x: 42 });

    // Custom prefix on Queue / Job
    const prefixedName = `prefixed-${crypto.randomUUID().slice(0, 8)}`;
    const customQueue = new Queue<{ x: number }>(
      prefixedName,
      harness.queueOptions({ prefixKey: 'acme:' })
    );
    extraCleanups.push(() => customQueue.close());
    const prefixedJob = await customQueue.add('run', { x: 7 }, { durable: true });
    expect(prefixedJob.prefix).toBe('acme');
    expect(prefixedJob.queueQualifiedName).toBe(`acme:${prefixedName}`);
    expect(prefixedJob.toJSON().queueQualifiedName).toBe(`acme:${prefixedName}`);
    expect(prefixedJob.asJSONSandbox().prefix).toBe('acme');
    expect(prefixedJob.toFlowEntry().prefix).toBe('acme');

    const customLike = new Job(
      { name: 'emails', prefix: 'myapp' },
      'send',
      { x: 9 },
      {},
      'custom-1'
    );
    expect(customLike.prefix).toBe('myapp');
    expect(customLike.queueQualifiedName).toBe('myapp:emails');
    expect(customLike.toJSON().queueQualifiedName).toBe('myapp:emails');

    const clonedCustom = Job.fromJob(customQueue, prefixedJob);
    expect(clonedCustom.prefix).toBe('acme');
    expect(clonedCustom.queueQualifiedName).toBe(`acme:${prefixedName}`);

    const fromJsonPrefixed = Job.fromJSON(
      { name: 'emails', prefix: 'myapp' },
      { ...customLike.asJSON(), prefix: 'myapp', deferredFailure: 'deferred-from-json' }
    );
    expect(fromJsonPrefixed.prefix).toBe('myapp');
    expect(fromJsonPrefixed.queueQualifiedName).toBe('myapp:emails');
    expect(fromJsonPrefixed.deferredFailure).toBe('deferred-from-json');
  });
});

for (const mode of MODES) {
  describe(`BullMQ v6 Job, Worker & Dedup parity [${mode}]`, () => {
    test('deferredFailure via Queue.add auto-fails on claim without invoking processor', async () => {
      harness = await startHarness('v6-deferred-fail', mode);
      const queue = harness.queue<{ kind: string }>('df-q');

      const bad = await queue.add(
        'bad-job',
        { kind: 'bad' },
        { attempts: 4, deferredFailure: 'pre-rejected by admission', durable: true }
      );
      expect(bad.deferredFailure).toBe('pre-rejected by admission');
      const beforePull = await queue.getJob(bad.id);
      expect(beforePull?.deferredFailure).toBe('pre-rejected by admission');
      expect(beforePull?.toJSON().deferredFailure).toBe('pre-rejected by admission');
      expect(beforePull?.asJSON().deferredFailure).toBe('pre-rejected by admission');
      expect(beforePull?.asJSONSandbox().deferredFailure).toBe('pre-rejected by admission');

      const good = await queue.add('good-job', { kind: 'good' }, { durable: true });
      const bulkAdded = await queue.addBulk([
        {
          name: 'bulk-bad',
          data: { kind: 'bulk-bad' },
          opts: { attempts: 3, deferredFailure: 'bulk-rejected', durable: true },
        },
        { name: 'bulk-good', data: { kind: 'bulk-good' }, opts: { durable: true } },
      ]);
      expect(bulkAdded[0].deferredFailure).toBe('bulk-rejected');

      const processedIds: string[] = [];
      harness.worker<{ kind: string }, string>(
        queue.name,
        async (job) => {
          processedIds.push(job.id);
          return `ok:${job.data.kind}`;
        },
        { concurrency: 1 }
      );

      await waitForState(queue, good.id, 'completed', 10_000);
      await waitForState(queue, bulkAdded[1].id, 'completed', 10_000);
      await waitForState(queue, bad.id, 'failed', 10_000);
      await waitForState(queue, bulkAdded[0].id, 'failed', 10_000);

      expect(processedIds.sort()).toEqual([good.id, bulkAdded[1].id].sort());
      const failedBad = await queue.getJob(bad.id);
      expect(failedBad?.failedReason).toBe('pre-rejected by admission');
      const failedBulk = await queue.getJob(bulkAdded[0].id);
      expect(failedBulk?.failedReason).toBe('bulk-rejected');
    }, 20_000);

    test('DeduplicationOptions.reschedule reschedules a delayed job to run immediately', async () => {
      harness = await startHarness('v6-dedup-resched', mode);
      const queue = harness.queue<{ step: number }>('resched-q');

      const orig = await queue.add(
        'sync',
        { step: 1 },
        {
          delay: 60_000,
          deduplication: { id: 'sync-key-1', ttl: 30_000 },
          durable: true,
        }
      );
      expect(await queue.getJobState(orig.id)).toBe('delayed');

      const rescheduled = await queue.add(
        'sync',
        { step: 2 },
        {
          delay: 0,
          deduplication: { id: 'sync-key-1', ttl: 30_000, extend: true, reschedule: true },
          durable: true,
        }
      );
      expect(rescheduled.id).toBe(orig.id);
      expect(await queue.getJobState(orig.id)).toBe('waiting');

      // Reschedule waiting job back to delayed (+60s)
      const delayedAgain = await queue.add(
        'sync',
        { step: 3 },
        {
          delay: 60_000,
          deduplication: { id: 'sync-key-1', reschedule: true },
          durable: true,
        }
      );
      expect(delayedAgain.id).toBe(orig.id);
      expect(await queue.getJobState(orig.id)).toBe('delayed');
    }, 20_000);

    test('MoveToDelayedOpts (fieldsToUpdate, skipAttempt) and RetryJobOpts (fieldsToUpdate, resetAttempts*)', async () => {
      harness = await startHarness('v6-move-retry-opts', mode);
      const queue = harness.queue<{ step: number; tag?: string }>('opts-q');

      // 1. moveToDelayed with skipAttempt: true and fieldsToUpdate from active processor
      const jDelay = await queue.add('delay-me', { step: 1 }, { attempts: 3, durable: true });
      let delayedOnce = false;
      const wDelay = harness.worker<{ step: number; tag?: string }>(
        queue.name,
        async (job) => {
          if (!delayedOnce) {
            delayedOnce = true;
            await job.moveToDelayed(Date.now() + 60_000, job.token, {
              skipAttempt: true,
              fieldsToUpdate: {
                data: { step: 2, tag: 'patched' },
                progress: 45,
                opts: { priority: 8 },
              },
            });
            return;
          }
          return 'done';
        },
        { concurrency: 1 }
      );
      await waitForState(queue, jDelay.id, 'delayed', 10_000);
      await wDelay.close();

      const afterDelay = await queue.getJob(jDelay.id);
      expect(afterDelay?.attemptsMade).toBe(0);
      expect(afterDelay?.attemptsStarted).toBe(1);
      expect(afterDelay?.data).toEqual({ step: 2, tag: 'patched' });
      expect(afterDelay?.progress).toBe(45);
      expect(afterDelay?.priority).toBe(8);

      // 2. moveToDelayed with skipAttempt: false increments attemptsMade
      const jCount = await queue.add('count-me', { step: 1 }, { attempts: 3, durable: true });
      const wCount = harness.worker<{ step: number; tag?: string }>(
        queue.name,
        async (job) => {
          await job.moveToDelayed(Date.now() + 60_000, job.token, { skipAttempt: false });
        },
        { concurrency: 1 }
      );
      await waitForState(queue, jCount.id, 'delayed', 10_000);
      await wCount.close();
      expect((await queue.getJob(jCount.id))?.attemptsMade).toBe(1);

      // 3. Failed job -> retry('failed', { fieldsToUpdate, resetAttemptsMade: false, resetAttemptsStarted: false })
      const qRetry = harness.queue<{ v: number; fixed?: boolean }>('retry-opts-q');
      const jFail = await qRetry.add(
        'fail-job',
        { v: 1 },
        { attempts: 2, backoff: 0, durable: true }
      );
      const wFail = harness.worker<{ v: number; fixed?: boolean }>(
        qRetry.name,
        async () => {
          throw new Error('boom');
        },
        { concurrency: 1 }
      );
      await waitForState(qRetry, jFail.id, 'failed', 10_000);
      await wFail.close();

      const failedHandle = await qRetry.getJob(jFail.id);
      expect(failedHandle?.attemptsMade).toBe(2);
      expect(failedHandle?.attemptsStarted).toBe(2);

      await failedHandle!.retry('failed', {
        resetAttemptsMade: false,
        resetAttemptsStarted: false,
        fieldsToUpdate: { data: { v: 2, fixed: true } },
      });
      const afterPreserve = await qRetry.getJob(jFail.id);
      expect(await qRetry.getJobState(jFail.id)).toBe('waiting');
      expect(afterPreserve?.attemptsMade).toBe(2);
      expect(afterPreserve?.attemptsStarted).toBe(2);
      expect(afterPreserve?.data).toEqual({ v: 2, fixed: true });

      // Complete it, then retry('completed', { resetAttemptsMade: true, resetAttemptsStarted: true, fieldsToUpdate })
      const wComplete = harness.worker<{ v: number; fixed?: boolean }>(
        qRetry.name,
        async (job) => ({ ok: job.data.v }),
        { concurrency: 1 }
      );
      await waitForState(qRetry, jFail.id, 'completed', 10_000);
      await wComplete.close();

      const completedHandle = await qRetry.getJob(jFail.id);
      await completedHandle!.retry('completed', {
        resetAttemptsMade: true,
        resetAttemptsStarted: true,
        fieldsToUpdate: { data: { v: 3, fixed: true } },
      });
      expect(await qRetry.getJobState(jFail.id)).toBe('waiting');
      const afterCompReset = await qRetry.getJob(jFail.id);
      expect(afterCompReset?.attemptsMade).toBe(0);
      expect(afterCompReset?.attemptsStarted).toBe(0);
      expect(afterCompReset?.data).toEqual({ v: 3, fixed: true });
    }, 30_000);

    test('GetDependenciesOpts.{failed, ignored} with cursor pagination on flow parent/children', async () => {
      harness = await startHarness('v6-deps-failed-ignored', mode);
      const q = harness.queue<{ role: string; fail?: boolean }>('deps-flow-q');
      const flow = harness.flow();

      const parentObserved: {
        deps: Awaited<ReturnType<Job['getDependencies']>> | null;
        counts: Awaited<ReturnType<Job['getDependenciesCount']>> | null;
      } = { deps: null, counts: null };

      const node = await flow.add({
        name: 'parent',
        queueName: q.name,
        data: { role: 'parent' },
        opts: { durable: true },
        children: [
          {
            name: 'ign-1',
            queueName: q.name,
            data: { role: 'child', fail: true },
            opts: { attempts: 1, ignoreDependencyOnFailure: true, durable: true },
          },
          {
            name: 'ign-2',
            queueName: q.name,
            data: { role: 'child', fail: true },
            opts: { attempts: 1, ignoreDependencyOnFailure: true, durable: true },
          },
          {
            name: 'ok-1',
            queueName: q.name,
            data: { role: 'child' },
            opts: { durable: true },
          },
        ],
      });

      const w = harness.worker<{ role: string; fail?: boolean }>(
        q.name,
        async (job) => {
          if (job.data.fail) throw new Error(`err-${job.name}`);
          if (job.name === 'parent') {
            parentObserved.deps = await job.getDependencies({
              ignored: { cursor: 0, count: 1 },
              processed: { cursor: 0, count: 10 },
            });
            parentObserved.counts = await job.getDependenciesCount({
              ignored: { count: 10 },
              failed: { count: 10 },
            });
            const page2 = await job.getDependencies({
              ignored: { cursor: parentObserved.deps.nextIgnoredCursor, count: 1 },
            });
            return {
              page1Count: Object.keys(parentObserved.deps.ignored ?? {}).length,
              page1Next: parentObserved.deps.nextIgnoredCursor,
              page2Count: Object.keys(page2.ignored ?? {}).length,
              page2Next: page2.nextIgnoredCursor,
            };
          }
          return 'ok';
        },
        { concurrency: 4 }
      );

      await waitForState(q, node.job.id, 'completed', 15_000);
      await w.close();

      expect(parentObserved.deps).not.toBeNull();
      expect(Object.keys(parentObserved.deps!.ignored ?? {})).toHaveLength(1);
      expect(parentObserved.deps!.nextIgnoredCursor).toBe(1);
      expect(parentObserved.counts?.ignored).toBe(2);

      // Also test failed children via continueParentOnFailure + Queue/Flow job.getDependencies
      const qFail = harness.queue<{ role: string; fail?: boolean }>('deps-failed-q');
      const failObserved: {
        page1: Awaited<ReturnType<Job['getDependencies']>> | null;
        page2: Awaited<ReturnType<Job['getDependencies']>> | null;
        counts: Awaited<ReturnType<Job['getDependenciesCount']>> | null;
      } = { page1: null, page2: null, counts: null };

      const failNode = await flow.add({
        name: 'parent-cont',
        queueName: qFail.name,
        data: { role: 'parent' },
        opts: { durable: true },
        children: [
          {
            name: 'f-1',
            queueName: qFail.name,
            data: { role: 'child', fail: true },
            opts: { attempts: 1, continueParentOnFailure: true, durable: true },
          },
          {
            name: 'f-2',
            queueName: qFail.name,
            data: { role: 'child', fail: true },
            opts: { attempts: 1, continueParentOnFailure: true, durable: true },
          },
        ],
      });

      const wFail = harness.worker<{ role: string; fail?: boolean }>(
        qFail.name,
        async (job) => {
          if (job.data.fail) throw new Error(`boom-${job.name}`);
          if (job.name === 'parent-cont') {
            // Wait briefly for both children to record failures if parent woke on first failure
            await waitUntil(async () => {
              const vals = await job.getFailedChildrenValues();
              return Object.keys(vals).length >= 1;
            }, 'failed child recorded');
            failObserved.page1 = await job.getDependencies({ failed: { cursor: 0, count: 1 } });
            const queueParent = await qFail.getJob(job.id);
            failObserved.counts = await queueParent!.getDependenciesCount({
              failed: { count: 10 },
            });
            if (failObserved.page1.nextFailedCursor && failObserved.page1.nextFailedCursor > 0) {
              failObserved.page2 = await queueParent!.getDependencies({
                failed: { cursor: failObserved.page1.nextFailedCursor, count: 1 },
              });
            }
          }
          return 'ok';
        },
        { concurrency: 1 }
      );
      await waitForState(qFail, failNode.job.id, 'completed', 15_000);
      await wFail.close();

      expect(failObserved.page1).not.toBeNull();
      expect(Object.keys(failObserved.page1!.failed ?? {}).length).toBeGreaterThanOrEqual(1);
      expect(failObserved.counts?.failed ?? 0).toBeGreaterThanOrEqual(1);
      if (failObserved.page2) {
        expect(Object.keys(failObserved.page2.failed ?? {}).length).toBeGreaterThanOrEqual(1);
      }
    }, 30_000);

    test('WorkerOptions (maxStartedAttempts, maximumRateLimitDelay, stalledInterval, metrics, prefix) & Worker.{disconnect, trace, getNextJob({block:true})}', async () => {
      harness = await startHarness('v6-worker-opts', mode);

      // 1. maxStartedAttempts stops retries unrecoverably before invoking processor on attempt 3
      const qMax = harness.queue<{ n: number }>('max-started-q');
      const jobMax = await qMax.add('loop', { n: 1 }, { attempts: 6, backoff: 0, durable: true });
      let invocations = 0;
      const wMax = harness.worker<{ n: number }>(
        qMax.name,
        async () => {
          invocations++;
          throw new Error(`transient-${invocations}`);
        },
        {
          concurrency: 1,
          maxStartedAttempts: 2,
          stalledInterval: 15_000,
          metrics: { maxDataPoints: 120 },
        }
      );
      expect(wMax.opts.maxStartedAttempts).toBe(2);
      expect(wMax.opts.stalledInterval).toBe(15_000);
      expect(wMax.opts.metrics).toEqual({ maxDataPoints: 120 });

      await waitForState(qMax, jobMax.id, 'failed', 10_000);
      expect(invocations).toBe(2);
      const failedMax = await qMax.getJob(jobMax.id);
      expect(failedMax?.failedReason).toContain('2');
      await wMax.disconnect();
      expect(wMax.isClosed()).toBe(true);

      // 2. maximumRateLimitDelay clamps long rateLimit(10_000) so job finishes quickly
      const qRl = harness.queue<{ n: number }>('rl-cap-q');
      let rlProcessed = 0;
      const wRl = harness.worker<{ n: number }>(
        qRl.name,
        async () => {
          rlProcessed++;
          return rlProcessed;
        },
        { concurrency: 1, maximumRateLimitDelay: 80, autorun: false }
      );
      wRl.rateLimit(10_000);
      const startedAt = Date.now();
      wRl.run();
      const jRl = await qRl.add('rl-job', { n: 1 }, { durable: true });
      await waitForState(qRl, jRl.id, 'completed', 5_000);
      const elapsed = Date.now() - startedAt;
      expect(elapsed).toBeLessThan(2_500);
      expect(rlProcessed).toBe(1);
      await wRl.disconnect();

      // 3. Worker.prefix option matches Queue with same prefixKey
      const baseName = `wpref-${crypto.randomUUID().slice(0, 8)}`;
      const prefQ = new Queue<{ ok: boolean }>(
        baseName,
        harness.queueOptions({ prefixKey: 'ns:' })
      );
      extraCleanups.push(() => prefQ.close());
      let seenPrefix: string | undefined;
      let seenQualified: string | undefined;
      const prefW = new Worker<{ ok: boolean }>(
        baseName,
        async (job) => {
          seenPrefix = job.prefix;
          seenQualified = job.queueQualifiedName;
          return true;
        },
        harness.workerOptions({ prefix: 'ns:' })
      );
      extraCleanups.push(() => prefW.close(true));
      const pj = await prefQ.add('check', { ok: true }, { durable: true });
      await waitForState(prefQ, pj.id, 'completed', 10_000);
      expect(seenPrefix).toBe('ns');
      expect(seenQualified).toBe(`ns:${baseName}`);

      // 4. Worker.trace delegates to telemetry adapter
      const recordedSpans: Array<{ name: string; kind: SpanKind; ended: boolean }> = [];
      const telemetry: Telemetry<Record<string, unknown>> = {
        tracer: {
          startSpan(name, opts) {
            const entry = { name, kind: opts?.kind ?? SpanKind.INTERNAL, ended: false };
            recordedSpans.push(entry);
            const span: Span<Record<string, unknown>> = {
              setSpanOnContext: (ctx) => ({ ...ctx, span: name }),
              setAttribute: () => {},
              setAttributes: () => {},
              addEvent: () => {},
              recordException: () => {},
              end: () => {
                entry.ended = true;
              },
            };
            return span;
          },
        },
        contextManager: {
          with: (_ctx, fn) => fn(),
          active: () => ({}),
          getMetadata: () => 'traceparent=00-abc-123-01',
          fromMetadata: (ctx) => ctx,
        },
      };
      const qTrace = harness.queue('trace-q');
      const wTrace = new Worker(qTrace.name, null, harness.workerOptions({ telemetry }));
      extraCleanups.push(() => wTrace.close());
      const traceRes = await wTrace.trace(
        SpanKind.INTERNAL,
        'customOp',
        qTrace.name,
        async (span, meta) => {
          expect(span).toBeDefined();
          expect(meta).toBe('traceparent=00-abc-123-01');
          return 'traced-ok';
        }
      );
      expect(traceRes).toBe('traced-ok');
      expect(recordedSpans).toEqual([
        { name: `customOp ${qTrace.name}`, kind: SpanKind.INTERNAL, ended: true },
      ]);
      await wTrace.disconnect();

      // 5. Worker.getNextJob(token, { block: true }) ACTUALLY blocks on a default Worker (pollTimeout omitted = 0)
      const qBlock = harness.queue<{ msg: string }>('block-next-q');
      const wBlock = new Worker<{ msg: string }>(qBlock.name, null, harness.workerOptions());
      extraCleanups.push(() => wBlock.close());
      expect(await wBlock.getNextJob('tok-nonblock')).toBeUndefined();

      const blockStart = Date.now();
      const pendingPull = wBlock.getNextJob('tok-block', { block: true });
      await Bun.sleep(150);
      const pushedLater = await qBlock.add(
        'arrived',
        { msg: 'delayed-arrival' },
        { durable: true }
      );
      const pulled = await pendingPull;
      const blockElapsed = Date.now() - blockStart;

      expect(pulled).toBeDefined();
      expect(String(pulled!.id)).toBe(pushedLater.id);
      expect(pulled!.data).toEqual({ msg: 'delayed-arrival' });
      expect(blockElapsed).toBeGreaterThanOrEqual(120);
      await wBlock.disconnect();

      // 6. Validation errors on invalid v6 worker options
      expect(
        () => new Worker('invalid-q', null, harness!.workerOptions({ maxStartedAttempts: 0 }))
      ).toThrow();
      expect(
        () => new Worker('invalid-q', null, harness!.workerOptions({ maximumRateLimitDelay: 0 }))
      ).toThrow();
      expect(
        () => new Worker('invalid-q', null, harness!.workerOptions({ stalledInterval: -5 }))
      ).toThrow();
      expect(
        () =>
          new Worker('invalid-q', null, harness!.workerOptions({ metrics: { maxDataPoints: 0 } }))
      ).toThrow();
    }, 30_000);

    test('SandboxedWorker & SandboxedJob v6 parity (prefix, queueQualifiedName, returnValue, toFlowEntry, moveToDelayed opts, retry opts, useWorkerThreads)', async () => {
      harness = await startHarness('v6-sandboxed', mode);
      const dir = makeTempDir('bq-v6-sandbox-');
      const procPath = join(dir, 'v6-processor.ts');
      writeFileSync(
        procPath,
        `export default async function (job: any) {
  if (job.data.action === 'inspect') {
    const entry = job.toFlowEntry({ parentKey: 'custom:parent:1' });
    return {
      prefix: job.prefix,
      queueQualifiedName: job.queueQualifiedName,
      attemptsStarted: job.attemptsStarted,
      returnValue: job.returnValue,
      flowEntryPrefix: entry.prefix,
      flowEntryJobId: entry.jobId,
      flowEntryQueue: entry.queueName,
    };
  }
  if (job.data.action === 'delay-update') {
    await job.moveToDelayed(Date.now() + 60_000, job.token, {
      skipAttempt: true,
      fieldsToUpdate: {
        data: { action: 'after-delay', updated: true },
        progress: 77,
        deferredFailure: 'sandbox-deferred-later',
      },
    });
    return;
  }
  if (job.data.action === 'retry-self') {
    if (job.data.phase !== 'retried') {
      await job.moveToFailed(new Error('force-fail-before-retry'), job.token);
      await job.retry('failed', {
        resetAttemptsMade: true,
        resetAttemptsStarted: true,
        fieldsToUpdate: { data: { action: 'retry-self', phase: 'retried' } },
      });
      return;
    }
    return { retriedOk: true, attemptsStarted: job.attemptsStarted, phase: job.data.phase };
  }
  return { ok: true };
}
`
      );

      const baseName = `sb-${crypto.randomUUID().slice(0, 8)}`;
      const queue = new Queue<{ action: string; updated?: boolean; phase?: string }>(
        baseName,
        harness.queueOptions({ prefixKey: 'sbx:' })
      );
      extraCleanups.push(() => queue.close());

      const sbWorker = new SandboxedWorker(baseName, {
        processor: procPath,
        prefix: 'sbx:',
        concurrency: 1,
        useWorkerThreads: true,
        ...(mode === 'tcp'
          ? { embedded: false, connection: harness.queueOptions().connection }
          : { embedded: true }),
      });
      extraCleanups.push(() => sbWorker.stop());
      await sbWorker.start();

      // 1. Inspect SandboxedJob v6 fields & toFlowEntry()
      const inspectJob = await queue.add('inspect', { action: 'inspect' }, { durable: true });
      await waitForState(queue, inspectJob.id, 'completed', 15_000);
      const completedInspect = await queue.getJob(inspectJob.id);
      expect(completedInspect?.returnvalue).toMatchObject({
        prefix: 'sbx',
        queueQualifiedName: `sbx:${baseName}`,
        attemptsStarted: 1,
        flowEntryPrefix: 'sbx',
        flowEntryJobId: inspectJob.id,
        flowEntryQueue: `sbx:${baseName}`,
      });

      // 2. moveToDelayed with MoveToDelayedOpts.{fieldsToUpdate, skipAttempt} over IPC RPC
      const delayJob = await queue.add('delay', { action: 'delay-update' }, { durable: true });
      await waitForState(queue, delayJob.id, 'delayed', 15_000);
      const delayedState = await queue.getJob(delayJob.id);
      expect(delayedState?.attemptsMade).toBe(0);
      expect(delayedState?.data).toEqual({ action: 'after-delay', updated: true });
      expect(delayedState?.progress).toBe(77);
      expect(delayedState?.deferredFailure).toBe('sandbox-deferred-later');

      // 3. retry with RetryJobOpts.{fieldsToUpdate, resetAttempts*} over IPC RPC
      const retryJob = await queue.add(
        'retry-rpc',
        { action: 'retry-self', phase: 'initial' },
        { attempts: 1, durable: true }
      );
      await waitForState(queue, retryJob.id, 'completed', 15_000);
      const completedRetry = await queue.getJob(retryJob.id);
      expect(completedRetry?.returnvalue).toEqual({
        retriedOk: true,
        attemptsStarted: 1,
        phase: 'retried',
      });

      await sbWorker.stop();

      // 3. Worker(name, processorPath, { useWorkerThreads: false }) runs via process isolation
      const qProc = harness.queue<{ action: string }>('proc-iso-q');
      const procWorker = new Worker<{ action: string }>(
        qProc.name,
        procPath,
        harness.workerOptions({ useWorkerThreads: false })
      );
      extraCleanups.push(() => procWorker.close(true));
      const isoJob = await qProc.add('iso', { action: 'inspect' }, { durable: true });
      await waitForState(qProc, isoJob.id, 'completed', 15_000);
      const isoDone = await qProc.getJob(isoJob.id);
      expect(isoDone?.returnvalue).toMatchObject({
        prefix: 'bull',
        queueQualifiedName: `bull:${qProc.name}`,
      });
    }, 30_000);
  });
}

describe('TCP protocol validation security guards for v6 fields', () => {
  test('rejects prototype-pollution keys in fieldsToUpdate and invalid deferredFailure/dedup.reschedule', async () => {
    const dir = makeTempDir('bq-v6-sec-');
    const qm = new QueueManager({ dataPath: join(dir, 'sec.db') });
    const server: TcpServer = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: server.server.port,
      poolSize: 1,
    });
    extraCleanups.push(async () => {
      pool.close();
      server.stop();
      qm.shutdown();
    });

    const badDeferred = await pool.send({
      cmd: 'PUSH',
      queue: 'sec-q',
      data: { a: 1 },
      deferredFailure: 12345,
    });
    expect(badDeferred.ok).toBe(false);

    const badResched = await pool.send({
      cmd: 'PUSH',
      queue: 'sec-q',
      data: { a: 1 },
      uniqueKey: 'k1',
      dedup: { reschedule: 'yes' },
    });
    expect(badResched.ok).toBe(false);

    const okPush = await pool.send({ cmd: 'PUSH', queue: 'sec-q', data: { a: 1 } });
    expect(okPush.ok).toBe(true);
    const id = String(okPush.id);

    const protoObj = JSON.parse('{"__proto__":{"polluted":true}}');
    const badMove = await pool.send({
      cmd: 'MoveToDelayed',
      id,
      delay: 5_000,
      fieldsToUpdate: protoObj,
    });
    expect(badMove.ok).toBe(false);

    const badCtor = await pool.send({
      cmd: 'MoveToWait',
      id,
      fieldsToUpdate: { constructor: { bad: 1 } },
    });
    expect(badCtor.ok).toBe(false);

    const badNestedOpts = await pool.send({
      cmd: 'MoveToDelayed',
      id,
      delay: 5_000,
      fieldsToUpdate: { opts: JSON.parse('{"prototype":{"x":1}}') },
    });
    expect(badNestedOpts.ok).toBe(false);

    const badSkip = await pool.send({
      cmd: 'MoveToDelayed',
      id,
      delay: 5_000,
      skipAttempt: 'nope',
    });
    expect(badSkip.ok).toBe(false);
  });
});

describe('R1-C regressions (#9, #10, #11, #12, #23, #25, #31)', () => {
  test('#11 & #31: formatQueueQualifiedName, bare prefix/prefixKey, bull:, FlowProducer prefix, Job.fromJob, paginateFlowDependencies, optsFromJSON', async () => {
    // #11: formatQueueQualifiedName for bull: and bull
    expect(formatQueueQualifiedName('bull:', 'bull:orders')).toBe('bull:orders');
    expect(formatQueueQualifiedName('bull', 'bull:orders')).toBe('bull:orders');
    expect(formatQueueQualifiedName('myapp:', 'myapp:orders')).toBe('myapp:orders');

    // #31: optsFromJSON strips short alias even when full key is also present
    const bothOpts = Job.optsFromJSON({
      fpof: false,
      failParentOnFailure: true,
      idof: false,
      ignoreDependencyOnFailure: true,
      kl: 5,
      keepLogs: 25,
    });
    expect(bothOpts.failParentOnFailure).toBe(true);
    expect(bothOpts.ignoreDependencyOnFailure).toBe(true);
    expect(bothOpts.keepLogs).toBe(25);
    expect(Object.hasOwn(bothOpts, 'fpof')).toBe(false);
    expect(Object.hasOwn(bothOpts, 'idof')).toBe(false);
    expect(Object.hasOwn(bothOpts, 'kl')).toBe(false);

    // #31: paginateFlowDependencies normalizes NaN and returns nextCursor=0 when count===0
    const sampleDeps = {
      processed: { 'q:1': 'a', 'q:2': 'b', 'q:3': 'c' },
      unprocessed: ['q:4', 'q:5'],
      failed: { 'q:6': 'err1', 'q:7': 'err2' },
      ignored: { 'q:8': 'ign1', 'q:9': 'ign2' },
    };
    const zeroCount = paginateFlowDependencies(sampleDeps, {
      processed: { cursor: 1, count: 0 },
      unprocessed: { cursor: 1, count: 0 },
      failed: { cursor: 1, count: 0 },
      ignored: { cursor: 1, count: 0 },
    });
    expect(zeroCount.processed).toEqual({});
    expect(zeroCount.unprocessed).toEqual([]);
    expect(zeroCount.failed).toEqual({});
    expect(zeroCount.ignored).toEqual({});
    expect(zeroCount.nextProcessedCursor).toBe(0);
    expect(zeroCount.nextUnprocessedCursor).toBe(0);
    expect(zeroCount.nextFailedCursor).toBe(0);
    expect(zeroCount.nextIgnoredCursor).toBe(0);

    const nanPage = paginateFlowDependencies(sampleDeps, {
      processed: { cursor: Number.NaN, count: 2 },
      unprocessed: { cursor: Number.NaN, count: Number.NaN },
    });
    expect(Object.keys(nanPage.processed)).toHaveLength(2);
    expect(nanPage.nextProcessedCursor).toBe(2);
    expect(nanPage.unprocessed).toEqual([]);
    expect(nanPage.nextUnprocessedCursor).toBe(0);

    // #11: bare prefix ('myapp'), 'bull:', bare prefixKey ('bare'), FlowProducer, and Job.fromJob
    harness = await startHarness('v6-r1c-prefix', 'embedded');

    const barePrefixQ = new Queue<{ v: number }>(
      'orders',
      harness.queueOptions({ prefix: 'myapp' })
    );
    const bullColonQ = new Queue<{ v: number }>(
      'orders',
      harness.queueOptions({ prefix: 'bull:' })
    );
    const bareKeyQ = new Queue<{ v: number }>(
      'orders',
      harness.queueOptions({ prefixKey: 'bare' })
    );
    const defaultQ = harness.queue<{ v: number }>('orders');
    extraCleanups.push(
      () => barePrefixQ.close(),
      () => bullColonQ.close(),
      () => bareKeyQ.close()
    );

    const jBare = await barePrefixQ.add('work', { v: 1 }, { durable: true });
    expect(jBare.prefix).toBe('myapp');
    expect(jBare.queueQualifiedName).toBe('myapp:orders');
    expect(jBare.queueQualifiedName).toBe(barePrefixQ.qualifiedName);
    expect(jBare.toJSON().queueQualifiedName).toBe('myapp:orders');

    const jBullColon = await bullColonQ.add('work', { v: 2 }, { durable: true });
    expect(jBullColon.prefix).toBe('bull');
    expect(jBullColon.queueQualifiedName).toBe('bull:orders');
    expect(jBullColon.toJSON().queueQualifiedName).toBe('bull:orders');

    const jBareKey = await bareKeyQ.add('work', { v: 3 }, { durable: true });
    expect(jBareKey.prefix).toBe('bare');
    expect(jBareKey.queueQualifiedName).toBe('bare:orders');
    expect(jBareKey.queueQualifiedName).toBe(bareKeyQ.qualifiedName);

    // Job.fromJob binds targetQueue's prefix instead of letting source.prefix ('bull') clobber it
    const jDefault = await defaultQ.add('work', { v: 4 }, { durable: true });
    const clonedToPrefixed = Job.fromJob(barePrefixQ, jDefault);
    expect(clonedToPrefixed.prefix).toBe('myapp');
    expect(clonedToPrefixed.queueQualifiedName).toBe('myapp:orders');
    const clonedToDefault = Job.fromJob(defaultQ, jBare);
    expect(clonedToDefault.prefix).toBe('bull');
    expect(clonedToDefault.queueQualifiedName).toBe(`bull:${defaultQ.name}`);

    // FlowProducer propagates prefix / prefixKey on add() and getFlow()
    const fpBare = new FlowProducer({ embedded: true, prefix: 'myapp' });
    const fpColon = new FlowProducer({ embedded: true, prefixKey: 'acme:' });
    extraCleanups.push(
      () => fpBare.close(),
      () => fpColon.close()
    );
    const bareFlow = await fpBare.add({
      name: 'parent',
      queueName: 'orders',
      data: { v: 1 },
      opts: { durable: true },
      children: [{ name: 'child', queueName: 'items', data: { v: 2 }, opts: { durable: true } }],
    });
    expect(bareFlow.job.prefix).toBe('myapp');
    expect(bareFlow.job.queueQualifiedName).toBe('myapp:orders');
    expect(bareFlow.job.toJSON().queueQualifiedName).toBe('myapp:orders');
    expect(bareFlow.children![0]!.job.prefix).toBe('myapp');
    expect(bareFlow.children![0]!.job.queueQualifiedName).toBe('myapp:items');

    const fetchedBareFlow = await fpBare.getFlow({ id: bareFlow.job.id, queueName: 'orders' });
    expect(fetchedBareFlow?.job.prefix).toBe('myapp');
    expect(fetchedBareFlow?.job.queueQualifiedName).toBe('myapp:orders');
    expect(fetchedBareFlow?.children?.[0]?.job.prefix).toBe('myapp');
    expect(fetchedBareFlow?.children?.[0]?.job.queueQualifiedName).toBe('myapp:items');

    const colonFlow = await fpColon.add({
      name: 'parent',
      queueName: 'orders',
      data: { v: 1 },
      opts: { durable: true },
    });
    expect(colonFlow.job.prefix).toBe('acme');
    expect(colonFlow.job.queueQualifiedName).toBe('acme:orders');
  });

  test('#9 & #12 & #25: file-path Worker reconstructs UnrecoverableError/control-flow/name/stack, SandboxedJob.toFlowEntry serializes numeric progress, and fork/thread options are validated and forwarded', async () => {
    harness = await startHarness('v6-r1c-sandbox', 'embedded');
    const dir = makeTempDir('bq-r1c-sbx-');
    const errorsModulePath = join(process.cwd(), 'src/client/errors.ts');
    const procPath = join(dir, 'r1c-proc.ts');
    writeFileSync(
      procPath,
      `import {
  DelayedError,
  RateLimitError,
  UnrecoverableError,
  WaitingChildrenError,
  WaitingError,
} from ${JSON.stringify(errorsModulePath)};

class CustomDomainError extends Error {
  constructor(msg: string) {
    super(msg);
    this.name = 'CustomDomainError';
  }
}

export default async function (job: any) {
  const mode = job.data.mode;
  if (mode === 'unrecoverable') throw new UnrecoverableError('fatal-no-retry');
  if (mode === 'explicit-fail-unrec') {
    job.fail(new UnrecoverableError('explicit-unrec'));
    return;
  }
  if (mode === 'delayed') throw new DelayedError('delay-me');
  if (mode === 'waiting') {
    if (job.data.retryOnce !== true) {
      await job.updateData({ ...job.data, retryOnce: true });
      throw new WaitingError('back-to-wait');
    }
    return { recoveredFrom: 'waiting', attemptsMade: job.attemptsMade };
  }
  if (mode === 'rate-limit') {
    if (job.data.retryOnce !== true) {
      await job.updateData({ ...job.data, retryOnce: true });
      throw new RateLimitError('rate-limited');
    }
    return { recoveredFrom: 'rate-limit', attemptsMade: job.attemptsMade };
  }
  if (mode === 'waiting-children') throw new WaitingChildrenError('wait-kids');
  if (mode === 'custom-error') throw new CustomDomainError('bad-domain-input');
  if (mode === 'flow-entry-progress') {
    const initial = job.toFlowEntry();
    job.progress(42);
    const afterSync = job.toFlowEntry();
    await job.updateProgress(85);
    const afterRpc = job.toFlowEntry();
    job.progress({ pct: 99 });
    const afterObj = job.toFlowEntry();
    return {
      initial: initial.jobData.progress,
      afterSync: afterSync.jobData.progress,
      afterRpc: afterRpc.jobData.progress,
      afterObj: afterObj.jobData.progress,
    };
  }
  if (mode === 'env-probe') {
    return {
      forkProbe: process.env.BQ_R1C_FORK_PROBE ?? null,
      threadProbe: process.env.BQ_R1C_THREAD_PROBE ?? null,
      hasInspectArg: process.execArgv.some((a) => a.startsWith('--inspect') || a.startsWith('--debug')),
      typedResult: new Map([['ok', 1]]),
    };
  }
  return { ok: true };
}
`
    );

    // #25 validation on SandboxedWorker
    expect(
      () =>
        new SandboxedWorker('bad-opts-q', {
          processor: procPath,
          embedded: true,
          workerForkOptions: 'bad' as never,
        })
    ).toThrow(TypeError);
    expect(
      () =>
        new SandboxedWorker('bad-opts-q', {
          processor: procPath,
          embedded: true,
          workerThreadsOptions: ['bad'] as never,
        })
    ).toThrow(TypeError);

    // #9: File-path Worker error & control-flow preservation
    const qErr = harness.queue<{ mode: string }>('r1c-err-q');
    const failedEvents: Array<{ id: string; err: Error }> = [];
    const wFile = new Worker<{ mode: string }>(
      qErr.name,
      procPath,
      harness.workerOptions({
        concurrency: 1,
        workerThreadsOptions: {
          env: { ...process.env, BQ_R1C_THREAD_PROBE: 'thread-env-ok' },
        },
      })
    );
    wFile.on('failed', (job, err) => {
      failedEvents.push({ id: job.id, err });
    });
    extraCleanups.push(() => wFile.close(true));

    // UnrecoverableError skips remaining retries (attempts: 5 -> fails on attempt 1)
    const jUnrec = await qErr.add(
      'unrec',
      { mode: 'unrecoverable' },
      { attempts: 5, backoff: 0, durable: true }
    );
    await waitForState(qErr, jUnrec.id, 'failed', 10_000);
    const failedUnrec = failedEvents.find((e) => e.id === jUnrec.id);
    expect(failedUnrec?.err).toBeInstanceOf(UnrecoverableError);
    expect(failedUnrec?.err.name).toBe('UnrecoverableError');
    expect(failedUnrec?.err.stack).toContain('r1c-proc.ts');
    expect((await qErr.getJob(jUnrec.id))?.attemptsMade).toBe(1);

    // Explicit job.fail(UnrecoverableError) also skips retries
    const jFailUnrec = await qErr.add(
      'fail-unrec',
      { mode: 'explicit-fail-unrec' },
      { attempts: 4, backoff: 0, durable: true }
    );
    await waitForState(qErr, jFailUnrec.id, 'failed', 10_000);
    expect((await qErr.getJob(jFailUnrec.id))?.attemptsMade).toBe(1);
    expect(failedEvents.find((e) => e.id === jFailUnrec.id)?.err).toBeInstanceOf(
      UnrecoverableError
    );

    // Custom error preserves name & processor stack
    const jCustom = await qErr.add(
      'custom',
      { mode: 'custom-error' },
      { attempts: 1, durable: true }
    );
    await waitForState(qErr, jCustom.id, 'failed', 10_000);
    const failedCustom = failedEvents.find((e) => e.id === jCustom.id);
    expect(failedCustom?.err.name).toBe('CustomDomainError');
    expect(failedCustom?.err.message).toBe('bad-domain-input');
    expect(failedCustom?.err.stack).toContain('r1c-proc.ts');

    // DelayedError moves to delayed without emitting failed
    const jDelayed = await qErr.add(
      'delayed',
      { mode: 'delayed' },
      { attempts: 1, backoff: 60_000, durable: true }
    );
    await waitForState(qErr, jDelayed.id, 'delayed', 10_000);
    expect(failedEvents.some((e) => e.id === jDelayed.id)).toBe(false);

    // WaitingError & RateLimitError move back to waiting without counting as failed attempts
    const jWaiting = await qErr.add(
      'waiting-cf',
      { mode: 'waiting' },
      { attempts: 1, durable: true }
    );
    await waitForState(qErr, jWaiting.id, 'completed', 10_000);
    expect(failedEvents.some((e) => e.id === jWaiting.id)).toBe(false);
    expect((await qErr.getJob(jWaiting.id))?.returnvalue).toEqual({
      recoveredFrom: 'waiting',
      attemptsMade: 0,
    });

    const jRateLim = await qErr.add(
      'rl-cf',
      { mode: 'rate-limit' },
      { attempts: 1, durable: true }
    );
    await waitForState(qErr, jRateLim.id, 'completed', 10_000);
    expect(failedEvents.some((e) => e.id === jRateLim.id)).toBe(false);
    expect((await qErr.getJob(jRateLim.id))?.returnvalue).toEqual({
      recoveredFrom: 'rate-limit',
      attemptsMade: 0,
    });

    // WaitingChildrenError moves to waiting-children without emitting failed
    const jWaitKids = await qErr.add(
      'wait-kids',
      { mode: 'waiting-children' },
      { attempts: 1, durable: true }
    );
    await waitForState(qErr, jWaitKids.id, 'waiting-children', 10_000);
    expect(failedEvents.some((e) => e.id === jWaitKids.id)).toBe(false);

    // #12: SandboxedJob.toFlowEntry() serializes progress value (not method source!)
    const jProg = await qErr.add('prog', { mode: 'flow-entry-progress' }, { durable: true });
    await waitForState(qErr, jProg.id, 'completed', 10_000);
    expect((await qErr.getJob(jProg.id))?.returnvalue).toEqual({
      initial: '0',
      afterSync: '42',
      afterRpc: '85',
      afterObj: '{"pct":99}',
    });

    // #25: workerThreadsOptions forwarded into file-path Worker
    const jThreadEnv = await qErr.add('thread-env', { mode: 'env-probe' }, { durable: true });
    await waitForState(qErr, jThreadEnv.id, 'completed', 10_000);
    expect((await qErr.getJob(jThreadEnv.id))?.returnvalue).toMatchObject({
      threadProbe: 'thread-env-ok',
    });
    await wFile.close(true);

    // #25: workerForkOptions forwarded into child process, stripping --inspect/--debug-port and preserving serialization: 'advanced'
    const qFork = harness.queue<{ mode: string }>('r1c-fork-q');
    const wFork = new Worker<{ mode: string }>(
      qFork.name,
      procPath,
      harness.workerOptions({
        concurrency: 1,
        useWorkerThreads: false,
        workerForkOptions: {
          env: { ...process.env, BQ_R1C_FORK_PROBE: 'fork-env-ok' },
          execArgv: ['--inspect=9229', '--debug-port', '9230'],
          serialization: 'json',
        },
      })
    );
    extraCleanups.push(() => wFork.close(true));
    const jFork = await qFork.add('fork-env', { mode: 'env-probe' }, { durable: true });
    await waitForState(qFork, jFork.id, 'completed', 15_000);
    const forkVal = (await qFork.getJob(jFork.id))?.returnvalue as {
      forkProbe: string | null;
      hasInspectArg: boolean;
      typedResult: unknown;
    };
    expect(forkVal.forkProbe).toBe('fork-env-ok');
    expect(forkVal.hasInspectArg).toBe(false);
    expect(forkVal.typedResult).toBeInstanceOf(Map);
  }, 30_000);

  for (const mode of MODES) {
    test(`#10: cross-queue job.getDependencies() & getDependenciesCount() resolve real child queue and failedReason [${mode}]`, async () => {
      harness = await startHarness(`v6-r1c-xdeps-${mode}`, mode);
      const parentQ = harness.queue<{ role: string }>('xdeps-parent');
      const childFailedQ = harness.queue<{ role: string }>('xdeps-child-fail');
      const childIgnoredQ = harness.queue<{ role: string }>('xdeps-child-ign');
      const childOkQ = harness.queue<{ role: string }>('xdeps-child-ok');
      const flow = harness.flow();

      const tree = await flow.add({
        name: 'parent',
        queueName: parentQ.name,
        data: { role: 'parent' },
        opts: { durable: true },
        children: [
          {
            name: 'c-fail',
            queueName: childFailedQ.name,
            data: { role: 'fail' },
            opts: { attempts: 1, continueParentOnFailure: true, durable: true },
          },
          {
            name: 'c-ign',
            queueName: childIgnoredQ.name,
            data: { role: 'ign' },
            opts: { attempts: 1, ignoreDependencyOnFailure: true, durable: true },
          },
          {
            name: 'c-ok',
            queueName: childOkQ.name,
            data: { role: 'ok' },
            opts: { durable: true },
          },
        ],
      });
      const failId = tree.children![0]!.job.id;
      const ignId = tree.children![1]!.job.id;
      const okId = tree.children![2]!.job.id;

      const wFail = harness.worker(childFailedQ.name, async () => {
        throw new Error('child-fail-specific-reason');
      });
      const wIgn = harness.worker(childIgnoredQ.name, async () => {
        throw new Error('child-ign-specific-reason');
      });
      const wOk = harness.worker(childOkQ.name, async () => ({ answer: 42 }));

      // Wait for all 3 children to settle before running parent so all keys are deterministic
      await waitForState(childFailedQ, failId, 'failed', 10_000);
      await waitForState(childIgnoredQ, ignId, 'failed', 10_000);
      await waitForState(childOkQ, okId, 'completed', 10_000);

      const observed: {
        deps: Awaited<ReturnType<Job['getDependencies']>> | null;
        counts: Awaited<ReturnType<Job['getDependenciesCount']>> | null;
      } = { deps: null, counts: null };
      const wParent = harness.worker(parentQ.name, async (job) => {
        observed.deps = await job.getDependencies({
          failed: { cursor: 0, count: 10 },
          ignored: { cursor: 0, count: 10 },
        });
        observed.counts = await job.getDependenciesCount({
          failed: { count: 10 },
          ignored: { count: 10 },
        });
        return 'done';
      });
      await waitForState(parentQ, tree.job.id, 'completed', 10_000);
      await Promise.all([wFail.close(), wIgn.close(), wOk.close(), wParent.close()]);

      const failKey = `${childFailedQ.name}:${failId}`;
      const ignKey = `${childIgnoredQ.name}:${ignId}`;
      const okKey = `${childOkQ.name}:${okId}`;

      expect(observed.deps).not.toBeNull();
      expect(Object.keys(observed.deps!.processed).sort()).toEqual([failKey, ignKey, okKey].sort());
      expect(observed.deps!.processed[okKey]).toEqual({ answer: 42 });
      expect(observed.deps!.failed).toEqual({ [failKey]: 'child-fail-specific-reason' });
      expect(observed.deps!.ignored).toEqual({ [ignKey]: 'child-ign-specific-reason' });
      expect(observed.counts).toEqual({ processed: 3, unprocessed: 0, failed: 1, ignored: 1 });
    }, 30_000);

    test(`#23: Worker.getNextJob({ block: true }) unblocks immediately on Worker.close(true) without rejecting [${mode}]`, async () => {
      harness = await startHarness(`v6-r1c-manual-close-${mode}`, mode);
      const q = harness.queue('manual-close-q');
      const w = new Worker(q.name, null, harness.workerOptions());
      extraCleanups.push(() => w.close(true));

      const pullPromise = w.getNextJob('tok-close', { block: true });
      await Bun.sleep(60);

      const closeStart = Date.now();
      await w.close(true);
      const closeElapsed = Date.now() - closeStart;

      expect(await pullPromise).toBeUndefined();
      expect(closeElapsed).toBeLessThan(1_500);
    }, 15_000);
  }

  test('#10 (custom manager SandboxedWorker): eventJob.getDependencies resolves cross-queue child keys and failed/ignored maps accurately', async () => {
    const dir = makeTempDir('bq-r1c-custom-mgr-');
    const procPath = join(dir, 'hold-proc.ts');
    writeFileSync(
      procPath,
      'export default async function () { await Bun.sleep(100); return "ok"; }\n'
    );
    const customManager = new QueueManager({ dataPath: join(dir, 'custom.db') });
    extraCleanups.push(() => customManager.shutdown());

    const parentId = `cm-p-${crypto.randomUUID()}`;
    const childFailId = `cm-cf-${crypto.randomUUID()}`;
    const childIgnId = `cm-ci-${crypto.randomUUID()}`;
    await customManager.pushFlow({
      jobs: [
        {
          id: childFailId as never,
          queue: 'cm-child-fail',
          input: {
            name: 'cf',
            data: { __parentId: parentId, __parentQueue: 'cm-parent' },
            maxAttempts: 1,
            parentId: parentId as never,
            continueParentOnFailure: true,
          },
        },
        {
          id: childIgnId as never,
          queue: 'cm-child-ign',
          input: {
            name: 'ci',
            data: { __parentId: parentId, __parentQueue: 'cm-parent' },
            maxAttempts: 1,
            parentId: parentId as never,
            ignoreDependencyOnFailure: true,
          },
        },
        {
          id: parentId as never,
          queue: 'cm-parent',
          input: {
            name: 'p',
            data: { __childrenIds: [childFailId, childIgnId] },
            dependsOn: [childFailId as never, childIgnId as never],
            childrenIds: [childFailId as never, childIgnId as never],
          },
        },
      ],
    });
    const pulledFail = await customManager.pull('cm-child-fail');
    await customManager.fail(pulledFail!.id, 'custom-mgr-fail-reason');
    const pulledIgn = await customManager.pull('cm-child-ign');
    await customManager.fail(pulledIgn!.id, 'custom-mgr-ign-reason');

    const observedEvent: {
      deps: Awaited<ReturnType<Job['getDependencies']>> | null;
      counts: Awaited<ReturnType<Job['getDependenciesCount']>> | null;
    } = { deps: null, counts: null };
    const sb = new SandboxedWorker('cm-parent', {
      processor: procPath,
      manager: customManager,
      embedded: true,
      concurrency: 1,
    });
    sb.on('active', async (job) => {
      observedEvent.deps = await job.getDependencies({
        failed: { cursor: 0, count: 10 },
        ignored: { cursor: 0, count: 10 },
      });
      observedEvent.counts = await job.getDependenciesCount({
        failed: { count: 10 },
        ignored: { count: 10 },
      });
    });
    extraCleanups.push(() => sb.stop());
    await sb.start();

    await waitUntil(
      () => observedEvent.deps !== null && observedEvent.counts !== null,
      'custom manager event deps'
    );
    expect(observedEvent.deps!.failed).toEqual({
      [`cm-child-fail:${childFailId}`]: 'custom-mgr-fail-reason',
    });
    expect(observedEvent.deps!.ignored).toEqual({
      [`cm-child-ign:${childIgnId}`]: 'custom-mgr-ign-reason',
    });
    expect(observedEvent.counts).toEqual({ processed: 2, unprocessed: 0, failed: 1, ignored: 1 });
  }, 15_000);
});
