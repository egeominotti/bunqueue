/**
 * SandboxedWorker Production-Grade Phase 2 API parity regressions (embedded + TCP):
 * - Bidirectional IPC RPC (full BullMQ Job properties + async methods + stream receipt + flow children)
 * - Cooperative { signal: AbortSignal } cancellation (cancelJob, cancelAllJobs, isJobCancelled, cancelled)
 * - Observable processor return values (completion + abort unsubscribe cleanup)
 * - Typed control-flow error routing across IPC (DelayedError, RateLimitError, WaitingError, WaitingChildrenError)
 * - Broker worker registration (RegisterWorker / UnregisterWorker / Heartbeat)
 * - Pause/resume/isPaused/isClosed/closing/getHealth/drained/stalled/off(), dynamic concurrency scaling
 * - Client limiter / rateLimit / isRateLimited, group options, prefixKey
 * - NoFalseLockRenewalFailedDuringSettling (stale heartbeat during in-flight ACK never emits false lockRenewalFailed)
 */

import { afterEach, describe, expect, spyOn, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { FlowProducer, Queue, SandboxedWorker } from '../src/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import {
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
  type CoreE2eHarness,
} from './docs-guide-support';

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-sw-p2-${prefix}-`));
  tempDirs.push(dir);
  return dir;
}

function writeProcessor(dir: string, filename: string, source: string): string {
  const filePath = join(dir, filename);
  writeFileSync(filePath, source, 'utf8');
  return filePath;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`SandboxedWorker Phase 2 [${mode}]`, () => {
    let harness: CoreE2eHarness | null = null;
    let worker: SandboxedWorker | undefined;

    afterEach(async () => {
      try {
        await worker?.stop(true);
      } finally {
        worker = undefined;
        await closeHarness(harness);
        harness = null;
      }
    });

    test('bidirectional IPC Job RPC exposes full BullMQ properties, async methods, stream receipt, and Observable return', async () => {
      harness = await startHarness('p2-ipc-rpc', mode);
      const dir = makeTempDir(`rpc-${mode}`);
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `export default (job: any) => {
          if (job.data.mode === 'observable') {
            return {
              subscribe(observer: any) {
                const t = setTimeout(() => {
                  observer.next({ step: 1 });
                  observer.next({ step: 2, final: true });
                  observer.complete();
                }, 15);
                return () => clearTimeout(t);
              },
            };
          }
          return (async () => {
            const stateBefore = await job.getState();
            const activeFlag = await job.isActive();
            await job.updateProgress(65);
            await job.log('rpc-log-line');
            const receipt = await job.stream({ tok: 'hi' }, { event: 'delta' });
            await job.updateData({ ...job.data, updated: true });
            const extended = await job.extendLock(job.token, 15_000);
            return {
              queueName: job.queueName,
              hasToken: typeof job.token === 'string' && job.token.length > 0,
              priority: job.priority,
              processedBy: job.processedBy,
              stateBefore,
              activeFlag,
              receiptSeq: receipt.seq,
              receiptEvent: receipt.event,
              localDataUpdated: job.data.updated === true,
              extended,
            };
          })();
        };`
      );
      const queue = harness.queue<{ mode?: string; v?: number; updated?: boolean }>('p2-rpc');
      const results = new Map<string, unknown>();
      const progressEvents: unknown[] = [];

      worker = new SandboxedWorker(queue.name, {
        name: 'sandbox-rpc-worker',
        processor: proc,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('completed', (j, res) => results.set(j.id, res));
      worker.on('progress', (_j, p) => progressEvents.push(p));
      await worker.start();

      const j1 = await queue.add('rpc', { v: 1 }, { priority: 7 });
      await waitForState(queue, j1.id, 'completed', 10_000);
      await waitUntil(() => results.has(j1.id), 'j1 completed event', 5_000);
      const r1 = results.get(j1.id) as Record<string, unknown>;
      expect(r1.queueName).toBe(queue.name);
      expect(r1.hasToken).toBe(true);
      expect(r1.priority).toBe(7);
      expect(r1.processedBy).toBe('sandbox-rpc-worker');
      expect(r1.stateBefore).toBe('active');
      expect(r1.activeFlag).toBe(true);
      expect(r1.receiptSeq).toBe(1);
      expect(r1.receiptEvent).toBe('delta');
      expect(r1.localDataUpdated).toBe(true);
      expect(r1.extended).toBe(15_000);
      expect(progressEvents).toEqual([65]);

      const stored = await queue.getJob(j1.id);
      expect((stored?.data as { updated?: boolean })?.updated).toBe(true);

      // Observable return resolves last emitted value
      const jObs = await queue.add('obs', { mode: 'observable' });
      await waitForState(queue, jObs.id, 'completed', 10_000);
      await waitUntil(() => results.has(jObs.id), 'jObs completed event', 5_000);
      expect(results.get(jObs.id)).toEqual({ step: 2, final: true });
    }, 30_000);

    test('cooperative AbortSignal cancellation (cancelJob / cancelAllJobs / isJobCancelled / Observable unsubscribe)', async () => {
      harness = await startHarness('p2-cancel', mode);
      const dir = makeTempDir(`cancel-${mode}`);
      const unsubFile = join(dir, 'unsub.txt');
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `import { appendFileSync } from 'node:fs';
        export default (job: any, ctx: { signal: AbortSignal }) => {
          if (job.data.mode === 'obs') {
            return {
              subscribe(_obs: any) {
                return () => appendFileSync(${JSON.stringify(unsubFile)}, 'unsub');
              },
            };
          }
          return new Promise((resolve, reject) => {
            ctx.signal.addEventListener('abort', () => {
              reject(new Error('aborted:' + String(ctx.signal.reason)));
            }, { once: true });
            setTimeout(() => resolve('too-late'), 10_000);
          });
        };`
      );
      const queue = harness.queue<{ mode?: string }>('p2-cancel');
      const cancelledEvents: Array<{ jobId: string; reason: string }> = [];
      const failedReasons: string[] = [];

      worker = new SandboxedWorker(queue.name, {
        processor: proc,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('cancelled', (ev) => cancelledEvents.push(ev));
      worker.on('failed', (_j, err) => failedReasons.push(err.message));
      await worker.start();

      // 1. Promise processor cancelled via cancelJob
      let activeId = '';
      worker.once('active', (j) => {
        activeId = j.id;
      });
      const j1 = await queue.add('c1', {}, { attempts: 1 });
      await waitUntil(() => activeId === j1.id, 'j1 active', 5_000);
      expect(worker.cancelJob(j1.id, 'user-stop')).toBe(true);
      expect(worker.isJobCancelled(j1.id)).toBe(true);
      await waitForState(queue, j1.id, 'failed', 10_000);
      await waitUntil(() => failedReasons.length > 0, 'j1 failed event', 5_000);
      expect(cancelledEvents).toEqual([{ jobId: j1.id, reason: 'user-stop' }]);
      expect(failedReasons[0]).toContain('aborted:user-stop');
      await waitUntil(() => !worker!.isJobCancelled(j1.id), 'cancelled flag cleared', 5_000);

      // 2. Observable processor unsubscribes cleanly on cancelAllJobs
      let obsActive = false;
      worker.once('active', () => {
        obsActive = true;
      });
      const j2 = await queue.add('c2', { mode: 'obs' }, { attempts: 1 });
      await waitUntil(() => obsActive, 'j2 active', 5_000);
      worker.cancelAllJobs('bulk-stop');
      await waitForState(queue, j2.id, 'failed', 10_000);
      expect(await Bun.file(unsubFile).text()).toBe('unsub');
    }, 30_000);

    test('routes DelayedError, RateLimitError, WaitingError, and WaitingChildrenError across IPC without calling FAIL', async () => {
      harness = await startHarness('p2-control-flow', mode);
      const dir = makeTempDir(`cf-${mode}`);
      const countFile = join(dir, 'cf-counts.txt');
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `import { appendFileSync, readFileSync, existsSync } from 'node:fs';
        function bump(tag: string): number {
          const line = tag + '\\n';
          appendFileSync(${JSON.stringify(countFile)}, line);
          const content = existsSync(${JSON.stringify(countFile)}) ? readFileSync(${JSON.stringify(countFile)}, 'utf8') : '';
          return content.split('\\n').filter((l) => l === tag).length;
        }
        export default async (job: any) => {
          if (job.data.kind === 'delayed') {
            if (bump('delayed') === 1) {
              await job.moveToDelayed(Date.now() + 120, job.token);
              const err = new Error('delayed');
              err.name = 'DelayedError';
              throw err;
            }
            return 'delayed-ok';
          }
          if (job.data.kind === 'rateLimit') {
            if (bump('rateLimit') === 1) {
              const err = new Error('rate-limited');
              err.name = 'RateLimitError';
              throw err;
            }
            return 'ratelimit-ok';
          }
          if (job.data.kind === 'waiting') {
            if (bump('waiting') === 1) {
              const err = new Error('wait-again');
              err.name = 'WaitingError';
              throw err;
            }
            return 'waiting-ok';
          }
          if (job.data.kind === 'waitingChildren') {
            const err = new Error('wait-children');
            err.name = 'WaitingChildrenError';
            throw err;
          }
          return 'ok';
        };`
      );
      const queue = harness.queue<{ kind: string }>('p2-cf');
      const failedIds: string[] = [];

      worker = new SandboxedWorker(queue.name, {
        processor: proc,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('failed', (j) => failedIds.push(j.id));
      await worker.start();

      // attempts: 1 proves control-flow errors do NOT burn attempts or call FAIL!
      const jDelay = await queue.add('d', { kind: 'delayed' }, { attempts: 1 });
      await waitForState(queue, jDelay.id, 'completed', 10_000);

      const jRate = await queue.add('r', { kind: 'rateLimit' }, { attempts: 1 });
      await waitForState(queue, jRate.id, 'completed', 10_000);

      const jWait = await queue.add('w', { kind: 'waiting' }, { attempts: 1 });
      await waitForState(queue, jWait.id, 'completed', 10_000);

      const jWC = await queue.add('wc', { kind: 'waitingChildren' }, { attempts: 1 });
      await waitForState(queue, jWC.id, 'waiting-children', 10_000);

      expect(failedIds).toEqual([]);
    }, 30_000);

    test('supports pause/resume, drained, dynamic concurrency scaling, limiter, prefixKey, and off()', async () => {
      harness = await startHarness('p2-controls', mode);
      const dir = makeTempDir(`ctrl-${mode}`);
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `export default async (job: any) => {
          await Bun.sleep(job.data.ms ?? 15);
          return { n: job.data.n };
        };`
      );
      const baseQueueName = `p2-ctrl-${mode}-${Date.now()}`;
      const prefixedQueue = new Queue<{ n: number; ms?: number }>(baseQueueName, {
        prefixKey: 't1:',
        ...(harness.mode === 'tcp'
          ? { embedded: false, connection: harness.connection(), autoBatch: { enabled: false } }
          : { embedded: true }),
      });
      const events: string[] = [];
      let completedCount = 0;

      worker = new SandboxedWorker(baseQueueName, {
        prefixKey: 't1:',
        processor: proc,
        concurrency: 1,
        limiter: { max: 2, duration: 200 },
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      const onCompleted = () => completedCount++;
      worker.on('paused', () => events.push('paused'));
      worker.on('resumed', () => events.push('resumed'));
      worker.on('drained', () => events.push('drained'));
      worker.on('completed', onCompleted);
      try {
        await worker.start();

        // Dynamic concurrency scale up 1 -> 3 and back down 3 -> 1
        expect(worker.concurrency).toBe(1);
        worker.concurrency = 3;
        expect(worker.concurrency).toBe(3);
        await waitUntil(() => worker!.getStats().total === 3, 'scaled up to 3 threads', 5_000);
        worker.concurrency = 1;
        await waitUntil(() => worker!.getStats().total === 1, 'scaled down to 1 thread', 5_000);

        // Pause holds waiting jobs until resume
        worker.pause();
        expect(worker.isPaused()).toBe(true);
        const j1 = await prefixedQueue.add('j1', { n: 1 });
        await Bun.sleep(100);
        expect(await prefixedQueue.getJobState(j1.id)).toBe('waiting');
        worker.resume();
        expect(worker.isPaused()).toBe(false);
        await waitForState(prefixedQueue, j1.id, 'completed', 10_000);
        await waitUntil(() => events.includes('drained'), 'drained event', 5_000);
        expect(events).toContain('paused');
        expect(events).toContain('resumed');
        expect(completedCount).toBe(1);

        // off() unsubscribes listener cleanly
        worker.off('completed', onCompleted);
        const j2 = await prefixedQueue.add('j2', { n: 2 });
        await waitForState(prefixedQueue, j2.id, 'completed', 10_000);
        expect(completedCount).toBe(1);

        // rateLimit info is populated and closing/isClosed/getHealth transition cleanly
        expect(worker.getRateLimiterInfo()?.max).toBe(2);
        if (mode === 'tcp') expect(worker.getHealth()).not.toBeNull();
        const stopPromise = worker.stop();
        expect(worker.closing).not.toBeNull();
        await stopPromise;
        expect(worker.isClosed()).toBe(true);
        expect(worker.getHealth()).toBeNull();
      } finally {
        await prefixedQueue.close();
      }
    }, 30_000);

    test('handles unawaited RPCs, bare DelayedError, active-listener cancel, manual transitions, and scale-down-then-up', async () => {
      harness = await startHarness('p2-skeptic-r1', mode);
      const dir = makeTempDir(`r1-${mode}`);
      const countFile = join(dir, 'bare-delay.txt');
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `import { appendFileSync, readFileSync, existsSync } from 'node:fs';
        function bump(tag: string): number {
          appendFileSync(${JSON.stringify(countFile)}, tag + '\\n');
          const content = existsSync(${JSON.stringify(countFile)}) ? readFileSync(${JSON.stringify(countFile)}, 'utf8') : '';
          return content.split('\\n').filter((l) => l === tag).length;
        }
        export default async (job: any, ctx: { signal: AbortSignal }) => {
          if (job.data.kind === 'fire-and-forget') {
            // Unawaited RPCs must never trigger unhandled rejection / thread crash on exit.
            void job.updateProgress(40);
            void job.stream({ chunk: 1 });
            return 'ff-ok';
          }
          if (job.data.kind === 'bare-delayed') {
            if (bump('bare') === 1) {
              const err = new Error('bare delay');
              err.name = 'DelayedError';
              throw err;
            }
            return 'bare-delayed-ok';
          }
          if (job.data.kind === 'early-abort') {
            if (ctx.signal.aborted) return 'aborted-before-body:' + String(ctx.signal.reason);
            return await new Promise((resolve) => {
              ctx.signal.addEventListener('abort', () => resolve('aborted-in-body:' + String(ctx.signal.reason)), { once: true });
              setTimeout(() => resolve('missed-abort'), 120);
            });
          }
          if (job.data.kind === 'manual-complete') {
            await job.updateData({ ...job.data, mutated: true });
            await job.moveToCompleted({ manual: true }, job.token);
            return 'ignored-return';
          }
          if (job.data.kind === 'manual-fail') {
            await job.moveToFailed(new Error('manual-boom'), job.token);
            return 'ignored-return';
          }
          if (job.data.kind === 'discard-job') {
            job.discard();
            return 'after-discard';
          }
          if (job.data.kind === 'slow') {
            await Bun.sleep(150);
            return 'slow-ok';
          }
          return 'ok';
        };`
      );
      const queue = harness.queue<{ kind: string; mutated?: boolean }>('p2-r1');
      const errors: Error[] = [];
      const completed = new Map<string, { data: unknown; result: unknown }>();
      const failed = new Map<string, Error>();

      worker = new SandboxedWorker(queue.name, {
        processor: proc,
        concurrency: 2,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('error', (err) => errors.push(err));
      worker.on('completed', (j, res) => completed.set(j.id, { data: j.data, result: res }));
      worker.on('failed', (j, err) => failed.set(j.id, err));
      await worker.start();

      // 1. Fire-and-forget unawaited RPCs must not crash/restart the worker thread
      const jFF = await queue.add('ff', { kind: 'fire-and-forget' });
      await waitForState(queue, jFF.id, 'completed', 10_000);
      await waitUntil(() => completed.has(jFF.id), 'jFF completed event', 5_000);
      expect(completed.get(jFF.id)?.result).toBe('ff-ok');
      expect(worker.getStats().restarts).toBe(0);

      // 2. Bare throw DelayedError without prior moveToDelayed moves to delayed and later completes
      const jBare = await queue.add(
        'bare-d',
        { kind: 'bare-delayed' },
        { attempts: 1, backoff: 80 }
      );
      await waitForState(queue, jBare.id, 'completed', 10_000);
      await waitUntil(() => completed.has(jBare.id), 'jBare completed event', 5_000);
      expect(completed.get(jBare.id)?.result).toBe('bare-delayed-ok');
      expect(failed.has(jBare.id)).toBe(false);

      // 3. Synchronous cancelJob inside 'active' listener aborts attempt 1, and attempt 2
      //    succeeds cleanly on the same thread (proving zero stale abort retry poisoning).
      worker.once('active', (j) => {
        if ((j.data as { kind?: string }).kind === 'early-abort') {
          worker!.cancelJob(j.id, 'sync-active-cancel');
        }
      });
      const jEarly = await queue.add(
        'early',
        { kind: 'early-abort' },
        { attempts: 2, backoff: 30 }
      );
      await waitForState(queue, jEarly.id, 'completed', 10_000);
      await waitUntil(
        () => completed.has(jEarly.id) && failed.has(jEarly.id),
        'jEarly failed and completed events',
        5_000
      );
      expect(failed.get(jEarly.id)?.message).toContain('sync-active-cancel');
      expect(completed.get(jEarly.id)?.result).toBe('missed-abort');

      // 4. Manual moveToCompleted + updateData emits 'completed' with mutated job.data
      const jMC = await queue.add('mc', { kind: 'manual-complete' });
      await waitForState(queue, jMC.id, 'completed', 10_000);
      await waitUntil(() => completed.has(jMC.id), 'jMC completed event', 5_000);
      expect(completed.get(jMC.id)?.result).toEqual({ manual: true });
      expect((completed.get(jMC.id)?.data as { mutated?: boolean })?.mutated).toBe(true);

      // 5. Manual moveToFailed emits 'failed' without duplicate broker FAIL error
      const jMF = await queue.add('mf', { kind: 'manual-fail' }, { attempts: 1 });
      await waitForState(queue, jMF.id, 'failed', 10_000);
      await waitUntil(() => failed.has(jMF.id), 'jMF failed event', 5_000);
      expect(failed.get(jMF.id)?.message).toBe('manual-boom');

      // 6. job.discard() is sync void and does not race ACK or crash the thread
      const jDisc = await queue.add('disc', { kind: 'discard-job' }, { attempts: 3 });
      await waitUntil(
        async () => (await queue.getJobState(jDisc.id)) === 'failed',
        'discarded job moves to failed/DLQ',
        10_000
      );

      // 7. Scale down while busy then scale back up restores full concurrency without leaks
      const jS1 = await queue.add('s1', { kind: 'slow' });
      const jS2 = await queue.add('s2', { kind: 'slow' });
      await waitUntil(() => worker!.getStats().busy >= 1, 'at least one busy', 5_000);
      worker.concurrency = 1;
      worker.concurrency = 3;
      await waitUntil(() => worker!.getStats().total === 3, 'restored to 3 threads', 5_000);
      await waitForState(queue, jS1.id, 'completed', 10_000);
      await waitForState(queue, jS2.id, 'completed', 10_000);
      expect(worker.getStats().total).toBe(3);
      expect(worker.getStats().restarts).toBe(0);
      expect(errors).toEqual([]);
    }, 30_000);
  });
}

describe('SandboxedWorker Phase 2: broker registration, flow children RPC, and settling heartbeat fencing', () => {
  test('registers and unregisters with broker (embedded + TCP) and queries flow children via IPC RPC', async () => {
    const dir = makeTempDir('reg-flow');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `export default async (job: any) => {
        if (job.data.role === 'parent') {
          const children = await job.getChildrenValues();
          const deps = await job.getDependencies();
          return { children, processedCount: Object.keys(deps.processed).length };
        }
        return job.data.val * 2;
      };`
    );
    const manager = new QueueManager();
    const srv = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 2 };
    const flow = new FlowProducer({ embedded: false, connection: conn });
    const childQ = new Queue<{ role: string; val: number }>('p2-flow-child', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const parentQ = new Queue<{ role: string }>('p2-flow-parent', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const childW = new SandboxedWorker(childQ.name, {
      name: 'tcp-child-sandbox',
      processor: proc,
      connection: conn,
      concurrency: 1,
    });
    const parentW = new SandboxedWorker(parentQ.name, {
      name: 'tcp-parent-sandbox',
      processor: proc,
      connection: conn,
      concurrency: 1,
    });
    let parentResult: unknown;
    parentW.on('completed', (_j, res) => {
      parentResult = res;
    });

    try {
      await Promise.all([childW.start(), parentW.start()]);
      // Broker worker registry sees both SandboxedWorkers!
      await waitUntil(
        () =>
          manager.workerManager.list().some((w) => w.name === 'tcp-child-sandbox') &&
          manager.workerManager.list().some((w) => w.name === 'tcp-parent-sandbox'),
        'sandboxed workers registered in broker',
        5_000
      );

      await flow.add({
        name: 'parent',
        queueName: parentQ.name,
        data: { role: 'parent' },
        children: [
          { name: 'c1', queueName: childQ.name, data: { role: 'child', val: 10 } },
          { name: 'c2', queueName: childQ.name, data: { role: 'child', val: 15 } },
        ],
      });
      await waitUntil(() => parentResult !== undefined, 'parent flow completed', 15_000);
      const r = parentResult as { children: Record<string, number>; processedCount: number };
      expect(r.processedCount).toBe(2);
      expect(Object.values(r.children).sort((a, b) => a - b)).toEqual([20, 30]);

      // Unregisters cleanly on stop
      await Promise.all([childW.stop(), parentW.stop()]);
      await waitUntil(
        () => !manager.workerManager.list().some((w) => w.name === 'tcp-child-sandbox'),
        'sandboxed worker unregistered on stop',
        5_000
      );
    } finally {
      await Promise.all([childW.stop(true), parentW.stop(true)]);
      await flow.close();
      await Promise.all([childQ.disconnect(), parentQ.disconnect()]);
      srv.stop();
      manager.shutdown();
    }
  }, 30_000);

  test('NoFalseLockRenewalFailedDuringSettling: stale heartbeat racing in-flight ACK does not emit lockRenewalFailed', async () => {
    const dir = makeTempDir('settling-hb');
    const proc = writeProcessor(dir, 'proc.ts', `export default async () => 'done';`);
    const customManager = new QueueManager();
    const worker = new SandboxedWorker('p2-settling-hb', {
      processor: proc,
      manager: customManager,
      lockRenewTime: 20,
    });

    const lost: string[] = [];
    const completed: string[] = [];
    worker.on('lockRenewalFailed', (ids) => lost.push(...ids));
    worker.on('completed', (j) => completed.push(j.id));

    // Simulate TCP 2-socket race: ACK commits on broker, then concurrent heartbeat returns stale
    // before ACK returns to client!
    const origAck = customManager.ack.bind(customManager);
    customManager.ack = (async (...args: Parameters<typeof customManager.ack>) => {
      const res = await origAck(...args);
      await Bun.sleep(90); // Heartbeat ticks while job is already completed on broker!
      return res;
    }) as typeof customManager.ack;

    try {
      await worker.start();
      const job = await customManager.push('p2-settling-hb', { data: {} });
      await waitUntil(() => completed.includes(String(job.id)), 'job completed', 10_000);
      expect(lost).toEqual([]);
    } finally {
      await worker.stop(true);
      customManager.shutdown();
    }
  }, 20_000);

  test('RealLockLossDuringIpcDrain: stale heartbeat while IPC drain is still running emits lockRenewalFailed and abandons ACK', async () => {
    const dir = makeTempDir('drain-lock-loss');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `export default async (job: any) => {
        void job.updateProgress(50);
        return 'done';
      };`
    );
    const customManager = new QueueManager();
    const worker = new SandboxedWorker('p2-drain-lock-loss', {
      processor: proc,
      manager: customManager,
      lockRenewTime: 25,
    });

    const lost: string[] = [];
    const completed: string[] = [];
    worker.on('lockRenewalFailed', (ids) => lost.push(...ids));
    worker.on('completed', (j) => completed.push(j.id));

    const origUpdateProgress = customManager.updateProgress.bind(customManager);
    customManager.updateProgress = (async (
      ...args: Parameters<typeof customManager.updateProgress>
    ) => {
      // Reclaim the real lease on customManager while IPC drain is running so the
      // worker's real jobHeartbeat() call genuinely fails lock renewal.
      const lock = customManager.getLockInfo(args[0]);
      if (lock) {
        customManager.releaseLock(args[0], lock.token);
        customManager.createLock(args[0], 'reclaimed-by-other-worker', 60_000);
      }
      await Bun.sleep(120);
      return origUpdateProgress(...args);
    }) as typeof customManager.updateProgress;

    const ackSpy = spyOn(customManager, 'ack');

    try {
      await worker.start();
      const job = await customManager.push('p2-drain-lock-loss', { data: {} });
      await waitUntil(() => lost.includes(String(job.id)), 'lockRenewalFailed emitted', 10_000);
      await Bun.sleep(160);
      expect(completed).toEqual([]);
      expect(ackSpy).not.toHaveBeenCalled();
    } finally {
      ackSpy.mockRestore();
      await worker.stop(true);
      customManager.shutdown();
    }
  }, 20_000);

  test('ManualTransitionHeartbeatFencing: moveToCompleted followed by work emits zero lockRenewalFailed', async () => {
    const dir = makeTempDir('manual-hb');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `export default async (job: any) => {
        await job.moveToCompleted({ early: true }, job.token);
        await Bun.sleep(100);
        return 'ignored';
      };`
    );
    const customManager = new QueueManager();
    const worker = new SandboxedWorker('p2-manual-hb', {
      processor: proc,
      manager: customManager,
      lockRenewTime: 20,
    });
    const lost: string[] = [];
    const completed: unknown[] = [];
    worker.on('lockRenewalFailed', (ids) => lost.push(...ids));
    worker.on('completed', (_j, res) => completed.push(res));

    try {
      await worker.start();
      await customManager.push('p2-manual-hb', { data: {} });
      await waitUntil(() => completed.length === 1, 'manual completed', 10_000);
      expect(completed[0]).toEqual({ early: true });
      expect(lost).toEqual([]);
    } finally {
      await worker.stop(true);
      customManager.shutdown();
    }
  }, 20_000);

  test('ExcessSlotCrashCompaction: busy excess slot that crashes is spliced out after settlement', async () => {
    const dir = makeTempDir('excess-crash');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `export default async (job: any) => {
        if (job.data.crash) {
          await Bun.sleep(80);
          process.exit(1);
        }
        await Bun.sleep(160);
        return 'slow-ok';
      };`
    );
    const customManager = new QueueManager();
    const worker = new SandboxedWorker('p2-excess-crash', {
      processor: proc,
      manager: customManager,
      concurrency: 2,
    });
    const failed: string[] = [];
    const completed: string[] = [];
    worker.on('error', () => undefined);
    worker.on('failed', (j) => failed.push(j.id));
    worker.on('completed', (j) => completed.push(j.id));

    try {
      await worker.start();
      await customManager.push('p2-excess-crash', { data: { crash: false } });
      await customManager.push('p2-excess-crash', { data: { crash: true }, maxAttempts: 1 });
      await waitUntil(() => worker.getStats().busy === 2, 'both slots busy', 5_000);
      // Scale down to 1 while slot 1 (crashing job) is busy
      worker.concurrency = 1;
      await waitUntil(() => failed.length === 1 && completed.length === 1, 'both settled', 10_000);
      await waitUntil(() => worker.getStats().total === 1, 'excess dead slot compacted', 5_000);
      expect(worker.getStats().total).toBe(1);
      expect(worker.getStats().recycled).toBe(0);
    } finally {
      await worker.stop(true);
      customManager.shutdown();
    }
  }, 20_000);
});
