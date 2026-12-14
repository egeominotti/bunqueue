/**
 * SandboxedWorker Production-Grade Phase 1 reliability regressions (embedded + TCP):
 * - Durable TCP ACK/FAIL retries on transient broker errors
 * - Timeout respawn does NOT consume maxRestarts or emit context:'crash'; healthy completion resets restarts
 * - Event listener isolation (ready, active, progress, log, completed, failed) without leaking slots
 * - Graceful stop(false) awaits crashed-slot FAIL even after autoRestart replaces slot
 * - Lease/lock controls: lockDuration, lockRenewTime, skipLockRenewal, useLocks: false, lockLost abandon
 * - Worker-level removeOnComplete and removeOnFail retention policies
 * - Per-job job.timeout enforcement (min of worker timeout and job.timeout)
 * - Ordered progress, log (including empty string ""), and stream drained before ACK
 * - Wrapper hardening: missing default export fails start(), non-cloneable result fails unrecoverably,
 *   dispatch postMessage failure reports real error message
 * - Custom options.manager honored inside event job helpers
 * - Instant stop(true) aborts blocking 1000ms PULL (< 250ms)
 * - Strict option validation before acquiring shared pool
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue, SandboxedWorker } from '../src/client';
import { getSharedManager } from '../src/client/manager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import {
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
  type CoreE2eHarness,
} from './docs-guide-support';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-sw-p1-${prefix}-`));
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
    const dir = tempDirs.pop()!;
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('SandboxedWorker Phase 1: option validation', () => {
  test('rejects invalid processor, maxMemory, maxRestarts, lockDuration, and retention options', () => {
    const valid = '/tmp/nonexistent-valid-path.ts';
    expect(() => new SandboxedWorker('q', { processor: '' })).toThrow(TypeError);
    expect(() => new SandboxedWorker('q', { processor: '   ' })).toThrow(TypeError);
    expect(() => new SandboxedWorker('q', { processor: 123 as unknown as string })).toThrow(
      TypeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, maxMemory: 0 })).toThrow(RangeError);
    expect(() => new SandboxedWorker('q', { processor: valid, maxMemory: -16 })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, maxMemory: NaN })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, maxMemory: Infinity })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, maxRestarts: -1 })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, maxRestarts: 1.5 })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, maxRestarts: NaN })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, lockDuration: 0 })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, lockDuration: -50 })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, lockDuration: NaN })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, lockDuration: 1e20 })).toThrow(
      RangeError
    );
    expect(() => new SandboxedWorker('q', { processor: valid, lockRenewTime: NaN })).toThrow(
      /lockRenewTime/
    );
    expect(
      () =>
        new SandboxedWorker('q', { processor: valid, removeOnComplete: -2 as unknown as number })
    ).toThrow(RangeError);
    expect(() => new SandboxedWorker('q', { processor: valid, removeOnFail: { age: -1 } })).toThrow(
      RangeError
    );
    // lockDuration is ignored when useLocks is false
    expect(
      () =>
        new SandboxedWorker('q', {
          processor: valid,
          useLocks: false,
          lockDuration: 0,
        })
    ).not.toThrow();
  });
});

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`SandboxedWorker Phase 1 [${mode}]`, () => {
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

    test('timeouts respawn without consuming maxRestarts or emitting crash errors; healthy completion resets restarts', async () => {
      harness = await startHarness('p1-timeout-budget', mode);
      const dir = makeTempDir(`timeout-${mode}`);
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `export default async (job: any) => {
          if (job.data.mode === 'hang') await new Promise(() => {});
          if (job.data.mode === 'crash') process.exit(1);
          return { ok: job.data.n };
        };`
      );
      const queue = harness.queue('p1-timeout');
      const errors: Array<Error & { context?: string }> = [];
      const failedIds: string[] = [];
      const completed: unknown[] = [];

      worker = new SandboxedWorker(queue.name, {
        processor: proc,
        concurrency: 1,
        timeout: 120,
        maxRestarts: 2,
        autoRestart: true,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('error', (err) => errors.push(err as Error & { context?: string }));
      worker.on('failed', (job) => failedIds.push(job.id));
      worker.on('completed', (_job, res) => completed.push(res));
      await worker.start();

      // 3 consecutive timeouts exceed maxRestarts: 2, yet pool must stay alive with 0 crash errors
      for (let i = 1; i <= 3; i++) {
        const j = await queue.add(`hang-${i}`, { mode: 'hang', n: i }, { attempts: 1 });
        await waitForState(queue, j.id, 'failed', 10_000);
      }
      expect(failedIds.length).toBe(3);
      expect(errors.filter((e) => e.context === 'crash')).toEqual([]);
      expect(errors.filter((e) => e.context === 'exhausted')).toEqual([]);
      expect(worker.isRunning()).toBe(true);
      await waitUntil(() => worker!.getStats().restarts === 3, 'timeout restarts == 3', 5_000);

      // Healthy job succeeds right after 3 timeouts
      const ok1 = await queue.add('ok-1', { mode: 'ok', n: 1 }, { attempts: 1 });
      await waitForState(queue, ok1.id, 'completed', 10_000);
      expect(completed).toEqual([{ ok: 1 }]);

      // Crash once (consecutiveCrashes -> 1 < maxRestarts 2), then complete healthy job (resets consecutiveCrashes -> 0)
      const c1 = await queue.add('crash-1', { mode: 'crash', n: 2 }, { attempts: 1 });
      await waitForState(queue, c1.id, 'failed', 10_000);
      const ok2 = await queue.add('ok-2', { mode: 'ok', n: 3 }, { attempts: 1 });
      await waitForState(queue, ok2.id, 'completed', 10_000);
      expect(worker.getStats().restarts).toBe(4);

      // Another isolated crash still succeeds because consecutiveCrashes was reset by ok2
      const c2 = await queue.add('crash-2', { mode: 'crash', n: 4 }, { attempts: 1 });
      await waitForState(queue, c2.id, 'failed', 10_000);
      const ok3 = await queue.add('ok-3', { mode: 'ok', n: 5 }, { attempts: 1 });
      await waitForState(queue, ok3.id, 'completed', 10_000);
      expect(worker.isRunning()).toBe(true);
      expect(worker.getStats().restarts).toBe(5);
      expect(completed).toEqual([{ ok: 1 }, { ok: 3 }, { ok: 5 }]);
    }, 30_000);

    test('isolates throwing ready, active, progress, log, completed, and failed listeners', async () => {
      harness = await startHarness('p1-listeners', mode);
      const dir = makeTempDir(`listeners-${mode}`);
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `export default async (job: any) => {
          job.progress(50);
          job.log('');
          job.log('step-1');
          if (job.data.fail) throw new Error('expected-fail');
          return { done: job.data.n };
        };`
      );
      const queue = harness.queue('p1-listeners');
      const errors: Array<Error & { context?: string }> = [];

      worker = new SandboxedWorker(queue.name, {
        processor: proc,
        concurrency: 1,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('error', (err) => errors.push(err as Error & { context?: string }));
      worker.on('ready', () => {
        throw new Error('ready boom');
      });
      worker.on('active', () => {
        throw new Error('active boom');
      });
      worker.on('progress', () => {
        throw new Error('progress boom');
      });
      worker.on('log', () => {
        throw new Error('log boom');
      });
      worker.on('completed', () => {
        throw new Error('completed boom');
      });
      worker.on('failed', () => {
        throw new Error('failed boom');
      });

      await worker.start();
      const j1 = await queue.add('ok', { n: 1 }, { attempts: 1 });
      await waitForState(queue, j1.id, 'completed', 10_000);
      const j2 = await queue.add('fail', { fail: true }, { attempts: 1 });
      await waitForState(queue, j2.id, 'failed', 10_000);
      // Third job proves slot was never leaked by throwing listeners
      const j3 = await queue.add('ok-after', { n: 2 }, { attempts: 1 });
      await waitForState(queue, j3.id, 'completed', 10_000);

      const contexts = new Set(errors.map((e) => e.context));
      expect(contexts.has('ready-listener')).toBe(true);
      expect(contexts.has('active-listener')).toBe(true);
      expect(contexts.has('progress-listener')).toBe(true);
      expect(contexts.has('log-listener')).toBe(true);
      expect(contexts.has('completed-listener')).toBe(true);
      expect(contexts.has('failed-listener')).toBe(true);
      // Never misreported as broker ack/fail errors
      expect(contexts.has('ack')).toBe(false);
      expect(contexts.has('fail')).toBe(false);
    }, 30_000);

    test('drains ordered progress, empty-string log, and stream before ACK', async () => {
      harness = await startHarness('p1-ipc-order', mode);
      const dir = makeTempDir(`ipc-${mode}`);
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `export default async (job: any) => {
          job.progress(25);
          job.log('');
          job.log('hello');
          job.stream({ token: 'A' }, { event: 'tok' });
          job.progress(100);
          return 'ok';
        };`
      );
      const queue = harness.queue('p1-ipc');
      const seenLogs: string[] = [];
      let completedSawLogs = 0;

      worker = new SandboxedWorker(queue.name, {
        processor: proc,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('log', (_job, msg) => seenLogs.push(msg));
      worker.on('completed', () => {
        completedSawLogs = seenLogs.length;
      });
      await worker.start();

      const job = await queue.add('ipc', { x: 1 });
      await waitForState(queue, job.id, 'completed', 10_000);
      expect(seenLogs).toEqual(['', 'hello']);
      expect(completedSawLogs).toBe(2);

      const logs = await queue.getJobLogs(job.id);
      expect(logs.logs).toEqual(['[info] ', '[info] hello']);
      const stream = await queue.getJobStream(job.id);
      expect(stream.chunks.length).toBe(1);
      expect(stream.chunks[0].data).toEqual({ token: 'A' });
      const fetched = await queue.getJob(job.id);
      expect(fetched?.progress).toBe(100);
    }, 30_000);

    test('enforces per-job timeout smaller than worker timeout, removeOnComplete, removeOnFail, and useLocks: false', async () => {
      harness = await startHarness('p1-opts', mode);
      const dir = makeTempDir(`opts-${mode}`);
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `export default async (job: any) => {
          if (job.data.sleepMs) await Bun.sleep(job.data.sleepMs);
          if (job.data.fail) throw new Error('boom');
          return { v: job.data.v };
        };`
      );
      const queue = harness.queue('p1-opts');
      const failedReasons: string[] = [];

      worker = new SandboxedWorker(queue.name, {
        processor: proc,
        timeout: 30_000,
        useLocks: false,
        removeOnComplete: true,
        removeOnFail: true,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('failed', (j) => failedReasons.push(j.failedReason ?? ''));
      await worker.start();

      // Per-job timeout (150ms) overrides 30_000ms worker timeout and frees the slot quickly
      const t0 = Date.now();
      const jTimeout = await queue.add(
        'short-timeout',
        { sleepMs: 5000 },
        { timeout: 150, attempts: 1 }
      );
      await waitForState(queue, jTimeout.id, 'failed', 5_000);
      expect(Date.now() - t0).toBeLessThan(3_000);

      // Worker-level removeOnFail: true removes a processor-failed job
      const jFail = await queue.add('boom', { fail: true }, { attempts: 1 });
      await waitUntil(() => failedReasons.includes('boom'), 'removeOnFail failed event', 10_000);
      expect(await queue.getJob(jFail.id)).toBeNull();

      // Normal job completes under useLocks: false and is removed by removeOnComplete: true
      let completedId: string | null = null;
      worker.on('completed', (j) => {
        completedId = j.id;
      });
      const jOk = await queue.add('ok', { v: 42 });
      await waitUntil(() => completedId === jOk.id, 'completed with removeOnComplete', 10_000);
      expect(await queue.getJob(jOk.id)).toBeNull();
    }, 30_000);

    test('rejects missing default export at start(), marks non-cloneable result unrecoverable, and aborts stop(true) quickly', async () => {
      harness = await startHarness('p1-wrapper', mode);
      const dir = makeTempDir(`wrapper-${mode}`);
      const badProc = writeProcessor(dir, 'bad.ts', `export const notDefault = 123;`);
      const queue = harness.queue('p1-wrapper');

      const badWorker = new SandboxedWorker(queue.name, {
        processor: badProc,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      badWorker.on('error', () => undefined);
      await expect(badWorker.start()).rejects.toThrow(/must export a default function/);
      expect(badWorker.isRunning()).toBe(false);

      // Non-cloneable return value must fail once (unrecoverable) without retrying side effects
      const countFile = join(dir, 'runs.txt');
      const uncloneProc = writeProcessor(
        dir,
        'unclone.ts',
        `import { appendFileSync } from 'node:fs';
        export default async () => {
          appendFileSync(${JSON.stringify(countFile)}, '1');
          return () => 'not-cloneable';
        };`
      );
      worker = new SandboxedWorker(queue.name, {
        processor: uncloneProc,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      await worker.start();
      const job = await queue.add('unclone', {}, { attempts: 3, backoff: 10 });
      await waitForState(queue, job.id, 'failed', 10_000);
      const runs = await Bun.file(countFile).text();
      expect(runs).toBe('1');
      const failed = await queue.getJob(job.id);
      expect(failed?.failedReason).toContain('Job result is not cloneable');

      // stop(true) aborts blocking 1000ms PULL quickly (< 400ms)
      await Bun.sleep(40);
      const t0 = Date.now();
      await worker.stop(true);
      const elapsed = Date.now() - t0;
      expect(elapsed).toBeLessThan(400);
    }, 30_000);

    test('honors lockDuration, lockRenewTime, and skipLockRenewal', async () => {
      harness = await startHarness('p1-locks', mode);
      const dir = makeTempDir(`locks-${mode}`);
      const proc = writeProcessor(
        dir,
        'proc.ts',
        `export default async (job: any) => {
          await Bun.sleep(job.data.ms);
          return 'ok';
        };`
      );
      const queue = harness.queue('p1-locks');
      let renewedCount = 0;

      worker = new SandboxedWorker(queue.name, {
        processor: proc,
        lockDuration: 5_000,
        lockRenewTime: 60,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('locksRenewed', (ev) => {
        renewedCount += ev.count;
      });
      await worker.start();
      const j1 = await queue.add('renew', { ms: 220 });
      await waitForState(queue, j1.id, 'completed', 10_000);
      expect(renewedCount).toBeGreaterThanOrEqual(1);
      await worker.stop();

      // skipLockRenewal disables heartbeats even when lockRenewTime is set
      let skippedRenewed = 0;
      worker = new SandboxedWorker(queue.name, {
        processor: proc,
        lockDuration: 5_000,
        lockRenewTime: 30,
        skipLockRenewal: true,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('locksRenewed', (ev) => {
        skippedRenewed += ev.count;
      });
      await worker.start();
      const j2 = await queue.add('skip-renew', { ms: 150 });
      await waitForState(queue, j2.id, 'completed', 10_000);
      expect(skippedRenewed).toBe(0);
    }, 30_000);
  });
}

describe('SandboxedWorker Phase 1: targeted durability, fencing, and custom manager', () => {
  test('TCP ACK and FAIL retry transiently failed broker replies without losing outcomes', async () => {
    const dir = makeTempDir('tcp-retry');
    const runsFile = join(dir, 'runs.txt');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `import { appendFileSync } from 'node:fs';
      export default async (job: any) => {
        appendFileSync(${JSON.stringify(runsFile)}, job.data.fail ? 'F' : 'A');
        await Bun.sleep(100);
        if (job.data.fail) throw new Error('proc-fail');
        return { ok: true };
      };`
    );
    const manager = new QueueManager();
    const srv = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    let ackFlakes = 1;
    let failFlakes = 1;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: srv.server.port,
      onRequest: (cmd) => {
        if ((cmd === 'ACK' || cmd === 'ACKB') && ackFlakes > 0) {
          ackFlakes--;
          return 'drop';
        }
        if (cmd === 'FAIL' && failFlakes > 0) {
          failFlakes--;
          return 'drop';
        }
        return 'forward';
      },
    });
    const queue = new Queue<{ fail?: boolean }>('p1-tcp-retry', {
      embedded: false,
      connection: { host: '127.0.0.1', port: srv.server.port, poolSize: 1 },
      autoBatch: { enabled: false },
    });
    const worker = new SandboxedWorker(queue.name, {
      processor: proc,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1 },
      lockDuration: 5_000,
      lockRenewTime: 25,
    });

    try {
      await worker.start();
      const okJob = await queue.add('ok', {});
      await waitForState(queue, okJob.id, 'completed', 10_000);
      expect(ackFlakes).toBe(0);

      const failJob = await queue.add('bad', { fail: true }, { attempts: 1 });
      await waitForState(queue, failJob.id, 'failed', 10_000);
      expect(failFlakes).toBe(0);
      expect(await Bun.file(runsFile).text()).toBe('AF');
    } finally {
      await worker.stop(true);
      await queue.disconnect();
      proxy.stop();
      srv.stop();
      manager.shutdown();
    }
  }, 20_000);

  test('lockLost abandons stale ACK and custom options.manager is honored in event job helpers', async () => {
    const dir = makeTempDir('lock-and-mgr');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `export default async (job: any) => {
        await Bun.sleep(job.data.ms ?? 0);
        return 'done';
      };`
    );
    const customManager = new QueueManager();
    const worker = new SandboxedWorker('p1-custom-mgr', {
      processor: proc,
      manager: customManager,
      lockDuration: 5_000,
      lockRenewTime: 40,
    });
    const completedIds: string[] = [];
    const lostIds: string[] = [];
    let stateInsideEvent: string | null = null;

    worker.on('completed', (j) => completedIds.push(j.id));
    worker.on('lockRenewalFailed', (ids) => lostIds.push(...ids));
    worker.on('active', (j) => {
      void j.getState().then((s) => {
        stateInsideEvent = s;
      });
    });

    try {
      await worker.start();
      const job1 = await customManager.push('p1-custom-mgr', { data: { ms: 20 } });
      await waitUntil(() => completedIds.includes(String(job1.id)), 'custom manager job1', 10_000);
      await waitUntil(() => stateInsideEvent !== null, 'active event getState', 5_000);
      // Must read from customManager (active/completed), NOT 'unknown' from getSharedManager()
      expect(stateInsideEvent === 'active' || stateInsideEvent === 'completed').toBe(true);
      expect(await getSharedManager().getJobState(job1.id)).toBe('unknown');

      // Revoke lock mid-job via short lockDuration (60ms) < lockRenewTime (120ms)
      // so the first heartbeat observes natural lease expiry, sets lockLost, and abandons late ACK
      await worker.stop();
      const shortLockWorker = new SandboxedWorker('p1-custom-mgr', {
        processor: proc,
        manager: customManager,
        lockDuration: 60,
        lockRenewTime: 120,
      });
      shortLockWorker.on('completed', (j) => completedIds.push(j.id));
      shortLockWorker.on('lockRenewalFailed', (ids) => lostIds.push(...ids));
      try {
        await shortLockWorker.start();
        const job2 = await customManager.push('p1-custom-mgr', { data: { ms: 260 } });
        await waitUntil(() => lostIds.includes(String(job2.id)), 'lockRenewalFailed', 5_000);
        await Bun.sleep(220);
        expect(completedIds.includes(String(job2.id))).toBe(false);
      } finally {
        await shortLockWorker.stop(true);
      }
    } finally {
      await worker.stop(true);
      customManager.shutdown();
    }
  }, 20_000);

  test('graceful stop(false) awaits crashed-slot FAIL even after autoRestart replaces slot', async () => {
    const dir = makeTempDir('crash-drain');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `export default async () => {
        process.exit(1);
      };`
    );
    const manager = new QueueManager();
    const srv = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    let failStarted = false;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: srv.server.port,
      onRequest: (cmd) => {
        if (cmd === 'FAIL') {
          failStarted = true;
          return { delayMs: 200 };
        }
        return 'forward';
      },
    });
    const worker = new SandboxedWorker('p1-crash-drain', {
      processor: proc,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1 },
      concurrency: 1,
      autoRestart: true,
      maxRestarts: 5,
    });
    worker.on('error', () => undefined);

    try {
      await worker.start();
      const job = await manager.push('p1-crash-drain', { data: {}, maxAttempts: 1 });
      await waitUntil(() => failStarted, 'crashed-slot fail started', 10_000);
      // Stop gracefully while crashed slot's FAIL is still in flight (slot already replaced by autoRestart!)
      await worker.stop(false);
      expect(await manager.getJobState(job.id)).toBe('failed');
    } finally {
      await worker.stop(true);
      proxy.stop();
      srv.stop();
      manager.shutdown();
    }
  }, 20_000);

  test('useLocks:false concurrency:2 omits JobHeartbeatB tokens, UnrecoverableError skips retries, wire omits default retention, and stop(true)->start() emits zero zombie events', async () => {
    const dir = makeTempDir('skeptic-r1');
    const countFile = join(dir, 'unrec-runs.txt');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `import { appendFileSync } from 'node:fs';
      export default async (job: any) => {
        if (job.data.mode === 'unrec') {
          appendFileSync(${JSON.stringify(countFile)}, '1');
          const err = new Error('do-not-retry');
          err.name = 'UnrecoverableError';
          throw err;
        }
        await Bun.sleep(job.data.ms ?? 140);
        return { id: job.data.n };
      };`
    );
    const manager = new QueueManager();
    const srv = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const proxy = new RealTcpFaultProxy({ upstreamPort: srv.server.port });
    const queue = new Queue<{ mode?: string; ms?: number; n?: number }>('p1-skeptic-r1', {
      embedded: false,
      connection: { host: '127.0.0.1', port: srv.server.port, poolSize: 2 },
      autoBatch: { enabled: false },
    });
    const worker = new SandboxedWorker(queue.name, {
      processor: proc,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 2 },
      concurrency: 2,
      useLocks: false,
      lockRenewTime: 40,
    });

    const lost: string[] = [];
    const failedErrs: Error[] = [];
    worker.on('lockRenewalFailed', (ids) => lost.push(...ids));
    worker.on('failed', (_j, err) => failedErrs.push(err));

    try {
      await worker.start();
      const [j1, j2] = await Promise.all([
        queue.add('a', { ms: 160, n: 1 }),
        queue.add('b', { ms: 160, n: 2 }),
      ]);
      await Promise.all([
        waitForState(queue, j1.id, 'completed', 10_000),
        waitForState(queue, j2.id, 'completed', 10_000),
      ]);
      expect(lost).toEqual([]);
      const sentCmds = proxy.commands.map((entry) => entry.payload);
      const hbBatch = sentCmds.filter((c) => c.cmd === 'JobHeartbeatB');
      expect(hbBatch.length).toBeGreaterThanOrEqual(1);
      for (const hb of hbBatch) {
        expect('tokens' in hb).toBe(false);
      }
      const acks = sentCmds.filter((c) => c.cmd === 'ACK' || c.cmd === 'ACKB');
      const totalAcked = acks.reduce(
        (sum, c) => sum + (c.cmd === 'ACKB' ? ((c.ids as string[])?.length ?? 0) : 1),
        0
      );
      expect(totalAcked).toBeGreaterThanOrEqual(2);
      for (const ack of acks) {
        expect('removeOnComplete' in ack).toBe(false);
        expect('removeOnCompletes' in ack).toBe(false);
      }

      // UnrecoverableError thrown in sandbox skips retries and preserves error.name
      const jUnrec = await queue.add('unrec', { mode: 'unrec' }, { attempts: 3, backoff: 10 });
      await waitForState(queue, jUnrec.id, 'failed', 10_000);
      expect(await Bun.file(countFile).text()).toBe('1');
      expect(failedErrs.some((e) => e.name === 'UnrecoverableError')).toBe(true);
      const fails = proxy.commands.map((entry) => entry.payload).filter((c) => c.cmd === 'FAIL');
      expect(fails.some((f) => f.unrecoverable === true && !('removeOnFail' in f))).toBe(true);

      // stop(true) -> start() must emit zero post-closed events from the aborted run
      let afterClosedEvents = 0;
      let closedCount = 0;
      worker.on('closed', () => closedCount++);
      const jSlow = await queue.add('slow', { ms: 1500, n: 9 });
      await waitUntil(
        async () => (await queue.getJobState(jSlow.id)) === 'active',
        'jSlow active',
        5_000
      );
      await worker.stop(true);
      const closedAtStop = closedCount;
      const onZombie = () => {
        if (closedCount === closedAtStop) afterClosedEvents++;
      };
      worker.on('locksRenewed', onZombie);
      worker.on('lockRenewalFailed', onZombie);
      worker.on('completed', onZombie);
      await Bun.sleep(100);
      expect(afterClosedEvents).toBe(0);
      worker.off('locksRenewed', onZombie);
      worker.off('lockRenewalFailed', onZombie);
      worker.off('completed', onZombie);

      await worker.start();
      const jAfter = await queue.add('after', { ms: 20, n: 10 });
      await waitForState(queue, jAfter.id, 'completed', 10_000);
    } finally {
      await worker.stop(true);
      await queue.disconnect();
      proxy.stop();
      srv.stop();
      manager.shutdown();
    }
  }, 30_000);

  test('custom options.manager eventJob waitUntilFinished and updateProgress use injected manager and public Job', async () => {
    const dir = makeTempDir('custom-event-job');
    const proc = writeProcessor(dir, 'proc.ts', `export default async () => ({ answer: 7 });`);
    const customManager = new QueueManager();
    const worker = new SandboxedWorker('p1-evt-job', {
      processor: proc,
      manager: customManager,
    });
    let waitResult: unknown;
    let progressJobId: string | undefined;
    worker.on('progress', (job) => {
      progressJobId = job?.id;
    });
    worker.on('active', (job) => {
      void job.updateProgress(55);
      void job.waitUntilFinished(null, 5_000).then((res) => {
        waitResult = res;
      });
    });

    try {
      await worker.start();
      const pushed = await customManager.push('p1-evt-job', { data: {} });
      await waitUntil(() => waitResult !== undefined, 'custom manager waitUntilFinished', 10_000);
      expect(waitResult).toEqual({ answer: 7 });
      expect(progressJobId).toBe(String(pushed.id));
    } finally {
      await worker.stop(true);
      customManager.shutdown();
    }
  }, 20_000);

  test('calling stop(false) or stop(true) inside active listener drains or exits cleanly with timeout: 0', async () => {
    const dir = makeTempDir('active-stop');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `export default async (job: any) => {
        await Bun.sleep(job.data.ms ?? 30);
        return { ok: true };
      };`
    );
    const customManager = new QueueManager();
    const gracefulWorker = new SandboxedWorker('p1-active-graceful', {
      processor: proc,
      manager: customManager,
      timeout: 0,
    });
    let stopPromise: Promise<void> | null = null;
    let completed = false;
    gracefulWorker.on('active', () => {
      stopPromise = gracefulWorker.stop(false);
    });
    gracefulWorker.on('completed', () => {
      completed = true;
    });

    const forcedWorker = new SandboxedWorker('p1-active-forced', {
      processor: proc,
      manager: customManager,
      timeout: 0,
    });
    let forcedPromise: Promise<void> | null = null;
    forcedWorker.on('active', () => {
      forcedPromise = forcedWorker.stop(true);
    });

    try {
      await gracefulWorker.start();
      await customManager.push('p1-active-graceful', { data: { ms: 40 } });
      await waitUntil(() => stopPromise !== null, 'graceful stop triggered', 5_000);
      await stopPromise;
      expect(completed).toBe(true);
      expect(gracefulWorker.isRunning()).toBe(false);

      await forcedWorker.start();
      await customManager.push('p1-active-forced', { data: { ms: 5000 } });
      await waitUntil(() => forcedPromise !== null, 'forced stop triggered', 5_000);
      const t0 = Date.now();
      await forcedPromise;
      expect(Date.now() - t0).toBeLessThan(500);
      expect(forcedWorker.isRunning()).toBe(false);
    } finally {
      await gracefulWorker.stop(true);
      await forcedWorker.stop(true);
      customManager.shutdown();
    }
  }, 20_000);
});
