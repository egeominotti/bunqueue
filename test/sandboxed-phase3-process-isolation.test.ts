/**
 * SandboxedWorker Production-Grade Phase 3 regressions (embedded + TCP):
 * - True OS child-process isolation (`isolation: 'process'`): distinct PID, env isolation,
 *   full IPC RPC + AbortSignal + Observable + control-flow errors + broker registration
 * - OS crash/SIGKILL recovery, synchronous infinite-loop SIGKILL timeout, hard RSS maxMemory watchdog
 * - Throughput: immediate `wakePullLoop()` eliminating pollInterval ceiling + `PULLB` + `ACKB`
 * - Hardened wrapper files (`0o700` dir, `0o600` file, `URL`/`file://` processor, clean unlink)
 * - Rapid forced-termination stress in both `'process'` and `'thread'` isolation modes
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { QueueManager } from '../src/application/queueManager';
import { Queue, SandboxedWorker, TcpConnectionPool } from '../src/client';
import { createWrapperScript, cleanupWrapperScript } from '../src/client/sandboxed/wrapper';
import { TcpClient } from '../src/client/tcp/client';
import { ClientClosedError } from '../src/client/tcp/errors';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';
import {
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
  type CoreE2eHarness,
} from './docs-guide-support';

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-sw-p3-${prefix}-`));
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
  describe(`SandboxedWorker Phase 3 [${mode}]`, () => {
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

    test('isolation="process" runs in a distinct OS PID with full IPC RPC, AbortSignal, env isolation, and URL processor', async () => {
      harness = await startHarness('p3-proc-parity', mode);
      const dir = makeTempDir(`proc-${mode}`);
      const procPath = writeProcessor(
        dir,
        'proc.ts',
        `export default async (job: any, ctx: { signal: AbortSignal }) => {
          if (job.data.kind === 'cancel') {
            return await new Promise((resolve, reject) => {
              ctx.signal.addEventListener('abort', () => reject(new Error('proc-aborted:' + String(ctx.signal.reason))), { once: true });
              setTimeout(() => resolve('too-late'), 10_000);
            });
          }
          if (job.data.kind === 'unrec') {
            const err = new Error('fatal-in-proc');
            err.name = 'UnrecoverableError';
            throw err;
          }
          process.env.BQ_CHILD_ENV_LEAK_CHECK = 'mutated-in-child';
          await job.updateProgress(80);
          const receipt = await job.stream({ tok: 'from-child' }, { event: 'token' });
          await job.updateData({ ...job.data, touchedByPid: process.pid });
          return {
            pid: process.pid,
            receiptSeq: receipt.seq,
            receiptEvent: receipt.event,
            queueName: job.queueName,
          };
        };`
      );
      const queue = harness.queue<{ kind?: string; v?: number; touchedByPid?: number }>('p3-proc');
      const results = new Map<string, Record<string, unknown>>();
      const failed = new Map<string, Error>();

      delete process.env.BQ_CHILD_ENV_LEAK_CHECK;
      worker = new SandboxedWorker(queue.name, {
        isolation: 'process',
        processor: pathToFileURL(procPath),
        concurrency: 1,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('completed', (j, res) => results.set(j.id, res as Record<string, unknown>));
      worker.on('failed', (j, err) => failed.set(j.id, err));
      await worker.start();

      const j1 = await queue.add('ipc', { v: 1 });
      await waitForState(queue, j1.id, 'completed', 15_000);
      const r1 = results.get(j1.id)!;
      expect(typeof r1.pid).toBe('number');
      expect(r1.pid).not.toBe(process.pid);
      expect(r1.receiptSeq).toBe(1);
      expect(r1.receiptEvent).toBe('token');
      expect(r1.queueName).toBe(queue.name);
      // Child process env mutation must NOT leak into host process
      expect(process.env.BQ_CHILD_ENV_LEAK_CHECK).toBeUndefined();

      // Cooperative AbortSignal cancellation across OS process IPC
      let cancelActive = false;
      worker.once('active', () => {
        cancelActive = true;
      });
      const jCancel = await queue.add('cancel', { kind: 'cancel' }, { attempts: 1 });
      await waitUntil(() => cancelActive, 'cancel job active', 5_000);
      expect(worker.cancelJob(jCancel.id, 'stop-child')).toBe(true);
      await waitForState(queue, jCancel.id, 'failed', 15_000);
      expect(failed.get(jCancel.id)?.message).toContain('proc-aborted:stop-child');

      // UnrecoverableError across OS process IPC does not retry
      const jUnrec = await queue.add('unrec', { kind: 'unrec' }, { attempts: 3 });
      await waitForState(queue, jUnrec.id, 'failed', 15_000);
      expect(failed.get(jUnrec.id)?.name).toBe('UnrecoverableError');
    }, 30_000);

    test('isolation="process" survives child SIGKILL, synchronous infinite-loop timeout, and hard RSS maxMemory watchdog', async () => {
      harness = await startHarness('p3-proc-kill', mode);
      const dir = makeTempDir(`kill-${mode}`);
      const procPath = writeProcessor(
        dir,
        'proc.ts',
        `const leaked: Buffer[] = [];
        export default async (job: any) => {
          if (job.data.kind === 'sigkill') {
            process.kill(process.pid, 'SIGKILL');
            return 'unreachable';
          }
          if (job.data.kind === 'spin') {
            while (true) {}
          }
          if (job.data.kind === 'oom') {
            // Allocate ~140 MB touched physical pages to trigger 64 MB RSS watchdog.
            for (let i = 0; i < 14; i++) {
              leaked.push(Buffer.alloc(10 * 1024 * 1024, i + 1));
            }
            await Bun.sleep(10_000);
            return 'never';
          }
          return { pid: process.pid, ok: true };
        };`
      );
      const queue = harness.queue<{ kind: string }>('p3-kill');
      const results = new Map<string, { pid: number; ok: boolean }>();
      const failed = new Map<string, string>();

      worker = new SandboxedWorker(queue.name, {
        isolation: 'process',
        processor: procPath,
        concurrency: 1,
        timeout: 400,
        maxMemory: 64,
        memoryCheckInterval: 50,
        killGraceMs: 100,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('error', () => undefined);
      worker.on('completed', (j, res) => results.set(j.id, res as { pid: number; ok: boolean }));
      worker.on('failed', (j, err) => failed.set(j.id, err.message));
      await worker.start();

      // Baseline healthy PID
      const j0 = await queue.add('ok0', { kind: 'ok' });
      await waitForState(queue, j0.id, 'completed', 15_000);
      const pid0 = results.get(j0.id)!.pid;

      // 1. Child killed with SIGKILL -> fails cleanly, respawns new PID
      const jKill = await queue.add('kill', { kind: 'sigkill' }, { attempts: 1 });
      await waitForState(queue, jKill.id, 'failed', 15_000);
      expect(failed.get(jKill.id)).toContain('SIGKILL');

      const j1 = await queue.add('ok1', { kind: 'ok' });
      await waitForState(queue, j1.id, 'completed', 15_000);
      const pid1 = results.get(j1.id)!.pid;
      expect(pid1).not.toBe(pid0);

      // 2. Synchronous while(true){} loop -> killed by timeout SIGKILL, respawns cleanly
      const jSpin = await queue.add('spin', { kind: 'spin' }, { attempts: 1 });
      await waitForState(queue, jSpin.id, 'failed', 15_000);
      expect(failed.get(jSpin.id)).toContain('timed out');

      const j2 = await queue.add('ok2', { kind: 'ok' });
      await waitForState(queue, j2.id, 'completed', 15_000);
      expect(results.get(j2.id)!.pid).not.toBe(pid1);

      // 3. Hard OS RSS maxMemory watchdog -> kills bloating child, respawns cleanly
      const jOom = await queue.add('oom', { kind: 'oom' }, { attempts: 1 });
      await waitForState(queue, jOom.id, 'failed', 15_000);
      expect(failed.get(jOom.id)).toContain('maxMemory');

      const j3 = await queue.add('ok3', { kind: 'ok' });
      await waitForState(queue, j3.id, 'completed', 15_000);
      expect(results.get(j3.id)!.ok).toBe(true);
    }, 45_000);

    test('wakePullLoop removes pollInterval ceiling and PULLB + ACKB drain high-concurrency batches cleanly', async () => {
      harness = await startHarness('p3-throughput', mode);
      const dir = makeTempDir(`thru-${mode}`);
      const procPath = writeProcessor(
        dir,
        'proc.ts',
        `export default async (job: any) => job.data.n * 2;`
      );
      const queue = harness.queue<{ n: number }>('p3-thru');
      let completed = 0;

      // 1. Concurrency 1 with huge pollInterval (250ms): 15 jobs MUST finish far under 15 * 250ms = 3750ms!
      worker = new SandboxedWorker(queue.name, {
        processor: procPath,
        concurrency: 1,
        pollInterval: 250,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('completed', () => completed++);
      await worker.start();

      const t0 = Date.now();
      await queue.addBulk(
        Array.from({ length: 15 }, (_, i) => ({ name: `j${i}`, data: { n: i } }))
      );
      await waitUntil(() => completed === 15, '15 serial jobs with wakePullLoop', 10_000);
      const elapsed = Date.now() - t0;
      expect(elapsed).toBeLessThan(1_500);
      await worker.stop();

      // 2. Concurrency 4 PULLB + ACKB batch drain (40 jobs)
      completed = 0;
      const results: number[] = [];
      worker = new SandboxedWorker(queue.name, {
        processor: procPath,
        concurrency: 4,
        ...(harness.mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      worker.on('completed', (_j, res) => {
        completed++;
        results.push(res as number);
      });
      await worker.start();

      await queue.addBulk(
        Array.from({ length: 40 }, (_, i) => ({ name: `b${i}`, data: { n: i + 1 } }))
      );
      await waitUntil(() => completed === 40, '40 batch jobs drained', 15_000);
      expect(results.sort((a, b) => a - b)).toEqual(
        Array.from({ length: 40 }, (_, i) => (i + 1) * 2)
      );
    }, 30_000);
  });
}

describe('SandboxedWorker Phase 3: wrapper hardening, option validation, and forced-termination stress', () => {
  test('wrapper uses 0o700 dir, 0o600 exclusive file, accepts URL, and validates Phase 3 options', async () => {
    const dir = makeTempDir('wrap-sec');
    const procPath = writeProcessor(dir, 'proc.ts', `export default async () => 'ok';`);
    const wrapperPath = await createWrapperScript('sec-q', pathToFileURL(procPath), 'process');
    try {
      expect(wrapperPath.endsWith('.mjs')).toBe(true);
      const fileMode = statSync(wrapperPath).mode & 0o777;
      expect(fileMode).toBe(0o600);
      const dirMode = statSync(join(wrapperPath, '..')).mode & 0o777;
      expect(dirMode).toBe(0o700);
    } finally {
      await cleanupWrapperScript(wrapperPath);
    }

    expect(
      () => new SandboxedWorker('q', { processor: procPath, isolation: 'vm' as 'thread' })
    ).toThrow(TypeError);
    expect(
      () => new SandboxedWorker('q', { processor: new URL('https://example.com/p.ts') })
    ).toThrow(TypeError);
    expect(() => new SandboxedWorker('q', { processor: procPath, killGraceMs: -1 })).toThrow(
      RangeError
    );
  });

  test('20x rapid forced-termination stress in both thread and process isolation modes leaves zero hangs', async () => {
    const dir = makeTempDir('stress');
    const procPath = writeProcessor(
      dir,
      'proc.ts',
      `export default async () => { await Bun.sleep(5_000); return 'slow'; };`
    );
    const manager = new QueueManager();
    try {
      for (const isolation of ['thread', 'process'] as const) {
        const queueName = `p3-stress-${isolation}`;
        for (let i = 0; i < 10; i++) {
          const w = new SandboxedWorker(queueName, {
            isolation,
            processor: procPath,
            concurrency: 1,
            manager,
            killGraceMs: 50,
          });
          w.on('error', () => undefined);
          await w.start();
          await manager.push(queueName, { data: { i } });
          await Bun.sleep(15);
          await w.stop(true);
          expect(w.getStats().total).toBe(0);
        }
      }
    } finally {
      manager.shutdown();
    }
  }, 45_000);

  test('TCP broker restart mid-job recovers cleanly in isolation="process" mode', async () => {
    const dir = makeTempDir('tcp-restart');
    const procPath = writeProcessor(
      dir,
      'proc.ts',
      `export default async (job: any) => {
        await Bun.sleep(120);
        return { ok: job.data.v };
      };`
    );
    const manager = new QueueManager();
    let srv = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const port = srv.server.port;
    const conn = { host: '127.0.0.1', port, poolSize: 2 };
    const queue = new Queue<{ v: number }>('p3-tcp-restart', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const worker = new SandboxedWorker(queue.name, {
      isolation: 'process',
      processor: procPath,
      connection: conn,
      concurrency: 1,
    });
    const completed: unknown[] = [];
    worker.on('error', () => undefined);
    worker.on('completed', (_j, res) => completed.push(res));

    try {
      await worker.start();
      let started = false;
      worker.once('active', () => {
        started = true;
      });
      await queue.add('durable', { v: 99 });
      await waitUntil(() => started, 'job active before restart', 10_000);
      // Bounce TCP server while job is running in the child process; broker releases
      // the disconnected client's lock on disconnect and attempt 2 recovers and completes.
      srv.stop();
      await Bun.sleep(60);
      srv = createTcpServer(manager, { hostname: '127.0.0.1', port });
      await waitUntil(() => completed.length === 1, 'job recovered after TCP bounce', 15_000);
      expect(completed[0]).toEqual({ ok: 99 });
    } finally {
      await worker.stop(true);
      await queue.disconnect();
      srv.stop();
      manager.shutdown();
    }
  }, 30_000);

  test('isolation="process" escalates SIGTERM to SIGKILL on graceful stop when child traps SIGTERM', async () => {
    const dir = makeTempDir('sigterm-escalate');
    const procPath = writeProcessor(
      dir,
      'proc.ts',
      `process.on('SIGTERM', () => { /* intentionally ignore SIGTERM */ });
      export default async () => 'done';`
    );
    const manager = new QueueManager();
    const worker = new SandboxedWorker('p3-sigterm-escalate', {
      isolation: 'process',
      processor: procPath,
      concurrency: 1,
      killGraceMs: 80,
      manager,
    });
    try {
      await worker.start();
      const t0 = Date.now();
      await worker.stop(false);
      // Must escalate SIGTERM -> SIGKILL promptly instead of hanging forever.
      expect(Date.now() - t0).toBeLessThan(3_000);
      expect(worker.getStats().total).toBe(0);
    } finally {
      await worker.stop(true);
      manager.shutdown();
    }
  }, 15_000);

  test('isolation="process" rejects start() cleanly on missing default export with zero leaks', async () => {
    const dir = makeTempDir('bad-export-proc');
    const badPath = writeProcessor(dir, 'bad.ts', `export const notDefault = 123;`);
    const manager = new QueueManager();
    const worker = new SandboxedWorker('p3-bad-export', {
      isolation: 'process',
      processor: badPath,
      concurrency: 1,
      manager,
    });
    worker.on('error', () => undefined);
    try {
      await expect(worker.start()).rejects.toThrow(/default function/i);
      expect(worker.isRunning()).toBe(false);
      expect(worker.getStats().total).toBe(0);
    } finally {
      await worker.stop(true);
      manager.shutdown();
    }
  }, 15_000);

  test('TCP AckBatcher honors shouldAbandon (lockLost) on concurrency >= 2 without sending stale ACK', async () => {
    const dir = makeTempDir('ackb-lock-lost');
    const procPath = writeProcessor(
      dir,
      'proc.ts',
      `export default async (job: any) => {
        await Bun.sleep(job.data.ms);
        return 'ok';
      };`
    );
    const manager = new QueueManager();
    const srv = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 2 };
    const queue = new Queue<{ ms: number }>('p3-ackb-lock-lost', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const worker = new SandboxedWorker(queue.name, {
      processor: procPath,
      connection: conn,
      concurrency: 2,
      lockDuration: 2_000,
      lockRenewTime: 40,
    });
    const errors: Error[] = [];
    const lost: string[] = [];
    const completed: string[] = [];
    const activeTokens = new Map<string, string | undefined>();
    worker.on('active', (j) => activeTokens.set(j.id, j.token));
    worker.on('error', (e) => errors.push(e));
    worker.on('lockRenewalFailed', (ids) => lost.push(...ids));
    worker.on('completed', (j) => completed.push(j.id));

    try {
      await worker.start();
      const [j1, j2] = await Promise.all([
        queue.add('a', { ms: 200 }),
        queue.add('b', { ms: 200 }),
      ]);
      await waitUntil(
        () => activeTokens.has(j1.id) && activeTokens.has(j2.id),
        'both active',
        5_000
      );
      // Force j1 back to waiting on broker to simulate lease loss while j2 continues cleanly!
      await manager.moveActiveToWait(j1.id as never, activeTokens.get(j1.id));
      await waitUntil(() => lost.includes(j1.id), 'lockRenewalFailed emitted for j1', 5_000);
      await waitUntil(() => completed.includes(j2.id), 'j2 completed via TCP', 10_000);
      // Zero spurious ACK errors from AckBatcher for the lock-lost job j1!
      expect(errors).toEqual([]);
    } finally {
      await worker.stop(true);
      await queue.disconnect();
      srv.stop();
      manager.shutdown();
    }
  }, 20_000);

  test('AckBatcher drops items when shouldAbandon flips mid-buffer/mid-retry and fails fast on ClientClosedError', async () => {
    const manager = new QueueManager();
    const srv = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const sentBatches: Array<Record<string, unknown>> = [];
    let phase: 'buffer' | 'retry' | 'closed' = 'buffer';
    let retryAttempts = 0;
    let abandonOnRetry = false;
    let closedAttempts = 0;
    let closeClientOnAck: (() => void) | null = null;

    const proxy = new RealTcpFaultProxy({
      upstreamPort: srv.server.port,
      onRequest(cmd, payload) {
        if (cmd === 'ACKB') {
          if (phase === 'buffer') {
            sentBatches.push(payload);
            return 'forward';
          }
          if (phase === 'retry') {
            retryAttempts++;
            abandonOnRetry = true;
            return 'drop';
          }
          if (phase === 'closed') {
            closedAttempts++;
            closeClientOnAck?.();
            return 'hold';
          }
        }
        return 'forward';
      },
    });

    const pool1 = new TcpConnectionPool({
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 1,
      pingInterval: 0,
    });
    const client2 = new TcpClient({
      host: '127.0.0.1',
      port: proxy.port,
      autoReconnect: true,
      reconnectDelay: 50,
      pingInterval: 0,
    });
    client2.on('error', () => undefined);
    const client3 = new TcpClient({
      host: '127.0.0.1',
      port: proxy.port,
      autoReconnect: false,
      pingInterval: 0,
    });
    client3.on('error', () => undefined);

    const batcher1 = new AckBatcher({ batchSize: 10, interval: 15, embedded: false });
    const batcher2 = new AckBatcher({
      batchSize: 1,
      interval: 5,
      embedded: false,
      retryDelayMs: 15,
    });
    const batcher3 = new AckBatcher({
      batchSize: 1,
      interval: 5,
      embedded: false,
      maxRetries: 5,
      retryDelayMs: 50,
    });

    try {
      await pool1.connect();
      await client2.connect();
      await client3.connect();

      // 1. Mid-buffer abandon: item 1 flips abandoned before 15ms flush; only item 2 is sent in ACKB.
      phase = 'buffer';
      await manager.push('p3-ackb', { data: { k: 1 } });
      await manager.push('p3-ackb', { data: { k: 2 } });
      const d1 = await manager.pullWithLock('p3-ackb', 'w1', 0, 30_000);
      const d2 = await manager.pullWithLock('p3-ackb', 'w1', 0, 30_000);
      batcher1.setTcp(pool1);
      let abandon1 = false;
      const p1 = batcher1.queue(
        String(d1.job!.id),
        'r1',
        d1.token!,
        undefined,
        undefined,
        () => abandon1
      );
      const p2 = batcher1.queue(
        String(d2.job!.id),
        'r2',
        d2.token!,
        undefined,
        undefined,
        () => false
      );
      abandon1 = true;
      expect(await Promise.all([p1, p2])).toEqual([false, true]);
      expect(sentBatches).toHaveLength(1);
      expect(sentBatches[0].cmd).toBe('ACKB');
      expect(sentBatches[0].ids).toEqual([String(d2.job!.id)]);
      expect(await manager.getJobState(d2.job!.id)).toBe('completed');
      expect(await manager.getJobState(d1.job!.id)).toBe('active');
      batcher1.stop();

      // 2. Mid-retry abandon: attempt 1 fails on real TCP drop, item flips abandoned before attempt 2 -> resolves false, 0 extra sends.
      phase = 'retry';
      await manager.push('p3-ackb', { data: { k: 3 } });
      const d3 = await manager.pullWithLock('p3-ackb', 'w1', 0, 30_000);
      batcher2.setTcp(client2);
      expect(
        await batcher2.queue(
          String(d3.job!.id),
          'r',
          d3.token!,
          undefined,
          undefined,
          () => abandonOnRetry
        )
      ).toBe(false);
      expect(retryAttempts).toBe(1);
      batcher2.stop();

      // 3. Real ClientClosedError fails fast in exactly 1 attempt (no exponential backoff retries).
      phase = 'closed';
      await manager.push('p3-ackb', { data: { k: 4 } });
      const d4 = await manager.pullWithLock('p3-ackb', 'w1', 0, 30_000);
      batcher3.setTcp(client3);
      closeClientOnAck = () => client3.close();
      await expect(batcher3.queue(String(d4.job!.id), 'r', d4.token!)).rejects.toBeInstanceOf(
        ClientClosedError
      );
      expect(closedAttempts).toBe(1);
      batcher3.stop();
    } finally {
      batcher1.stop();
      batcher2.stop();
      batcher3.stop();
      client3.close();
      client2.close();
      pool1.close();
      proxy.stop();
      srv.stop();
      manager.shutdown();
    }
  }, 15_000);
});
