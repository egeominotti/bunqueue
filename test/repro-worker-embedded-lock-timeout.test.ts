/**
 * Repro: under shard contention longer than `LOCK_TIMEOUT_MS`, an embedded pull rejects
 * with the `LockTimeoutError` itself (`shared/lockError.ts`), not a broker refusal.
 * `isTransientPullError` recognised only the refusal (TCP), so an embedded Worker or
 * SandboxedWorker without an `error` listener emitted it unconditionally, which ends
 * the process. A lock timeout passes with time: it must be retried with the pull
 * backoff and reported only to an attached listener.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Worker } from '../src/client';
import { SandboxedWorker } from '../src/client/sandboxed';
import { isTransientPullError } from '../src/client/worker/workerPull';
import { shardIndex } from '../src/shared/hash';
import type { RWLock } from '../src/shared/lock';
import {
  LockTimeoutError,
  READ_LOCK_TIMEOUT_MESSAGE,
  WRITE_LOCK_TIMEOUT_MESSAGE,
} from '../src/shared/lockError';
import { configureLockTimeoutMs, lockTimeoutMs } from '../src/shared/lockTimeout';
import { closeHarness, startHarness, waitUntil, type CoreE2eHarness } from './docs-guide-support';

const LOCK_TIMEOUTS = [
  new LockTimeoutError(),
  new LockTimeoutError(READ_LOCK_TIMEOUT_MESSAGE),
  new LockTimeoutError(WRITE_LOCK_TIMEOUT_MESSAGE),
];

let harness: CoreE2eHarness | null = null;
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  await closeHarness(harness);
  harness = null;
});

function withShortLockTimeout(ms: number): void {
  const previous = lockTimeoutMs();
  configureLockTimeoutMs(ms);
  cleanups.push(() => configureLockTimeoutMs(previous));
}

function captureUnhandled(): { count: () => number; restore: () => void } {
  let unhandled = 0;
  const onRejection = () => {
    unhandled++;
  };
  const onException = () => {
    unhandled++;
  };
  process.on('unhandledRejection', onRejection);
  process.on('uncaughtException', onException);
  return {
    count: () => unhandled,
    restore: () => {
      process.off('unhandledRejection', onRejection);
      process.off('uncaughtException', onException);
    },
  };
}

function captureConsoleError(): { lines: string[]; restore: () => void } {
  const lines: string[] = [];
  const original = console.error;
  console.error = (...args: unknown[]) => {
    lines.push(String(args[0]));
  };
  return {
    lines,
    restore: () => {
      console.error = original;
    },
  };
}

async function holdShardWriteLock(manager: QueueManager, queueName: string): Promise<() => void> {
  const shardLocks = (manager as unknown as { shardLocks: RWLock[] }).shardLocks;
  const guard = await shardLocks[shardIndex(queueName)].acquireWrite();
  let released = false;
  const release = () => {
    if (released) return;
    released = true;
    guard.release();
  };
  cleanups.push(release);
  return release;
}

describe('an embedded lock timeout is a transient pull error', () => {
  test.each(LOCK_TIMEOUTS.map((error) => [error.message, error] as const))(
    'a thrown LockTimeoutError (%p) is transient',
    (_message, error) => {
      expect(isTransientPullError(error)).toBe(true);
    }
  );

  test('an embedded Worker without an error listener survives lock timeouts', async () => {
    harness = await startHarness('worker-embedded-lock-timeout', 'embedded');
    withShortLockTimeout(25);
    const queue = harness.queue('lock-timeout');
    const job = await queue.add('job', {});

    const worker = new Worker(
      queue.name,
      async () => 'done',
      harness.workerOptions({ autorun: false, heartbeatInterval: 0, skipStalledCheck: true })
    );
    harness.addCleanup(() => worker.close(true));
    let completed = 0;
    worker.on('completed', () => completed++);

    const unhandled = captureUnhandled();
    cleanups.push(unhandled.restore);
    const consoleErr = captureConsoleError();
    cleanups.push(consoleErr.restore);

    const manager = harness.brokerManager();
    const releaseLock = await holdShardWriteLock(manager, queue.name);
    worker.run();

    // Confirm real shard write-lock contention throws LockTimeoutError on embedded pulls.
    await expect(manager.pullWithLock(queue.name, 'probe-worker', 0)).rejects.toThrow(
      LockTimeoutError
    );
    await Bun.sleep(200);
    expect(completed).toBe(0);

    releaseLock();
    await waitUntil(() => completed === 1, 'the job to complete after the lock timeouts', 3_000);

    expect(unhandled.count()).toBe(0);
    expect(consoleErr.lines.filter((line) => line.includes(queue.name))).toEqual([]);
    expect(await queue.getJobState(job.id)).toBe('completed');
  });

  test('an embedded SandboxedWorker without an error listener survives lock timeouts', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bunqueue-sandboxed-lock-timeout-'));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    const processor = join(dir, 'processor.ts');
    writeFileSync(processor, 'export default async () => "ok";\n');

    withShortLockTimeout(25);
    const manager = new QueueManager();
    cleanups.push(() => manager.shutdown());
    const queueName = 'sandboxed-lock-timeout';
    const job = await manager.push(queueName, { data: { n: 1 } });

    const worker = new SandboxedWorker(queueName, {
      manager,
      processor,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));
    let completed = 0;
    worker.on('completed', () => completed++);

    const unhandled = captureUnhandled();
    cleanups.push(unhandled.restore);
    const consoleErr = captureConsoleError();
    cleanups.push(consoleErr.restore);

    const releaseLock = await holdShardWriteLock(manager, queueName);
    await worker.start();

    // Confirm real shard contention throws LockTimeoutError while the worker's pull loop runs.
    await expect(manager.pullWithLock(queueName, 'probe-sandboxed', 0)).rejects.toThrow(
      LockTimeoutError
    );
    await Bun.sleep(200);
    expect(completed).toBe(0);

    releaseLock();
    await waitUntil(
      () => completed === 1,
      'sandboxed worker to complete the job after lock timeouts',
      3_000
    );

    expect(unhandled.count()).toBe(0);
    expect(consoleErr.lines.filter((line) => line.includes(queueName))).toEqual([]);
    expect(await manager.getJobState(job.id)).toBe('completed');
  });
});
