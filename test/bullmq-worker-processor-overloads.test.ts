/**
 * BullMQ Parity Block 4:
 * `new Worker(name, string | URL | null | Processor, opts)` overload:
 * - `null` / `undefined` manual mode (`autorun` off, `getNextJob` works, `run()` throws)
 * - `string` path and `file:` `URL` sandboxed thread processor execution & cleanup
 * - validation of non-`file:` URLs and invalid processor values.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { Worker } from '../src/client';
import {
  type CoreE2eHarness,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
} from './docs-guide-support';

let harness: CoreE2eHarness | null = null;
const tempDirs: string[] = [];

afterEach(async () => {
  await closeHarness(harness);
  harness = null;
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function createProcessorFile(source: string): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-worker-overload-'));
  tempDirs.push(dir);
  const filePath = join(dir, 'processor.ts');
  writeFileSync(filePath, source, 'utf8');
  return filePath;
}

describe('Worker constructor processor validation', () => {
  test('rejects non-file URLs, empty strings, and invalid processor types synchronously', () => {
    expect(
      () => new Worker('bad-url', new URL('https://example.com/p.js'), { embedded: true })
    ).toThrow(TypeError);
    expect(() => new Worker('bad-empty', '   ', { embedded: true })).toThrow(TypeError);
    expect(() => new Worker('bad-num', 123 as never, { embedded: true })).toThrow(TypeError);
  });
});

for (const mode of MODES) {
  describe(`BullMQ Worker(name, string | URL | null) overload [${mode}]`, () => {
    test('null and undefined processor enter manual mode cleanly without autorun', async () => {
      harness = await startHarness('worker-overload-manual', mode);
      const queue = harness.queue<{ x: number }>('w-manual-q');
      const wOpts = harness.workerOptions();

      const manualWorker = new Worker<{ x: number }>(queue.name, null, {
        ...wOpts,
        useLocks: true,
      });
      try {
        expect(manualWorker.isRunning()).toBe(false);
        expect(() => manualWorker.run()).toThrow('No process function is defined.');

        const added = await queue.add('manual-item', { x: 7 }, { durable: true });
        const next = await manualWorker.getNextJob('manual-token');
        expect(next).toBeDefined();
        expect(String(next!.id)).toBe(added.id);
        expect(next!.data).toEqual({ x: 7 });

        await expect(manualWorker.processJobManually(next!)).rejects.toThrow(
          'No process function is defined.'
        );
        // resume() on a manual worker must not throw
        expect(() => manualWorker.resume()).not.toThrow();
      } finally {
        await manualWorker.close(true);
      }

      const undefinedWorker = new Worker(queue.name, undefined, wOpts);
      try {
        expect(undefinedWorker.isRunning()).toBe(false);
      } finally {
        await undefinedWorker.close(true);
      }
    }, 20_000);

    test('string path and file:// URL execute sandboxed processor, forward progress/log/errors, and clean up', async () => {
      harness = await startHarness('worker-overload-sandbox', mode);
      const queue = harness.queue<{ value: number; fail?: boolean }, { doubled: number }>(
        'w-sandbox-q'
      );
      const wOpts = harness.workerOptions();

      const procFile = createProcessorFile(`
        export default async function (job: {
          data: { value: number; fail?: boolean };
          updateProgress: (v: number) => void;
          log: (m: string) => void;
        }) {
          job.updateProgress(55);
          job.log('sandboxed-step');
          if (job.data.fail) throw new Error('sandbox-boom');
          return { doubled: job.data.value * 2 };
        }
      `);

      // 1. String path overload
      const strWorker = new Worker<{ value: number; fail?: boolean }, { doubled: number }>(
        queue.name,
        procFile,
        { ...wOpts, concurrency: 2 }
      );
      let completedResult: { doubled: number } | undefined;
      let failedMessage = '';
      strWorker.on('completed', (_job, res) => {
        completedResult = res;
      });
      strWorker.on('failed', (_job, err) => {
        failedMessage = err.message;
      });
      try {
        const okJob = await queue.add('str-run', { value: 21 }, { durable: true });
        await waitForState(queue, okJob.id, 'completed', 15_000);
        expect(completedResult).toEqual({ doubled: 42 });
        const logs = await queue.getJobLogs(okJob.id);
        expect(logs.logs.some((line) => line.includes('sandboxed-step'))).toBe(true);

        const failJob = await queue.add(
          'str-fail',
          { value: 1, fail: true },
          { attempts: 1, durable: true }
        );
        await waitForState(queue, failJob.id, 'failed', 15_000);
        expect(failedMessage).toBe('sandbox-boom');
        expect((await queue.getJob(failJob.id))?.failedReason).toBe('sandbox-boom');

        // Thread remains healthy and reusable after a normal thrown error
        const afterFailJob = await queue.add('str-after-fail', { value: 15 }, { durable: true });
        await waitForState(queue, afterFailJob.id, 'completed', 15_000);
        expect(completedResult).toEqual({ doubled: 30 });
      } finally {
        await strWorker.close();
      }

      // 2. file:// URL overload
      const urlWorker = new Worker<{ value: number }, { doubled: number }>(
        queue.name,
        pathToFileURL(procFile),
        { ...wOpts, concurrency: 1 }
      );
      let urlResult: { doubled: number } | undefined;
      urlWorker.on('completed', (_job, res) => {
        urlResult = res;
      });
      try {
        const urlJob = await queue.add('url-run', { value: 9 }, { durable: true });
        await waitForState(queue, urlJob.id, 'completed', 15_000);
        expect(urlResult).toEqual({ doubled: 18 });
      } finally {
        await urlWorker.close();
      }
    }, 30_000);

    test('sandbox job.fail() cannot corrupt retry attempt 2 and rejected side-effects produce zero unhandledRejection', async () => {
      harness = await startHarness('worker-overload-hardening', mode);
      const queue = harness.queue<
        { kind: 'fail-race' | 'fail-then-throw' | 'stream-order' },
        string
      >('w-sandbox-harden-q');
      const wOpts = harness.workerOptions();

      const procFile = createProcessorFile(`
        export default async function (job: {
          data: { kind: 'fail-race' | 'fail-then-throw' | 'stream-order' };
          attemptsMade: number;
          fail: (err: string) => void;
          stream: (data: unknown, opts?: { event?: string }) => void;
        }) {
          if (job.data.kind === 'fail-race') {
            if (job.attemptsMade === 0) {
              job.fail('explicit-fail-attempt-1');
              await new Promise((r) => setTimeout(r, 80));
              return 'CORRUPTED_FROM_ATTEMPT_1';
            }
            await new Promise((r) => setTimeout(r, 150));
            return 'CLEAN_ATTEMPT_2';
          }
          if (job.data.kind === 'fail-then-throw') {
            job.fail('explicit-before-throw');
            throw new Error('late-throw-should-be-ignored');
          }
          // Invalid reserved event name must not produce unhandledRejection; valid chunks stay ordered
          job.stream('bad', { event: 'done' });
          job.stream('chunk-1');
          job.stream('chunk-2');
          job.stream('chunk-3');
          await new Promise((r) => setTimeout(r, 40));
          return 'streamed';
        }
      `);

      const unhandled: unknown[] = [];
      const onUnhandled = (reason: unknown) => unhandled.push(reason);
      process.on('unhandledRejection', onUnhandled);

      const results = new Map<string, string>();
      const failedReasons = new Map<string, string>();
      const worker = new Worker<{ kind: 'fail-race' | 'fail-then-throw' | 'stream-order' }, string>(
        queue.name,
        procFile,
        { ...wOpts, concurrency: 1 }
      );
      worker.on('completed', (job, res) => results.set(job.id, res));
      worker.on('failed', (job, err) => failedReasons.set(job.id, err.message));

      try {
        const failRaceJob = await queue.add(
          'race',
          { kind: 'fail-race' },
          { attempts: 2, backoff: { type: 'fixed', delay: 10, jitter: 0 }, durable: true }
        );
        await waitForState(queue, failRaceJob.id, 'completed', 15_000);
        expect(results.get(failRaceJob.id)).toBe('CLEAN_ATTEMPT_2');

        const failThenThrowJob = await queue.add(
          'fail-throw',
          { kind: 'fail-then-throw' },
          { attempts: 1, durable: true }
        );
        await waitForState(queue, failThenThrowJob.id, 'failed', 15_000);
        expect(failedReasons.get(failThenThrowJob.id)).toBe('explicit-before-throw');

        const streamJob = await queue.add('stream', { kind: 'stream-order' }, { durable: true });
        await waitForState(queue, streamJob.id, 'completed', 15_000);
        const stream = await queue.getJobStream(streamJob.id);
        expect(stream.chunks.map((c) => c.data)).toEqual(['chunk-1', 'chunk-2', 'chunk-3']);
        expect(unhandled).toEqual([]);
      } finally {
        process.off('unhandledRejection', onUnhandled);
        await worker.close();
      }
    }, 30_000);
  });
}
