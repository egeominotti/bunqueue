/**
 * BullMQ Parity Block 5 — Dynamic-child-before-moveToWaitingChildren & DeduplicationOptions.keepLastIfActive.
 * Covers both embedded/SQLite and real TCP broker modes.
 */
import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import {
  Queue,
  WaitingChildrenError,
  Worker,
  closeAllSharedPools,
  shutdownManager,
} from '../src/client';

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  timeoutMs = 10_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error('Timed out waiting for condition');
}

async function withMode<T>(
  mode: 'embedded' | 'tcp',
  run: (ctx: {
    makeQueue: <D = unknown, R = unknown>(name: string) => Queue<D, R>;
    makeWorker: <D = unknown, R = unknown>(
      name: string,
      proc: ConstructorParameters<typeof Worker<D, R>>[1],
      opts?: ConstructorParameters<typeof Worker<D, R>>[2]
    ) => Worker<D, R>;
  }) => Promise<T>
): Promise<T> {
  shutdownManager();
  closeAllSharedPools();
  const dir = mkdtempSync(join(tmpdir(), `bq-b5-dyn-${mode}-`));
  const dbPath = join(dir, 'q.db');
  let manager: QueueManager | null = null;
  let server: TcpServer | null = null;
  const queues: Queue[] = [];
  const workers: Worker[] = [];
  try {
    if (mode === 'tcp') {
      manager = new QueueManager({ dataPath: dbPath });
      server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    }
    const port = server?.server.port ?? 0;
    return await run({
      makeQueue: <D = unknown, R = unknown>(name: string) => {
        const q = new Queue<D, R>(
          name,
          mode === 'embedded'
            ? { embedded: true, dataPath: dbPath }
            : {
                embedded: false,
                connection: { host: '127.0.0.1', port, poolSize: 2 },
                autoBatch: { enabled: false },
              }
        );
        queues.push(q as Queue);
        return q;
      },
      makeWorker: <D = unknown, R = unknown>(
        name: string,
        proc: ConstructorParameters<typeof Worker<D, R>>[1],
        opts: ConstructorParameters<typeof Worker<D, R>>[2] = {}
      ) => {
        const w = new Worker<D, R>(name, proc, {
          ...(mode === 'embedded'
            ? { embedded: true, dataPath: dbPath }
            : { embedded: false, connection: { host: '127.0.0.1', port, poolSize: 2 } }),
          ...opts,
        });
        workers.push(w as unknown as Worker);
        return w;
      },
    });
  } finally {
    for (const w of workers) await w.close(true).catch(() => {});
    for (const q of queues) await q.disconnect().catch(() => {});
    server?.stop();
    manager?.shutdown();
    closeAllSharedPools();
    shutdownManager();
    rmSync(dir, { recursive: true, force: true });
  }
}

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`BullMQ Parity Block 5: Dynamic children wait & keepLastIfActive (${mode})`, () => {
    test('active parent spawns dynamic child, calls moveToWaitingChildren(token), wakes when child completes, and reads getChildrenValues()', async () => {
      await withMode(mode, async ({ makeQueue, makeWorker }) => {
        const parentQ = makeQueue<{ step: string }, { merged: number }>('b5-parent');
        const childQ = makeQueue<{ x: number }, number>('b5-child');

        let releaseChild!: () => void;
        const childGate = new Promise<void>((r) => {
          releaseChild = r;
        });

        let parentRuns = 0;
        let finalResult: { merged: number } | undefined;

        const childWorker = makeWorker<{ x: number }, number>('b5-child', async (job) => {
          await childGate;
          return job.data.x * 10;
        });

        const parentWorker = makeWorker<{ step: string }, { merged: number }>(
          'b5-parent',
          async (job) => {
            parentRuns++;
            const existing = await job.getChildrenValues<number>();
            if (Object.keys(existing).length === 0) {
              await childQ.add(
                'compute',
                { x: 7 },
                { parent: { id: job.id, queue: parentQ.name } }
              );
              const moved = await job.moveToWaitingChildren(job.token);
              expect(moved).toBe(true);
              throw new WaitingChildrenError();
            }
            const sum = Object.values(existing).reduce((a, b) => a + b, 0);
            finalResult = { merged: sum };
            return finalResult;
          }
        );

        await Promise.all([childWorker.waitUntilReady(), parentWorker.waitUntilReady()]);

        const parentJob = await parentQ.add('orchestrate', { step: 'init' });

        await waitUntil(
          async () => (await parentQ.getJobState(parentJob.id)) === 'waiting-children'
        );
        expect(parentRuns).toBe(1);

        releaseChild();

        await waitUntil(async () => (await parentQ.getJobState(parentJob.id)) === 'completed');
        expect(parentRuns).toBe(2);
        expect(finalResult).toEqual({ merged: 70 });
      });
    });

    test('moveToWaitingChildren returns false when dynamic child already completed before call, and preserves 0-child manual park', async () => {
      await withMode(mode, async ({ makeQueue, makeWorker }) => {
        const parentQ = makeQueue<{ kind: string }>('b5-race-parent');
        const childQ = makeQueue<{ v: number }, number>('b5-race-child');

        const childWorker = makeWorker<{ v: number }, number>('b5-race-child', async (job) => {
          return job.data.v + 1;
        });
        await childWorker.waitUntilReady();

        let raceMovedResult: boolean | undefined;
        let zeroChildMovedResult: boolean | undefined;

        const parentWorker = makeWorker<{ kind: string }>('b5-race-parent', async (job) => {
          if (job.data.kind === 'already-done') {
            const child = await childQ.add(
              'fast-child',
              { v: 5 },
              { parent: { id: job.id, queue: parentQ.name } }
            );
            await waitUntil(async () => (await childQ.getJobState(child.id)) === 'completed');
            raceMovedResult = await job.moveToWaitingChildren(job.token);
            return 'finished-inline';
          }
          // 0-child manual park (zero-breaking-change guarantee)
          zeroChildMovedResult = await job.moveToWaitingChildren(job.token);
          throw new WaitingChildrenError();
        });
        await parentWorker.waitUntilReady();

        const j1 = await parentQ.add('p1', { kind: 'already-done' });
        await waitUntil(async () => (await parentQ.getJobState(j1.id)) === 'completed');
        expect(raceMovedResult).toBe(false);

        const j2 = await parentQ.add('p2', { kind: 'manual-zero' });
        await waitUntil(async () => (await parentQ.getJobState(j2.id)) === 'waiting-children');
        expect(zeroChildMovedResult).toBe(true);
      });
    });

    test('DeduplicationOptions.keepLastIfActive overwrites while active, enqueues latest once on finish, and survives intermediate retry', async () => {
      await withMode(mode, async ({ makeQueue, makeWorker }) => {
        const queue = makeQueue<{ seq: number; failFirst?: boolean }>('b5-keeplast');

        let releaseFirst!: () => void;
        let firstStarted!: () => void;
        const firstGate = new Promise<void>((r) => {
          releaseFirst = r;
        });
        const firstRunning = new Promise<void>((r) => {
          firstStarted = r;
        });

        const processed: number[] = [];
        const worker = makeWorker<{ seq: number; failFirst?: boolean }>(
          'b5-keeplast',
          async (job) => {
            if (job.data.seq === 1) {
              firstStarted();
              await firstGate;
              if (job.data.failFirst && job.attemptsMade === 0) {
                throw new Error('transient');
              }
            }
            processed.push(job.data.seq);
            return job.data.seq;
          },
          { concurrency: 4 }
        );
        await worker.waitUntilReady();

        const first = await queue.add(
          'sync',
          { seq: 1, failFirst: true },
          {
            attempts: 2,
            backoff: { type: 'fixed', delay: 20 },
            deduplication: { id: 'tenant-1', keepLastIfActive: true },
          }
        );
        await firstRunning;

        // Enqueue 2 duplicates while first job is active -> both return first.id; seq=3 overwrites seq=2
        const dup2 = await queue.add(
          'sync',
          { seq: 2 },
          { deduplication: { id: 'tenant-1', keepLastIfActive: true } }
        );
        const dup3 = await queue.add(
          'sync',
          { seq: 3 },
          { deduplication: { id: 'tenant-1', keepLastIfActive: true } }
        );
        expect(dup2.id).toBe(first.id);
        expect(dup3.id).toBe(first.id);

        // Release first job: attempt 1 fails -> retries -> attempt 2 succeeds -> ONLY seq=3 enqueues after terminal completion!
        releaseFirst();

        await waitUntil(() => processed.length >= 2);
        await Bun.sleep(100);
        expect(processed).toEqual([1, 3]);
      });
    });

    test('DeduplicationOptions.keepLastIfActive enqueues stored successor on terminal failure', async () => {
      await withMode(mode, async ({ makeQueue, makeWorker }) => {
        const queue = makeQueue<{ seq: number }>('b5-keeplast-fail');

        let releaseFirst!: () => void;
        let firstStarted!: () => void;
        const firstGate = new Promise<void>((r) => {
          releaseFirst = r;
        });
        const firstRunning = new Promise<void>((r) => {
          firstStarted = r;
        });

        const completed: number[] = [];
        const worker = makeWorker<{ seq: number }>('b5-keeplast-fail', async (job) => {
          if (job.data.seq === 1) {
            firstStarted();
            await firstGate;
            throw new Error('terminal failure');
          }
          completed.push(job.data.seq);
          return job.data.seq;
        });
        await worker.waitUntilReady();

        await queue.add(
          'run',
          { seq: 1 },
          { attempts: 1, deduplication: { id: 'k-fail', keepLastIfActive: true } }
        );
        await firstRunning;

        await queue.add(
          'run',
          { seq: 99 },
          { attempts: 1, deduplication: { id: 'k-fail', keepLastIfActive: true } }
        );
        releaseFirst();

        await waitUntil(() => completed.length === 1);
        expect(completed).toEqual([99]);
      });
    });
  });
}
