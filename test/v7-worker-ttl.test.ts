import { afterEach, describe, expect, test } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SandboxedWorker, Worker, type JobTtlMap } from '../src/client';
import { MAX_JOB_DURATION_MS } from '../src/domain/job/optionBounds';
import {
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
  type CoreE2eHarness,
} from './docs-guide-support';

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bq-v7-ttl-${prefix}-`));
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

describe('WorkerOptions.ttl & SandboxedWorkerOptions.ttl validation', () => {
  const invalidTtls: Array<[string, unknown]> = [
    ['zero', 0],
    ['negative zero', -0],
    ['negative number', -5],
    ['NaN', Number.NaN],
    ['Infinity', Number.POSITIVE_INFINITY],
    ['-Infinity', Number.NEGATIVE_INFINITY],
    ['above MAX_JOB_DURATION_MS', MAX_JOB_DURATION_MS + 1],
    ['null', null],
    ['numeric string', '50'],
    ['boolean', true],
    ['array', []],
    ['Date instance', new Date()],
    ['map with 0', { a: 0 }],
    ['map with -1', { a: -1 }],
    ['map with NaN', { a: Number.NaN }],
    ['map with Infinity', { a: Number.POSITIVE_INFINITY }],
    ['map with -Infinity', { a: Number.NEGATIVE_INFINITY }],
    ['map with above MAX_JOB_DURATION_MS', { a: MAX_JOB_DURATION_MS + 1 }],
    ['map with numeric string', { a: '50' }],
    ['map with null', { a: null }],
    ['map with undefined', { a: undefined }],
  ];

  for (const [label, invalid] of invalidTtls) {
    test(`Worker rejects invalid ttl (${label})`, () => {
      expect(
        () =>
          new Worker('ttl-invalid-w', async () => 'ok', {
            autorun: false,
            embedded: true,
            ttl: invalid as number | JobTtlMap,
          })
      ).toThrow();
    });

    test(`SandboxedWorker rejects invalid ttl (${label})`, () => {
      const dir = makeTempDir('invalid-sw');
      const proc = writeProcessor(dir, 'noop.ts', `export default async () => 'ok';`);
      expect(
        () =>
          new SandboxedWorker('ttl-invalid-sw', {
            processor: proc,
            embedded: true,
            ttl: invalid as number | JobTtlMap,
          })
      ).toThrow();
    });
  }

  test('Worker and SandboxedWorker accept valid scalar and JobTtlMap values and defensively clone map', async () => {
    const harness = await startHarness('ttl-clone', 'embedded');
    const dir = makeTempDir('clone-sw');
    const proc = writeProcessor(
      dir,
      'proc.ts',
      `export default async (job: any, ctx: { signal: AbortSignal }) => {
        return await new Promise((resolve, reject) => {
          const t = setTimeout(() => resolve('done:' + job.name), job.data.ms);
          ctx.signal.addEventListener('abort', () => {
            clearTimeout(t);
            reject(ctx.signal.reason instanceof Error ? ctx.signal.reason : new Error(String(ctx.signal.reason)));
          }, { once: true });
        });
      };`
    );
    let w: Worker<{ ms: number }, string> | undefined;
    let sw: SandboxedWorker | undefined;
    try {
      const qW = harness.queue<{ ms: number }>('ttl-clone-w');
      const workerMap: JobTtlMap = { fast: 70 };
      w = new Worker<{ ms: number }, string>(
        qW.name,
        async (job, ctx) =>
          await new Promise<string>((resolve, reject) => {
            const t = setTimeout(() => resolve(`done:${job.name}`), job.data.ms);
            ctx?.signal.addEventListener(
              'abort',
              () => {
                clearTimeout(t);
                reject(ctx.signal.reason);
              },
              { once: true }
            );
          }),
        { embedded: true, concurrency: 2, ttl: workerMap }
      );
      // Mutate caller's map after construction: must NOT affect running worker!
      workerMap.fast = 60_000;
      workerMap.other = 10;

      const jFast = await qW.add('fast', { ms: 250 }, { attempts: 1 });
      const jOther = await qW.add('other', { ms: 90 }, { attempts: 1 });
      const jToString = await qW.add('toString', { ms: 90 }, { attempts: 1 });
      const jCtor = await qW.add('constructor', { ms: 90 }, { attempts: 1 });

      await waitForState(qW, jFast.id, 'failed', 5_000);
      await waitForState(qW, jOther.id, 'completed', 5_000);
      await waitForState(qW, jToString.id, 'completed', 5_000);
      await waitForState(qW, jCtor.id, 'completed', 5_000);
      expect((await qW.getJob(jFast.id))?.failedReason).toContain('exceeded worker TTL of 70ms');

      const qSw = harness.queue<{ ms: number }>('ttl-clone-sw');
      const swMap: JobTtlMap = { fast: 70 };
      sw = new SandboxedWorker(qSw.name, {
        processor: proc,
        concurrency: 2,
        ttl: swMap,
      });
      // Mutate caller's map after construction: must NOT affect SandboxedWorker!
      swMap.fast = 60_000;
      swMap.other = 10;
      await sw.start();

      const sFast = await qSw.add('fast', { ms: 250 }, { attempts: 1 });
      const sOther = await qSw.add('other', { ms: 90 }, { attempts: 1 });
      const sToString = await qSw.add('toString', { ms: 90 }, { attempts: 1 });
      const sCtor = await qSw.add('constructor', { ms: 90 }, { attempts: 1 });

      await waitForState(qSw, sFast.id, 'failed', 5_000);
      await waitForState(qSw, sOther.id, 'completed', 5_000);
      await waitForState(qSw, sToString.id, 'completed', 5_000);
      await waitForState(qSw, sCtor.id, 'completed', 5_000);
      expect((await qSw.getJob(sFast.id))?.failedReason).toContain('exceeded worker TTL of 70ms');
      expect(sw.getStats().restarts).toBe(0);
    } finally {
      await w?.close(true);
      await sw?.stop(true);
      await closeHarness(harness);
    }
  }, 20_000);
});

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`WorkerOptions.ttl [${mode}]`, () => {
    let harness: CoreE2eHarness | null = null;
    let worker: Worker<any, any> | undefined;
    let sandboxWorker: SandboxedWorker | undefined;

    afterEach(async () => {
      try {
        await worker?.close(true);
        await sandboxWorker?.stop(true);
      } finally {
        worker = undefined;
        sandboxWorker = undefined;
        await closeHarness(harness);
        harness = null;
      }
    });

    test('global ttl: 120 aborts slow Promise processor, fails delivery, and succeeds on retry', async () => {
      harness = await startHarness('ttl-promise', mode);
      const q = harness.queue<{ ok: boolean }>('ttl-promise');
      const failedMessages: string[] = [];
      let attempts = 0;

      worker = new Worker<{ ok: boolean }, string>(
        q.name,
        async (job, ctx) => {
          attempts++;
          if (job.attemptsMade === 0) {
            return await new Promise<string>((resolve, reject) => {
              const t = setTimeout(() => resolve('too-slow'), 5_000);
              ctx?.signal.addEventListener(
                'abort',
                () => {
                  clearTimeout(t);
                  reject(ctx.signal.reason);
                },
                { once: true }
              );
            });
          }
          return 'attempt2-ok';
        },
        {
          concurrency: 1,
          ttl: 120,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );
      worker.on('failed', (_j, err) => failedMessages.push(err.message));

      const started = performance.now();
      const added = await q.add('slow-promise', { ok: true }, { attempts: 2, backoff: 10 });
      await waitForState(q, added.id, 'completed', 10_000);
      const elapsed = performance.now() - started;
      await waitUntil(() => failedMessages.length >= 1, 'worker failed event for attempt 1', 5_000);

      expect(attempts).toBe(2);
      expect(failedMessages).toHaveLength(1);
      expect(failedMessages[0]).toContain('exceeded worker TTL of 120ms');
      expect(elapsed).toBeLessThan(3_000);
      expect((await q.getJob(added.id))?.returnvalue).toBe('attempt2-ok');
    }, 15_000);

    test('global ttl: 120 unsubscribes Observable, drains last checkpoint before FAIL, and resumes from job.returnvalue on attempt 2', async () => {
      harness = await startHarness('ttl-obs-resume', mode);
      const q = harness.queue<{ kind: string }>('ttl-obs-resume');
      const resumes: Array<{ attempt: number; initial: unknown }> = [];
      const failedMessages: string[] = [];
      let unsubCount = 0;
      let completedValue: unknown;
      let completedFired = false;

      worker = new Worker<{ kind: string }, string>(
        q.name,
        (job) => ({
          subscribe(observer) {
            resumes.push({ attempt: job.attemptsMade, initial: job.returnvalue });
            let timer: ReturnType<typeof setTimeout> | undefined;
            if (job.attemptsMade === 0) {
              observer.next('step1');
              observer.next('step2');
              // Hang past worker TTL (120ms); TTL abort must invoke unsubscribe() and drain step2!
              timer = setTimeout(() => {
                observer.next('never-reached');
                observer.complete();
              }, 5_000);
            } else {
              observer.next(`${String(job.returnvalue)}->step3`);
              observer.complete();
            }
            return () => {
              unsubCount++;
              if (timer !== undefined) clearTimeout(timer);
            };
          },
        }),
        {
          concurrency: 1,
          ttl: 120,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );
      worker.on('failed', (_j, err) => failedMessages.push(err.message));
      worker.on('completed', (_j, res) => {
        completedValue = res;
        completedFired = true;
      });

      const added = await q.add('obs-ttl', { kind: 'checkpoint' }, { attempts: 3, backoff: 10 });
      await waitForState(q, added.id, 'completed', 10_000);
      await waitUntil(
        () => completedFired && failedMessages.length >= 1,
        'worker failed and completed events',
        5_000
      );

      expect(resumes).toEqual([
        { attempt: 0, initial: undefined },
        { attempt: 1, initial: 'step2' },
      ]);
      expect(unsubCount).toBe(2);
      expect(failedMessages).toHaveLength(1);
      expect(failedMessages[0]).toContain('exceeded worker TTL of 120ms');
      expect(completedValue).toBe('step2->step3');
      expect((await q.getJob(added.id))?.returnvalue).toBe('step2->step3');
    }, 15_000);

    test('non-cooperative Promise ignoring signal and resolving after ttl fails with TTL error instead of falsely ACKing', async () => {
      harness = await startHarness('ttl-noncoop', mode);
      const q = harness.queue<{ ok: boolean }>('ttl-noncoop');
      const completed: string[] = [];
      const failed: string[] = [];

      worker = new Worker<{ ok: boolean }, string>(
        q.name,
        async () => {
          // Deliberately ignore ctx.signal and resolve AFTER ttl (60ms) fires
          await Bun.sleep(160);
          return 'must-not-ack';
        },
        {
          concurrency: 1,
          ttl: 60,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );
      worker.on('completed', (j) => completed.push(j.id));
      worker.on('failed', (_j, err) => failed.push(err.message));

      const added = await q.add('noncoop', { ok: true }, { attempts: 1 });
      await waitForState(q, added.id, 'failed', 10_000);
      await waitUntil(() => failed.length >= 1, 'worker failed event for noncoop job', 5_000);

      expect(completed).toEqual([]);
      expect(failed).toHaveLength(1);
      expect(failed[0]).toContain('exceeded worker TTL of 60ms');
      const stored = await q.getJob(added.id);
      expect(stored?.failedReason).toContain('exceeded worker TTL of 60ms');
    }, 15_000);

    test('per-name ttl: { fast: 80, slow: 500 } aborts fast while allowing slow and unmapped jobs to complete', async () => {
      harness = await startHarness('ttl-per-name', mode);
      const q = harness.queue<{ ms: number }>('ttl-per-name');
      const ttlMap: JobTtlMap = { fast: 80, slow: 500 };

      worker = new Worker<{ ms: number }, string>(
        q.name,
        async (job, ctx) =>
          await new Promise<string>((resolve, reject) => {
            const t = setTimeout(() => resolve(`ok:${job.name}`), job.data.ms);
            ctx?.signal.addEventListener(
              'abort',
              () => {
                clearTimeout(t);
                reject(ctx.signal.reason);
              },
              { once: true }
            );
          }),
        {
          concurrency: 3,
          ttl: ttlMap,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );

      const jFast = await q.add('fast', { ms: 300 }, { attempts: 1 });
      const jSlow = await q.add('slow', { ms: 180 }, { attempts: 1 });
      const jUnmapped = await q.add('unmapped', { ms: 180 }, { attempts: 1 });

      await Promise.all([
        waitForState(q, jFast.id, 'failed', 10_000),
        waitForState(q, jSlow.id, 'completed', 10_000),
        waitForState(q, jUnmapped.id, 'completed', 10_000),
      ]);

      expect((await q.getJob(jFast.id))?.failedReason).toContain('exceeded worker TTL of 80ms');
      expect((await q.getJob(jSlow.id))?.returnvalue).toBe('ok:slow');
      expect((await q.getJob(jUnmapped.id))?.returnvalue).toBe('ok:unmapped');
    }, 15_000);

    test('interaction with job.timeout: smaller of job.timeout and worker.ttl wins cleanly', async () => {
      harness = await startHarness('ttl-vs-timeout', mode);
      const q = harness.queue<{ ms: number }>('ttl-vs-timeout');
      const abortReasons = new Map<string, string>();

      worker = new Worker<{ ms: number }, string>(
        q.name,
        async (job, ctx) =>
          await new Promise<string>((resolve, reject) => {
            const t = setTimeout(() => resolve('too-late'), job.data.ms);
            ctx?.signal.addEventListener(
              'abort',
              () => {
                clearTimeout(t);
                const reason =
                  ctx.signal.reason instanceof Error
                    ? ctx.signal.reason.message
                    : String(ctx.signal.reason);
                abortReasons.set(job.id, reason);
                reject(ctx.signal.reason);
              },
              { once: true }
            );
          }),
        {
          concurrency: 2,
          ttl: { ttlWins: 80, timeoutWins: 1_500 },
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );

      // worker.ttl (80ms) < job.timeout (1500ms) -> worker TTL wins
      const jTtlWins = await q.add('ttlWins', { ms: 3_000 }, { attempts: 1, timeout: 1_500 });
      // job.timeout (80ms) < worker.ttl (1500ms) -> broker job.timeout wins
      const jTimeoutWins = await q.add('timeoutWins', { ms: 3_000 }, { attempts: 1, timeout: 80 });

      await Promise.all([
        waitForState(q, jTtlWins.id, 'failed', 10_000),
        waitForState(q, jTimeoutWins.id, 'failed', 10_000),
      ]);

      expect(abortReasons.get(jTtlWins.id)).toContain('exceeded worker TTL of 80ms');
      expect((await q.getJob(jTtlWins.id))?.failedReason).toContain('exceeded worker TTL of 80ms');

      await waitUntil(
        () => abortReasons.has(jTimeoutWins.id),
        'job timeout abort signal delivered to processor',
        5_000
      );
      expect(abortReasons.get(jTimeoutWins.id)).toContain('timed out after 80ms');
      expect((await q.getJob(jTimeoutWins.id))?.failedReason).toBe('Job timeout exceeded');
    }, 15_000);

    test('SandboxedWorker enforces global ttl: cooperatively unsubscribes Observable, preserves checkpoint on retry without killing thread', async () => {
      harness = await startHarness('ttl-sw-obs', mode);
      const dir = makeTempDir(`sw-obs-${mode}`);
      const unsubFile = join(dir, 'unsub.log');
      const proc = writeProcessor(
        dir,
        'sw-obs-ttl.ts',
        `import { appendFileSync } from 'node:fs';
        export default (job: any) => ({
          subscribe(observer: any) {
            let timer: any;
            if (job.attemptsMade === 0) {
              observer.next('sbx-step1');
              observer.next('sbx-step2');
              timer = setTimeout(() => {
                observer.next('should-not-emit');
                observer.complete();
              }, 5_000);
            } else {
              if (job.returnvalue !== 'sbx-step2') {
                observer.error(new Error('expected sbx-step2, got ' + JSON.stringify(job.returnvalue)));
                return;
              }
              observer.next('sbx-step3');
              observer.complete();
            }
            return () => {
              appendFileSync(${JSON.stringify(unsubFile)}, 'u');
              if (timer !== undefined) clearTimeout(timer);
            };
          },
        });`
      );

      const q = harness.queue<{ ok: boolean }>('ttl-sw-obs');
      const failedReasons: string[] = [];
      let completedVal: unknown;
      let completedFired = false;

      sandboxWorker = new SandboxedWorker(q.name, {
        processor: proc,
        concurrency: 1,
        ttl: 120,
        ...(mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      sandboxWorker.on('failed', (_j, err) => failedReasons.push(err.message));
      sandboxWorker.on('completed', (_j, res) => {
        completedVal = res;
        completedFired = true;
      });
      await sandboxWorker.start();

      const added = await q.add('obs-job', { ok: true }, { attempts: 3, backoff: 10 });
      await waitForState(q, added.id, 'completed', 10_000);
      await waitUntil(
        () => completedFired && failedReasons.length >= 1,
        'sandboxed worker failed and completed events',
        5_000
      );

      expect(failedReasons).toHaveLength(1);
      expect(failedReasons[0]).toContain('exceeded worker TTL of 120ms');
      expect(completedVal).toBe('sbx-step3');
      expect((await q.getJob(added.id))?.returnvalue).toBe('sbx-step3');
      expect(existsSync(unsubFile) ? readFileSync(unsubFile, 'utf8') : '').toBe('uu');
      // Healthy thread must NOT have been killed or respawned!
      expect(sandboxWorker.getStats().restarts).toBe(0);
    }, 15_000);

    test('SandboxedWorker enforces JobTtlMap, fails late non-cooperative results, and terminates truly hung CPU loops after grace', async () => {
      harness = await startHarness('ttl-sw-map-hang', mode);
      const dir = makeTempDir(`sw-map-${mode}`);
      const proc = writeProcessor(
        dir,
        'sw-map-hang.ts',
        `export default async (job: any, ctx: { signal: AbortSignal }) => {
          if (job.data.mode === 'hang') {
            // Truly unresponsive synchronous CPU loop
            const end = Date.now() + 60_000;
            while (Date.now() < end) {}
            return 'never';
          }
          if (job.data.mode === 'noncoop') {
            // Ignores abort signal and resolves after TTL (70ms) within grace window
            await Bun.sleep(150);
            return 'late-noncoop-result';
          }
          return await new Promise((resolve, reject) => {
            const t = setTimeout(() => resolve('ok:' + job.name), job.data.ms);
            ctx.signal.addEventListener('abort', () => {
              clearTimeout(t);
              reject(ctx.signal.reason instanceof Error ? ctx.signal.reason : new Error(String(ctx.signal.reason)));
            }, { once: true });
          });
        };`
      );

      const q = harness.queue<{ mode?: string; ms?: number }>('ttl-sw-map-hang');
      const completedIds: string[] = [];
      const failedById = new Map<string, string>();

      sandboxWorker = new SandboxedWorker(q.name, {
        processor: proc,
        concurrency: 2,
        killGraceMs: 250,
        ttl: { fast: 80, slow: 500, noncoop: 70, hung: 80 },
        ...(mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      sandboxWorker.on('completed', (j) => completedIds.push(j.id));
      sandboxWorker.on('failed', (j, err) => failedById.set(j.id, err.message));
      await sandboxWorker.start();

      // 1. Per-name map + unmapped + non-cooperative late result (no thread kills!)
      const jFast = await q.add('fast', { ms: 300 }, { attempts: 1 });
      const jSlow = await q.add('slow', { ms: 160 }, { attempts: 1 });
      const jUnmapped = await q.add('unmapped', { ms: 160 }, { attempts: 1 });
      const jNonCoop = await q.add('noncoop', { mode: 'noncoop' }, { attempts: 1 });

      await Promise.all([
        waitForState(q, jFast.id, 'failed', 10_000),
        waitForState(q, jSlow.id, 'completed', 10_000),
        waitForState(q, jUnmapped.id, 'completed', 10_000),
        waitForState(q, jNonCoop.id, 'failed', 10_000),
      ]);
      await waitUntil(
        () =>
          failedById.has(jFast.id) &&
          failedById.has(jNonCoop.id) &&
          completedIds.includes(jSlow.id) &&
          completedIds.includes(jUnmapped.id),
        'sandboxed worker failed and completed events for batch 1',
        5_000
      );

      expect(failedById.get(jFast.id)).toContain('exceeded worker TTL of 80ms');
      expect(failedById.get(jNonCoop.id)).toContain('exceeded worker TTL of 70ms');
      expect(completedIds).not.toContain(jNonCoop.id);
      expect((await q.getJob(jSlow.id))?.returnvalue).toBe('ok:slow');
      expect((await q.getJob(jUnmapped.id))?.returnvalue).toBe('ok:unmapped');
      expect(sandboxWorker.getStats().restarts).toBe(0);

      // 2. Truly hung CPU loop: grace timer fires hard termination, fails with TTL error, respawns slot
      const jHung = await q.add('hung', { mode: 'hang' }, { attempts: 1 });
      await waitForState(q, jHung.id, 'failed', 10_000);
      await waitUntil(
        () => failedById.has(jHung.id),
        'sandboxed worker failed event for hung job',
        5_000
      );
      expect(failedById.get(jHung.id)).toContain('exceeded worker TTL of 80ms');
      await waitUntil(
        () => sandboxWorker!.getStats().restarts >= 1,
        'slot respawned after hang',
        5_000
      );

      // Subsequent healthy job runs cleanly on the respawned pool!
      const jAfterHang = await q.add('slow', { ms: 30 }, { attempts: 1 });
      await waitForState(q, jAfterHang.id, 'completed', 10_000);
      expect((await q.getJob(jAfterHang.id))?.returnvalue).toBe('ok:slow');
    }, 20_000);
  });
}

describe('WorkerOptions.ttl edge cases: BatchExecution, manual processing, and SandboxedWorker timeout precedence', () => {
  test('BatchExecution honors per-name ttl for Observable checkpoint resume and non-cooperative members', async () => {
    const harness = await startHarness('ttl-batch', 'embedded');
    const q = harness.queue<{ kind: string }>('ttl-batch');
    let worker: Worker<{ kind: string }, string> | undefined;
    try {
      // 1. Observable batch aborted by fast member's TTL, checkpoints drained, resumes on attempt 2
      const resumes: unknown[] = [];
      let unsubs = 0;
      worker = new Worker<{ kind: string }, string>(
        q.name,
        (leader) => ({
          subscribe(observer) {
            const members = leader.getBatch?.() ?? [leader];
            resumes.push(members.map((m) => m.returnvalue));
            let timer: ReturnType<typeof setTimeout> | undefined;
            if (leader.attemptsMade === 0) {
              observer.next('batch-ckpt');
              timer = setTimeout(() => {
                observer.next('never');
                observer.complete();
              }, 5_000);
            } else {
              observer.next('batch-final');
              observer.complete();
            }
            return () => {
              unsubs++;
              if (timer !== undefined) clearTimeout(timer);
            };
          },
        }),
        {
          embedded: true,
          concurrency: 1,
          batch: { size: 2, minSize: 2, timeout: 100 },
          ttl: { fast: 80, slow: 1_000 },
        }
      );

      const b1 = await q.add('fast', { kind: 'obs' }, { attempts: 3, backoff: 10 });
      const b2 = await q.add('slow', { kind: 'obs' }, { attempts: 3, backoff: 10 });
      await waitForState(q, b1.id, 'completed', 10_000);
      await waitForState(q, b2.id, 'completed', 10_000);

      expect(unsubs).toBe(2);
      expect(resumes).toEqual([
        [undefined, undefined],
        ['batch-ckpt', 'batch-ckpt'],
      ]);
      expect((await q.getJob(b1.id))?.returnvalue).toBe('batch-final');
      expect((await q.getJob(b2.id))?.returnvalue).toBe('batch-final');

      // 2. Non-cooperative Promise batch: fast member (80ms) fails with TTL while slow member (500ms) completes!
      await worker.close(true);
      const q2 = harness.queue<{ kind: string }>('ttl-batch-noncoop');
      worker = new Worker<{ kind: string }, string>(
        q2.name,
        async () => {
          await Bun.sleep(160);
          return 'batch-noncoop-ok';
        },
        {
          embedded: true,
          concurrency: 1,
          batch: { size: 2, minSize: 2, timeout: 100 },
          ttl: { fast: 60, slow: 500 },
        }
      );

      const n1 = await q2.add('fast', { kind: 'nc' }, { attempts: 1 });
      const n2 = await q2.add('slow', { kind: 'nc' }, { attempts: 1 });
      await Promise.all([
        waitForState(q2, n1.id, 'failed', 10_000),
        waitForState(q2, n2.id, 'completed', 10_000),
      ]);
      expect((await q2.getJob(n1.id))?.failedReason).toContain('exceeded worker TTL of 60ms');
      expect((await q2.getJob(n2.id))?.returnvalue).toBe('batch-noncoop-ok');
    } finally {
      await worker?.close(true);
      await closeHarness(harness);
    }
  }, 15_000);

  test('Worker.processJobManually honors WorkerOptions.ttl', async () => {
    const harness = await startHarness('ttl-manual', 'embedded');
    const q = harness.queue<{ ok: boolean }>('ttl-manual');
    const worker = new Worker<{ ok: boolean }, string>(
      q.name,
      async () => {
        await Bun.sleep(160);
        return 'manual-late';
      },
      { embedded: true, autorun: false, ttl: 60 }
    );
    try {
      const added = await q.add('manual-job', { ok: true }, { attempts: 1 });
      const next = await worker.getNextJob();
      expect(next).toBeDefined();
      await worker.processJobManually(next!);
      await waitForState(q, added.id, 'failed', 5_000);
      expect((await q.getJob(added.id))?.failedReason).toContain('exceeded worker TTL of 60ms');
    } finally {
      await worker.close(true);
      await closeHarness(harness);
    }
  }, 15_000);

  test('SandboxedWorker: smaller of job.timeout/options.timeout and options.ttl wins cleanly', async () => {
    const harness = await startHarness('ttl-sw-timeout', 'embedded');
    const dir = makeTempDir('sw-timeout');
    const proc = writeProcessor(
      dir,
      'sw-to.ts',
      `export default async (job: any, ctx: { signal: AbortSignal }) => {
        return await new Promise((resolve, reject) => {
          const t = setTimeout(() => resolve('late'), 5_000);
          ctx.signal.addEventListener('abort', () => {
            clearTimeout(t);
            reject(ctx.signal.reason instanceof Error ? ctx.signal.reason : new Error(String(ctx.signal.reason)));
          }, { once: true });
        });
      };`
    );
    const q = harness.queue<{ ok: boolean }>('ttl-sw-timeout');
    const qOpt = harness.queue<{ ok: boolean }>('ttl-sw-opt-timeout');
    const failedById = new Map<string, string>();
    const sw = new SandboxedWorker(q.name, {
      processor: proc,
      concurrency: 2,
      timeout: 5_000,
      ttl: { ttlWins: 80, timeoutWins: 2_000 },
    });
    const swOpt = new SandboxedWorker(qOpt.name, {
      processor: proc,
      concurrency: 1,
      timeout: 80,
      ttl: 2_000,
    });
    sw.on('failed', (j, err) => failedById.set(j.id, err.message));
    swOpt.on('failed', (j, err) => failedById.set(j.id, err.message));
    try {
      await Promise.all([sw.start(), swOpt.start()]);
      const jTtl = await q.add('ttlWins', { ok: true }, { attempts: 1, timeout: 2_000 });
      const jTo = await q.add('timeoutWins', { ok: true }, { attempts: 1, timeout: 80 });
      const jOptTo = await qOpt.add('optTimeoutWins', { ok: true }, { attempts: 1 });
      await Promise.all([
        waitForState(q, jTtl.id, 'failed', 10_000),
        waitForState(q, jTo.id, 'failed', 10_000),
        waitForState(qOpt, jOptTo.id, 'failed', 10_000),
      ]);
      await waitUntil(
        () => failedById.has(jTtl.id) && failedById.has(jOptTo.id),
        'sandboxed worker failed events for jTtl and jOptTo',
        5_000
      );
      // 1. worker.ttl (80ms) < job.timeout (2000ms) -> worker TTL wins
      expect(failedById.get(jTtl.id)).toContain('exceeded worker TTL of 80ms');
      // 2. job.timeout (80ms) < worker.ttl (2000ms) -> timeout wins (either broker or sandbox timer at 80ms)
      const jToReason = (await q.getJob(jTo.id))?.failedReason ?? '';
      expect(jToReason).toMatch(/Job (timeout exceeded|timed out after 80ms)/);
      expect(jToReason).not.toContain('worker TTL');
      // 3. options.timeout (80ms) < options.ttl (2000ms) -> SandboxedWorker timeout wins
      expect(failedById.get(jOptTo.id)).toContain('Job timed out after 80ms');
    } finally {
      await Promise.all([sw.stop(true), swOpt.stop(true)]);
      await closeHarness(harness);
    }
  }, 15_000);

  test('SandboxedWorker preserves worker TTL error when options.timeout fires inside TTL grace window on a hung loop', async () => {
    const harness = await startHarness('ttl-sw-grace-timeout', 'embedded');
    const dir = makeTempDir('sw-grace-timeout');
    const proc = writeProcessor(
      dir,
      'sw-hang-grace.ts',
      `export default async () => {
        const end = Date.now() + 60_000;
        while (Date.now() < end) {}
        return 'never';
      };`
    );
    const q = harness.queue<{ ok: boolean }>('ttl-sw-grace-timeout');
    const failedMessages: string[] = [];
    const sw = new SandboxedWorker(q.name, {
      processor: proc,
      concurrency: 1,
      ttl: 100,
      timeout: 200,
      killGraceMs: 250,
    });
    sw.on('failed', (_j, err) => failedMessages.push(err.message));
    try {
      await sw.start();
      const added = await q.add('hung-in-grace', { ok: true }, { attempts: 1 });
      await waitForState(q, added.id, 'failed', 10_000);
      await waitUntil(
        () => failedMessages.length >= 1,
        'sandboxed worker failed event for hung-in-grace job',
        5_000
      );

      expect(failedMessages).toHaveLength(1);
      expect(failedMessages[0]).toContain('exceeded worker TTL of 100ms');
      expect(failedMessages[0]).not.toContain('Job timed out after 200ms');
      const stored = await q.getJob(added.id);
      expect(stored?.failedReason).toContain('exceeded worker TTL of 100ms');
      await waitUntil(
        () => sw.getStats().restarts >= 1,
        'slot respawned after timeout kill',
        5_000
      );
    } finally {
      await sw.stop(true);
      await closeHarness(harness);
    }
  }, 15_000);

  test('Worker clears ttlTimer upon processor settlement (before fetchNextCallback and post-processor outcome I/O)', async () => {
    const harness = await startHarness('ttl-clear-on-settle', 'embedded');
    const qManual = harness.queue<{ ok: boolean }>('ttl-clear-manual');
    const qBackoff = harness.queue<{ ok: boolean }>('ttl-clear-backoff');
    let manualSignal: AbortSignal | undefined;
    let backoffSignal: AbortSignal | undefined;
    let backoffCalled = 0;

    const manualWorker = new Worker<{ ok: boolean }, string>(
      qManual.name,
      async (_job, ctx) => {
        manualSignal = ctx?.signal;
        return 'fast-manual-ok';
      },
      { embedded: true, autorun: false, ttl: 50 }
    );
    const backoffWorker = new Worker<{ ok: boolean }, string>(
      qBackoff.name,
      async (_job, ctx) => {
        backoffSignal = ctx?.signal;
        throw new Error('fast-business-error');
      },
      {
        embedded: true,
        concurrency: 1,
        ttl: 50,
        settings: {
          backoffStrategy: async () => {
            backoffCalled++;
            // Takes longer than ttl (50ms); ttlTimer must already be cleared once processor threw.
            await Bun.sleep(120);
            return -1;
          },
        },
      }
    );

    try {
      // 1. Manual processing: fast processor (ttl: 50) + slow 120ms fetchNextCallback
      const jManual = await qManual.add('fast-manual', { ok: true }, { attempts: 1 });
      const next = await manualWorker.getNextJob();
      expect(next).toBeDefined();
      await manualWorker.processJobManually(next!, undefined, async () => {
        await Bun.sleep(120);
        return undefined;
      });
      await waitForState(qManual, jManual.id, 'completed', 5_000);
      expect(manualSignal).toBeDefined();
      expect(manualSignal!.aborted).toBe(false);
      expect((await qManual.getJob(jManual.id))?.returnvalue).toBe('fast-manual-ok');

      // 2. Automatic processing: fast failure (ttl: 50) + slow 120ms async backoffStrategy outcome step
      const jBackoff = await qBackoff.add(
        'fast-fail',
        { ok: true },
        { attempts: 2, backoff: { type: 'custom' } }
      );
      await waitForState(qBackoff, jBackoff.id, 'failed', 5_000);
      expect(backoffCalled).toBe(1);
      expect(backoffSignal).toBeDefined();
      expect(backoffSignal!.aborted).toBe(false);
      expect((await qBackoff.getJob(jBackoff.id))?.failedReason).toBe('fast-business-error');
    } finally {
      await Promise.all([manualWorker.close(true), backoffWorker.close(true)]);
      await closeHarness(harness);
    }
  }, 15_000);
});
