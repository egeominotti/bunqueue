import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Bunqueue, Queue, SandboxedWorker, shutdownManager, Worker } from '../src/client';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { jobId } from '../src/domain/types/job';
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
  const dir = mkdtempSync(join(tmpdir(), `bq-v7-ckpt-${prefix}-`));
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
  describe(`Observable incremental checkpointing [${mode}]`, () => {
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

    test('Observable emits step1 -> step2 -> errors on attempt 1, resumes from job.returnvalue on attempt 2, completes with step3', async () => {
      harness = await startHarness('obs-resume', mode);
      const q = harness.queue<{ kind: string }>('obs-resume');
      const observedResumes: Array<{ attempt: number; initial: unknown }> = [];
      let completedResult: unknown;
      let completedFired = false;

      worker = new Worker<{ kind: string }, string>(
        q.name,
        (job) => ({
          subscribe(observer) {
            observedResumes.push({ attempt: job.attemptsMade, initial: job.returnvalue });
            if (job.attemptsMade === 0) {
              observer.next('step1');
              expect(job.returnvalue).toBe('step1');
              observer.next('step2');
              expect(job.returnvalue).toBe('step2');
              observer.error(new Error('transient boom after step2'));
            } else {
              expect(job.returnvalue).toBe('step2');
              observer.next('step3');
              observer.complete();
            }
            return () => undefined;
          },
        }),
        {
          concurrency: 1,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );
      worker.on('completed', (_j, res) => {
        completedResult = res;
        completedFired = true;
      });

      const added = await q.add('pipeline', { kind: 'multi' }, { attempts: 3, backoff: 10 });
      await waitForState(q, added.id, 'completed', 10_000);
      await waitUntil(() => completedFired, 'worker completed event', 5_000);

      expect(observedResumes).toEqual([
        { attempt: 0, initial: undefined },
        { attempt: 1, initial: 'step2' },
      ]);
      expect(completedResult).toBe('step3');

      const finalJob = await q.getJob(added.id);
      expect(finalJob?.returnvalue).toBe('step3');
    }, 15_000);

    test('preserves falsy checkpoint values (0, false, null, empty string) across retries', async () => {
      harness = await startHarness('obs-falsy', mode);
      const q = harness.queue<{ falsyValue: unknown }>('obs-falsy');
      const resumedValues = new Map<string, unknown>();

      worker = new Worker<{ falsyValue: unknown }, unknown>(
        q.name,
        (job) => ({
          subscribe(observer: {
            next(value: unknown): void;
            error(err: unknown): void;
            complete(): void;
          }) {
            if (job.attemptsMade === 0) {
              observer.next('non-falsy-first');
              observer.next(job.data.falsyValue);
              observer.error(new Error('retry to verify falsy resume'));
            } else {
              resumedValues.set(job.id, job.returnvalue);
              observer.next({ resumed: job.returnvalue });
              observer.complete();
            }
            return () => undefined;
          },
        }),
        {
          concurrency: 1,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );

      const falsyCases: unknown[] = [0, false, null, ''];
      const ids: string[] = [];
      for (const falsyValue of falsyCases) {
        const added = await q.add('falsy', { falsyValue }, { attempts: 2, backoff: 10 });
        ids.push(added.id);
      }

      for (const id of ids) {
        await waitForState(q, id, 'completed', 10_000);
      }

      for (let i = 0; i < falsyCases.length; i++) {
        expect(resumedValues.get(ids[i])).toBe(falsyCases[i]);
        const finalJob = await q.getJob(ids[i]);
        expect(finalJob?.returnvalue).toEqual({ resumed: falsyCases[i] });
      }
    }, 15_000);

    test('queue.getJob(id) while job is active reflects latest checkpointed returnvalue', async () => {
      harness = await startHarness('obs-active-read', mode);
      const q = harness.queue<{ hold: boolean }>('obs-active-read');
      const step2Emitted = Promise.withResolvers<void>();
      const releaseJob = Promise.withResolvers<void>();

      worker = new Worker<{ hold: boolean }, string>(
        q.name,
        () => ({
          subscribe(observer) {
            observer.next('step1');
            observer.next('step2');
            step2Emitted.resolve();
            void releaseJob.promise.then(() => {
              observer.next('step3-final');
              observer.complete();
            });
            return () => undefined;
          },
        }),
        {
          concurrency: 1,
          ...(mode === 'embedded'
            ? { embedded: true }
            : { embedded: false, connection: harness.connection() }),
        }
      );

      const added = await q.add('live-read', { hold: true }, { attempts: 2 });
      await step2Emitted.promise;

      // Wait until the asynchronous broker checkpoint write becomes visible on getJob
      await waitUntil(
        async () => (await q.getJob(added.id))?.returnvalue === 'step2',
        'active job checkpoint returnvalue step2',
        5_000
      );
      const activeJob = await q.getJob(added.id);
      expect(await activeJob?.getState()).toBe('active');
      expect(activeJob?.returnvalue).toBe('step2');

      releaseJob.resolve();
      await waitForState(q, added.id, 'completed', 10_000);
      const completedJob = await q.getJob(added.id);
      expect(completedJob?.returnvalue).toBe('step3-final');
    }, 15_000);

    test('SandboxedWorker Observable processor checkpoints via IPC RPC and resumes from job.returnvalue on retry', async () => {
      harness = await startHarness('obs-sandboxed', mode);
      const dir = makeTempDir(`sw-${mode}`);
      const proc = writeProcessor(
        dir,
        'obs-proc.ts',
        `export default (job: any) => ({
          subscribe(observer: any) {
            if (job.attemptsMade === 0) {
              observer.next('step1');
              observer.next('step2');
              observer.error(new Error('sandbox attempt 1 failed'));
            } else {
              if (job.returnvalue !== 'step2') {
                observer.error(new Error('expected returnvalue step2, got ' + JSON.stringify(job.returnvalue)));
                return;
              }
              observer.next('step3');
              observer.complete();
            }
            return () => undefined;
          },
        });`
      );

      const q = harness.queue<{ ok: boolean }>('obs-sandboxed');
      let completedVal: unknown;
      let completedFired = false;
      sandboxWorker = new SandboxedWorker(q.name, {
        processor: proc,
        concurrency: 1,
        ...(mode === 'tcp' ? { connection: harness.connection() } : {}),
      });
      sandboxWorker.on('completed', (_j, res) => {
        completedVal = res;
        completedFired = true;
      });
      await sandboxWorker.start();

      const added = await q.add('sbx-obs', { ok: true }, { attempts: 3, backoff: 10 });
      await waitForState(q, added.id, 'completed', 10_000);
      await waitUntil(() => completedFired, 'sandboxed worker completed event', 5_000);
      expect(completedVal).toBe('step3');
      expect((await q.getJob(added.id))?.returnvalue).toBe('step3');
    }, 15_000);

    test('Worker(name, filePath) Observable processor checkpoints via IPC RPC and resumes from job.returnvalue on retry', async () => {
      harness = await startHarness('obs-worker-file', mode);
      const dir = makeTempDir(`wf-${mode}`);
      const proc = writeProcessor(
        dir,
        'worker-file-obs.ts',
        `export default (job: any) => ({
          subscribe(observer: any) {
            if (job.attemptsMade === 0) {
              observer.next('file-step1');
              observer.next('file-step2');
              observer.error(new Error('file worker attempt 1 failed'));
            } else {
              if (job.returnvalue !== 'file-step2') {
                observer.error(new Error('expected file-step2, got ' + JSON.stringify(job.returnvalue)));
                return;
              }
              observer.next('file-step3');
              observer.complete();
            }
            return () => undefined;
          },
        });`
      );

      const q = harness.queue<{ ok: boolean }>('obs-worker-file');
      let completedVal: unknown;
      let completedFired = false;
      worker = new Worker<{ ok: boolean }, string>(q.name, proc, {
        concurrency: 1,
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() }),
      });
      worker.on('completed', (_j, res) => {
        completedVal = res;
        completedFired = true;
      });

      const added = await q.add('file-obs', { ok: true }, { attempts: 3, backoff: 10 });
      await waitForState(q, added.id, 'completed', 10_000);
      await waitUntil(() => completedFired, 'worker file completed event', 5_000);
      expect(completedVal).toBe('file-step3');
      expect((await q.getJob(added.id))?.returnvalue).toBe('file-step3');
    }, 15_000);
  });
}

describe('Broker checkpointResult fencing, SQLite restart, and stall recovery', () => {
  afterEach(() => {
    shutdownManager();
  });

  test('SQLite restart and lock-expiry stall recovery preserve last checkpointed returnvalue', async () => {
    const dir = makeTempDir('sqlite-restart');
    const dbPath = join(dir, 'checkpoint.db');

    // Phase 1: push, pull with lock, checkpoint 'step2', then shut down broker while job is active.
    const qm1 = new QueueManager({ dataPath: dbPath });
    let pushedId: ReturnType<typeof jobId>;
    try {
      const pushed = await qm1.push('restart-q', {
        name: 'ckpt',
        data: { id: 1 },
        maxAttempts: 4,
        backoff: 1,
      });
      pushedId = pushed.id;
      const claim1 = await qm1.pullWithLock('restart-q', 'worker-a', 0, 10_000);
      expect(claim1.job?.id).toBe(pushedId);
      expect(claim1.token).toBeTruthy();

      const applied1 = await qm1.checkpointResult(pushedId, 'step1', claim1.token!);
      const applied2 = await qm1.checkpointResult(pushedId, 'step2', claim1.token!);
      expect(applied1).toBe(true);
      expect(applied2).toBe(true);
      expect((await qm1.getJob(pushedId))?.checkpointResult).toBe('step2');
    } finally {
      qm1.shutdown();
    }

    // Phase 2: restart broker from same SQLite DB; active job recovers to waiting with checkpointResult intact.
    const qm2 = new QueueManager({ dataPath: dbPath });
    try {
      await waitUntil(
        async () => (await qm2.getJobState(pushedId)) === 'waiting',
        'recovered job waiting after restart',
        5_000
      );
      const claim2 = await qm2.pullWithLock('restart-q', 'worker-b', 0, 80);
      expect(claim2.job?.id).toBe(pushedId);
      expect(claim2.job?.checkpointResult).toBe('step2');

      // Update checkpoint to falsy 0, moveActiveToWait + moveToDelayed preserve it, then let lock expire
      expect(await qm2.checkpointResult(pushedId, 0, claim2.token!)).toBe(true);
      expect(await qm2.moveActiveToWait(pushedId, claim2.token!)).toBe(true);
      const claim2b = await qm2.pullWithLock('restart-q', 'worker-b2', 0, 10_000);
      expect(claim2b.job?.checkpointResult).toBe(0);
      expect(await qm2.moveToDelayed(pushedId, 1, claim2b.token!)).toBe(true);
      await Bun.sleep(20);
      const claim2c = await qm2.pullWithLock('restart-q', 'worker-b3', 0, 80);
      expect(claim2c.job?.checkpointResult).toBe(0);
      await Bun.sleep(130);
      await qm2.repairStalledKey('restart-q');
      await waitUntil(
        async () => (await qm2.getJobState(pushedId)) === 'waiting',
        'requeued job waiting after lock expiry',
        5_000
      );

      const claim3 = await qm2.pullWithLock('restart-q', 'worker-c', 0, 10_000);
      expect(claim3.job?.id).toBe(pushedId);
      expect(claim3.job?.checkpointResult).toBe(0);

      // Final ACK clears checkpoint and stores authoritative completion result
      await qm2.ack(pushedId, 'final-step3', claim3.token!);
      expect(await qm2.getResultAsync(pushedId)).toBe('final-step3');
    } finally {
      qm2.shutdown();
    }
  }, 15_000);

  test('Review Focus #2: TCP UpdateResult rejects stale/missing/expired lease tokens and never overwrites active or completed results', async () => {
    const qm = new QueueManager();
    let server: ReturnType<typeof createTcpServer> | undefined;
    let pool: TcpConnectionPool | undefined;

    try {
      server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
      pool = new TcpConnectionPool({
        host: '127.0.0.1',
        port: server.server.port,
        poolSize: 1,
      });
      await pool.connect();

      const pushed = await qm.push('fence-q', {
        name: 'fenced',
        data: { x: 1 },
        maxAttempts: 3,
        backoff: 1,
      });

      // Worker A pulls with short lock T1
      const claimA = await qm.pullWithLock('fence-q', 'worker-a', 0, 80);
      const tokenA = claimA.token!;
      expect(tokenA).toBeTruthy();

      // Valid token A succeeds
      const okA = await pool.send({
        cmd: 'UpdateResult',
        id: String(pushed.id),
        result: 'from-A-step1',
        token: tokenA,
      });
      expect(okA.ok).toBe(true);
      expect(okA.applied).toBe(true);

      // Missing token on locked job is rejected
      const missingTok = await pool.send({
        cmd: 'UpdateResult',
        id: String(pushed.id),
        result: 'missing-token',
      });
      expect(missingTok.ok).toBe(true);
      expect(missingTok.applied).toBe(false);

      // Wrong token is rejected
      const wrongTok = await pool.send({
        cmd: 'UpdateResult',
        id: String(pushed.id),
        result: 'wrong-token',
        token: 'bogus-token',
      });
      expect(wrongTok.ok).toBe(true);
      expect(wrongTok.applied).toBe(false);
      expect((await qm.getJob(pushed.id))?.checkpointResult).toBe('from-A-step1');

      // Expire T1: even before reclaim, expired T1 must be rejected
      await Bun.sleep(120);
      const expiredA = await pool.send({
        cmd: 'UpdateResult',
        id: String(pushed.id),
        result: 'expired-A',
        token: tokenA,
      });
      expect(expiredA.ok).toBe(true);
      expect(expiredA.applied).toBe(false);
      expect((await qm.getJob(pushed.id))?.checkpointResult).toBe('from-A-step1');

      // Reclaim expired lock and let Worker B claim with T2
      await qm.repairStalledKey('fence-q');
      const claimB = await qm.pullWithLock('fence-q', 'worker-b', 0, 10_000);
      const tokenB = claimB.token!;
      expect(claimB.job?.checkpointResult).toBe('from-A-step1');
      expect(tokenB).not.toBe(tokenA);

      // Worker B checkpoints 'from-B-step2'
      const okB = await pool.send({
        cmd: 'UpdateResult',
        id: String(pushed.id),
        result: 'from-B-step2',
        token: tokenB,
      });
      expect(okB.ok).toBe(true);
      expect(okB.applied).toBe(true);

      // Stale Worker A attempts to overwrite Worker B's checkpoint -> rejected!
      const staleA = await pool.send({
        cmd: 'UpdateResult',
        id: String(pushed.id),
        result: 'stale-A-overwrite',
        token: tokenA,
      });
      expect(staleA.ok).toBe(true);
      expect(staleA.applied).toBe(false);
      expect((await qm.getJob(pushed.id))?.checkpointResult).toBe('from-B-step2');

      // Worker B completes with 'final-B' -> subsequent UpdateResult cannot overwrite completed result
      await qm.ack(pushed.id, 'final-B', tokenB);
      const afterComplete = await pool.send({
        cmd: 'UpdateResult',
        id: String(pushed.id),
        result: 'late-after-complete',
        token: tokenB,
      });
      expect(afterComplete.ok).toBe(true);
      expect(afterComplete.applied).toBe(false);
      expect(await qm.getResultAsync(pushed.id)).toBe('final-B');

      // GetJob over TCP reflects authoritative final result
      const getRes = await pool.send({ cmd: 'GetJob', id: String(pushed.id) });
      expect(getRes.ok).toBe(true);
      expect((getRes.job as Record<string, unknown>).returnvalue).toBe('final-B');

      // Non-existent job returns applied: false cleanly
      const unknownRes = await pool.send({
        cmd: 'UpdateResult',
        id: String(jobId('non-existent-job-id')),
        result: 'x',
      });
      expect(unknownRes.ok).toBe(true);
      expect(unknownRes.applied).toBe(false);
    } finally {
      pool?.close();
      server?.stop();
      qm.shutdown();
    }
  }, 15_000);

  test('SandboxedWorker Observable completes cleanly after lockLost without deadlocking slot or stop(false)', async () => {
    const dir = makeTempDir('sw-locklost');
    const proc = writeProcessor(
      dir,
      'locklost-obs.ts',
      `export default () => ({
        subscribe(observer: any) {
          const t = setTimeout(() => {
            observer.next('late-after-lock-loss');
            observer.complete();
          }, 280);
          return () => clearTimeout(t);
        },
      });`
    );

    const qm = new QueueManager();
    let server: ReturnType<typeof createTcpServer> | undefined;
    let q: Queue<{ ok: boolean }> | undefined;
    let sw: SandboxedWorker | undefined;

    try {
      server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
      const connection = { host: '127.0.0.1', port: server.server.port };
      q = new Queue<{ ok: boolean }>('sw-locklost-q', {
        embedded: false,
        connection,
        autoBatch: { enabled: false },
      });
      sw = new SandboxedWorker(q.name, {
        processor: proc,
        concurrency: 1,
        connection,
        lockDuration: 150,
        heartbeatInterval: 40,
      });
      const lockLostFired = Promise.withResolvers<void>();
      sw.on('lockRenewalFailed', () => lockLostFired.resolve());

      await sw.start();
      const added = await q.add('slow-obs', { ok: true }, { attempts: 3, backoff: 1 });

      // Wait until the sandbox worker has pulled the job and holds an active lease
      await waitUntil(
        async () => (await qm.getJobState(jobId(added.id))) === 'active',
        'job active on sandbox worker',
        5_000
      );

      // Force-release the broker lock so the next heartbeat triggers worker.lockLost = true
      const lock = qm.getLockInfo(jobId(added.id));
      expect(lock).not.toBeNull();
      expect(qm.releaseLock(jobId(added.id), lock!.token)).toBe(true);
      await lockLostFired.promise;

      // Graceful stop(false) must resolve promptly once the Observable emits next() + complete()
      // rather than deadlocking forever awaiting an orphaned checkpointResult rpc-result.
      const stopStarted = performance.now();
      await sw.stop(false);
      expect(performance.now() - stopStarted).toBeLessThan(3_000);

      // Late checkpoint emitted after lockLost must never have been applied to the broker
      const stored = await qm.getJob(jobId(added.id));
      expect(stored?.checkpointResult).toBeUndefined();
    } finally {
      await sw?.stop(true).catch(() => undefined);
      q?.close();
      server?.stop();
      qm.shutdown();
    }
  }, 15_000);

  test('Bunqueue simple mode and BatchExecution rapid Observable emissions never regress job.returnvalue backwards', async () => {
    // 1. Bunqueue simple mode
    const bqName = `obs-bq-rapid-${Bun.randomUUIDv7()}`;
    const bqObserved: unknown[] = [];
    const bq = new Bunqueue<{ n: number }, string>(bqName, {
      embedded: true,
      concurrency: 1,
      processor: (job) => ({
        subscribe(observer) {
          observer.next('step1');
          bqObserved.push(job.returnvalue);
          observer.next('step2');
          bqObserved.push(job.returnvalue);
          observer.next('step3');
          bqObserved.push(job.returnvalue);
          // Poll job.returnvalue across microtasks/timers while async checkpoint writes settle
          queueMicrotask(() => bqObserved.push(job.returnvalue));
          setTimeout(() => {
            bqObserved.push(job.returnvalue);
            observer.complete();
          }, 30);
          return () => undefined;
        },
      }),
    });
    try {
      const added = await bq.add('rapid', { n: 1 }, { attempts: 2 });
      await waitForState(bq.queue, added.id, 'completed', 5_000);
      expect(bqObserved).toEqual(['step1', 'step2', 'step3', 'step3', 'step3']);
      expect((await bq.queue.getJob(added.id))?.returnvalue).toBe('step3');
    } finally {
      await bq.close(true);
    }

    // 2. Worker BatchExecution rapid emissions + retry resume
    const batchHarness = await startHarness('obs-batch-rapid', 'tcp');
    const batchQ = batchHarness.queue<{ v: number }>('obs-batch-rapid');
    const batchObserved: unknown[] = [];
    const batchResumes: unknown[] = [];
    let batchWorker: Worker<{ v: number }, string> | undefined;
    try {
      batchWorker = new Worker<{ v: number }, string>(
        batchQ.name,
        (leader) => ({
          subscribe(observer) {
            const members = leader.getBatch?.() ?? [leader];
            batchResumes.push(members.map((m) => m.returnvalue));
            if (leader.attemptsMade === 0) {
              observer.next('b-step1');
              batchObserved.push(members.map((m) => m.returnvalue));
              observer.next('b-step2');
              batchObserved.push(members.map((m) => m.returnvalue));
              queueMicrotask(() => batchObserved.push(members.map((m) => m.returnvalue)));
              setTimeout(() => {
                batchObserved.push(members.map((m) => m.returnvalue));
                observer.error(new Error('batch attempt 1 failed'));
              }, 30);
            } else {
              observer.next('b-step3');
              observer.complete();
            }
            return () => undefined;
          },
        }),
        {
          embedded: false,
          connection: batchHarness.connection(),
          concurrency: 1,
          batch: { size: 2, minSize: 2, timeout: 100 },
        }
      );

      const j1 = await batchQ.add('b1', { v: 1 }, { attempts: 3, backoff: 10 });
      const j2 = await batchQ.add('b2', { v: 2 }, { attempts: 3, backoff: 10 });
      await waitForState(batchQ, j1.id, 'completed', 10_000);
      await waitForState(batchQ, j2.id, 'completed', 10_000);

      expect(batchObserved).toEqual([
        ['b-step1', 'b-step1'],
        ['b-step2', 'b-step2'],
        ['b-step2', 'b-step2'],
        ['b-step2', 'b-step2'],
      ]);
      expect(batchResumes).toEqual([
        [undefined, undefined],
        ['b-step2', 'b-step2'],
      ]);
      expect((await batchQ.getJob(j1.id))?.returnvalue).toBe('b-step3');
      expect((await batchQ.getJob(j2.id))?.returnvalue).toBe('b-step3');
    } finally {
      await batchWorker?.close(true);
      await closeHarness(batchHarness);
    }
  }, 15_000);

  test('Worker.cancelJob and SandboxedWorker.cancelJob drain pending Observable checkpoints before FAIL triggers retry', async () => {
    // 1. Real TCP Worker.cancelJob(id)
    const workerHarness = await startHarness('obs-cancel-worker', 'tcp');
    const workerQ = workerHarness.queue<{ kind: string }>('obs-cancel-worker');
    const workerAttempts: Array<{ attempt: number; initial: unknown }> = [];
    let worker: Worker<{ kind: string }, string> | undefined;
    try {
      worker = new Worker<{ kind: string }, string>(
        workerQ.name,
        (job) => ({
          subscribe(observer) {
            workerAttempts.push({ attempt: job.attemptsMade, initial: job.returnvalue });
            if (job.attemptsMade === 0) {
              observer.next('step1');
              observer.next('before-abort');
              // Trigger cancelJob synchronously while step1/before-abort TCP checkpoints are in flight
              expect(worker!.cancelJob(job.id, 'cancel-after-checkpoint')).toBe(true);
            } else {
              observer.next('after-abort-resumed');
              observer.complete();
            }
            return () => undefined;
          },
        }),
        {
          embedded: false,
          connection: workerHarness.connection(),
          concurrency: 1,
        }
      );

      const added = await workerQ.add(
        'cancel-worker',
        { kind: 'obs' },
        { attempts: 3, backoff: 10 }
      );
      await waitForState(workerQ, added.id, 'completed', 10_000);

      expect(workerAttempts).toEqual([
        { attempt: 0, initial: undefined },
        { attempt: 1, initial: 'before-abort' },
      ]);
      expect((await workerQ.getJob(added.id))?.returnvalue).toBe('after-abort-resumed');
    } finally {
      await worker?.close(true);
      await closeHarness(workerHarness);
    }

    // 2. Real TCP SandboxedWorker.cancelJob(id)
    const dir = makeTempDir('sw-cancel-obs');
    const proc = writeProcessor(
      dir,
      'cancel-obs.ts',
      `export default (job: any) => ({
        subscribe(observer: any) {
          if (job.attemptsMade === 0) {
            observer.next('step1');
            observer.next('before-abort');
            job.progress(1);
          } else {
            if (job.returnvalue !== 'before-abort') {
              observer.error(new Error('expected before-abort, got ' + JSON.stringify(job.returnvalue)));
              return;
            }
            observer.next('sandbox-resumed');
            observer.complete();
          }
          return () => undefined;
        },
      });`
    );

    const swHarness = await startHarness('obs-cancel-sandbox', 'tcp');
    let sw: SandboxedWorker | undefined;
    try {
      const swQ = swHarness.queue<{ kind: string }>('obs-cancel-sandbox');
      let swCancelled = false;
      let swFailedReason: string | undefined;
      let swCompleted: unknown;
      let swCompletedFired = false;
      sw = new SandboxedWorker(swQ.name, {
        processor: proc,
        concurrency: 1,
        connection: swHarness.connection(),
      });
      sw.on('progress', (job) => {
        if (job.attemptsMade === 0) {
          swCancelled = sw!.cancelJob(job.id, 'cancel-sandbox-after-checkpoint');
        }
      });
      sw.on('failed', (_j, err) => {
        swFailedReason = err.message;
      });
      sw.on('completed', (_j, res) => {
        swCompleted = res;
        swCompletedFired = true;
      });

      await sw.start();
      const added = await swQ.add('cancel-sbx', { kind: 'obs' }, { attempts: 3, backoff: 10 });
      await waitForState(swQ, added.id, 'completed', 10_000);
      await waitUntil(
        () => swFailedReason !== undefined && swCompletedFired,
        'sandboxed worker failed and completed events',
        5_000
      );
      expect(swCancelled).toBe(true);
      expect(swFailedReason).toContain('cancel-sandbox-after-checkpoint');
      expect(swCompleted).toBe('sandbox-resumed');
      expect((await swQ.getJob(added.id))?.returnvalue).toBe('sandbox-resumed');
    } finally {
      await sw?.stop(true);
      await closeHarness(swHarness);
    }
  }, 15_000);
});
