/**
 * Act 3: Hostile SandboxedWorker (OS process isolation) chaos torture.
 * Mixes 120 healthy IPC jobs with OOM, infinite synchronous hang, self-SIGKILL,
 * DataCloneError, UnrecoverableError, DelayedError, and cancelled Observable.
 */
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { Queue, SandboxedWorker } from '../../src/client';
import { assert, type OmegaContext, reservePortPair, spawnBroker, waitFor } from './harness';

interface HostileJobData {
  mode: string;
  n?: number;
  delayedOnce?: boolean;
}

const HOSTILE_PROCESSOR_SOURCE = `interface SandboxJob {
  data: { mode: string; n?: number; delayedOnce?: boolean };
  attemptsMade: number;
  updateData(next: Record<string, unknown>): Promise<void>;
  updateProgress(progress: number): Promise<void>;
  log(message: string): Promise<void>;
  stream(chunk: Record<string, unknown>): Promise<unknown>;
}
interface Observer {
  next(value: unknown): void;
  complete(): void;
}
class DelayedControlError extends Error {
  delay: number;
  constructor(message: string, delay: number) {
    super(message);
    this.name = 'DelayedError';
    this.delay = delay;
  }
}
export default function (job: SandboxJob) {
  const mode = job.data.mode;
  if (mode === 'observable') {
    return {
      subscribe(obs: Observer) {
        const t = setTimeout(() => { obs.next({ val: 1 }); obs.complete(); }, 5000);
        return () => clearTimeout(t);
      },
    };
  }
  return (async () => {
    if (mode === 'oom') {
      const bufs: Buffer[] = [];
      for (let i = 0; i < 160; i++) {
        bufs.push(Buffer.alloc(1024 * 1024, 0xab));
        await Bun.sleep(5);
      }
      return { bytes: bufs.length };
    }
    if (mode === 'hang') {
      while (true) {}
    }
    if (mode === 'sigkill') {
      process.kill(process.pid, 'SIGKILL');
      return { unreachable: true };
    }
    if (mode === 'nonclone') {
      return { bad: () => 42 };
    }
    if (mode === 'unrecoverable') {
      const e = new Error('fatal-biz');
      e.name = 'UnrecoverableError';
      throw e;
    }
    if (mode === 'delayed') {
      if (!job.data.delayedOnce) {
        await job.updateData({ ...job.data, delayedOnce: true });
        throw new DelayedControlError('wait-later', 80);
      }
      if (job.attemptsMade !== 0) {
        throw new Error('DelayedError must not burn attemptsMade: ' + job.attemptsMade);
      }
      return { delayedRecovered: true, pid: process.pid };
    }
    let h = 0;
    for (let i = 0; i < 15000; i++) h = (h * 31 + i + (job.data.n || 0)) | 0;
    await job.updateProgress(100);
    await job.log('done-' + job.data.n);
    await job.stream({ chunk: job.data.n });
    return { n: job.data.n, h, pid: process.pid };
  })();
}`;

export async function runAct3HostileSandbox(ctx: OmegaContext): Promise<Record<string, unknown>> {
  const dbPath = join(ctx.workDir, 'act3-sandbox.sqlite');
  const { tcpPort, httpPort } = reservePortPair();
  const token = 'omega-act3-secret';
  const broker = await spawnBroker(
    {
      DATA_PATH: dbPath,
      HOST: '127.0.0.1',
      TCP_PORT: String(tcpPort),
      HTTP_PORT: String(httpPort),
      AUTH_TOKENS: token,
    },
    httpPort,
    ctx.failures
  );
  const conn = { host: '127.0.0.1', port: tcpPort, token, poolSize: 4 };
  const q = new Queue<HostileJobData>('omega-hostile', { embedded: false, connection: conn });
  const procFile = join(ctx.workDir, 'hostile-proc.ts');
  writeFileSync(procFile, HOSTILE_PROCESSOR_SOURCE);

  const completedHealthy = new Set<number>();
  const workerPids = new Set<number>();
  const failedModes = new Map<string, { message: string; attemptsMade: number }>();
  const modeFailureCounts = new Map<string, number>();
  let obsJobId = '';
  let obsCancelResult = false;
  let delayedRecovered = false;

  const sw = new SandboxedWorker<HostileJobData>('omega-hostile', {
    processor: procFile,
    isolation: 'process',
    concurrency: 4,
    maxMemory: 95,
    memoryCheckInterval: 40,
    timeout: 550,
    maxRestarts: 25,
    embedded: false,
    connection: conn,
    removeOnComplete: false,
  });
  sw.on('active', (job) => {
    if (job.data.mode === 'observable') {
      obsJobId = String(job.id);
      setTimeout(() => {
        obsCancelResult = sw.cancelJob(obsJobId, 'omega cancel observable');
      }, 40);
    }
  });
  sw.on('completed', (job, res) => {
    const r = res as { n?: number; pid?: number; delayedRecovered?: boolean };
    if (r?.pid) workerPids.add(r.pid);
    if (r?.delayedRecovered) delayedRecovered = true;
    if (job.data.mode === 'healthy' && typeof r?.n === 'number') completedHealthy.add(r.n);
  });
  sw.on('failed', (job, err) => {
    modeFailureCounts.set(job.data.mode, (modeFailureCounts.get(job.data.mode) ?? 0) + 1);
    failedModes.set(job.data.mode, { message: err.message, attemptsMade: job.attemptsMade });
  });

  try {
    await sw.start();

    await q.add('oom', { mode: 'oom' }, { attempts: 1 });
    await q.add('hang', { mode: 'hang' }, { attempts: 1 });
    await q.add('sigkill', { mode: 'sigkill' }, { attempts: 1 });
    await q.add('nonclone', { mode: 'nonclone' }, { attempts: 3 });
    await q.add('unrec', { mode: 'unrecoverable' }, { attempts: 3 });
    const delayedJob = await q.add('del', { mode: 'delayed' }, { attempts: 2 });
    await q.add('obs', { mode: 'observable' }, { attempts: 1 });
    await q.addBulk(
      Array.from({ length: 120 }, (_, i) => ({ name: `ok-${i}`, data: { mode: 'healthy', n: i } }))
    );

    await waitFor(
      () => obsCancelResult,
      8_000,
      'observable job cancelled via cancelJob()',
      ctx.failures
    );

    const requiredFailed = ['oom', 'hang', 'sigkill', 'nonclone', 'unrecoverable', 'observable'];
    await waitFor(
      () =>
        completedHealthy.size === 120 &&
        delayedRecovered &&
        requiredFailed.every((m) => failedModes.has(m)),
      25_000,
      'all hostile + observable cancel + 120 healthy sandboxed process jobs',
      ctx.failures
    );

    assert(
      completedHealthy.size === 120,
      `Healthy jobs lost: ${completedHealthy.size}/120`,
      ctx.failures
    );
    assert(
      workerPids.size >= 2,
      `Expected multiple OS child PIDs, got ${workerPids.size}`,
      ctx.failures
    );
    assert(delayedRecovered, 'DelayedError job did not recover on retry', ctx.failures);
    assert(
      /maxMemory|RSS|memory/i.test(failedModes.get('oom')?.message ?? ''),
      `Unexpected OOM error: ${failedModes.get('oom')?.message}`,
      ctx.failures
    );
    assert(
      /timed?\s*out/i.test(failedModes.get('hang')?.message ?? ''),
      `Unexpected hang error: ${failedModes.get('hang')?.message}`,
      ctx.failures
    );
    assert(
      /SIGKILL|exited/i.test(failedModes.get('sigkill')?.message ?? ''),
      `Unexpected SIGKILL error: ${failedModes.get('sigkill')?.message}`,
      ctx.failures
    );
    assert(
      /clone|serializ/i.test(failedModes.get('nonclone')?.message ?? ''),
      `Unexpected nonclone error: ${failedModes.get('nonclone')?.message}`,
      ctx.failures
    );
    assert(
      modeFailureCounts.get('nonclone') === 1,
      `DataCloneError retried (${modeFailureCounts.get('nonclone')} failures)`,
      ctx.failures
    );
    assert(
      /fatal-biz/.test(failedModes.get('unrecoverable')?.message ?? ''),
      `Unexpected unrecoverable error: ${failedModes.get('unrecoverable')?.message}`,
      ctx.failures
    );
    assert(
      modeFailureCounts.get('unrecoverable') === 1,
      `UnrecoverableError retried (${modeFailureCounts.get('unrecoverable')} failures)`,
      ctx.failures
    );
    assert(
      /cancel/i.test(failedModes.get('observable')?.message ?? ''),
      `Unexpected observable cancel error: ${failedModes.get('observable')?.message}`,
      ctx.failures
    );

    const stats = sw.getStats();
    return {
      status: 'PASS',
      healthyCompleted: completedHealthy.size,
      distinctOsPids: workerPids.size,
      restarts: stats.restarts,
      delayedRecovered,
      failedHostileModes: [...failedModes.keys()].sort(),
      delayedJobId: String(delayedJob.id),
    };
  } finally {
    await Promise.allSettled([sw.close(), q.disconnect()]);
    broker.kill('SIGTERM');
    await broker.exited;
  }
}
