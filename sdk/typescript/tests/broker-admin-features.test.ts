import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  BrokerAdmin,
  type BrokerStats,
  type DashboardOverview,
  type JobLogsResult,
  type QueueLimitsInfo,
} from '../src/admin.js';
import { Queue } from '../src/queue.js';

function freePort(): Promise<number> {
  return new Promise((res, rej) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const addr = s.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      s.close((err) => (err ? rej(err) : res(port)));
    });
    s.on('error', rej);
  });
}

describe('BrokerAdmin canonical options, typed payloads, and extended methods', () => {
  const repoRoot = resolve(import.meta.dir, '../../..');
  let dir: string;
  let tcpPort: number;
  let httpPort: number;
  let proc: ChildProcess;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'bq-admin-features-'));
    tcpPort = await freePort();
    httpPort = await freePort();
    proc = spawn('bun', ['src/main.ts'], {
      cwd: repoRoot,
      env: {
        ...process.env,
        HOST: '127.0.0.1',
        TCP_PORT: String(tcpPort),
        HTTP_PORT: String(httpPort),
        DATA_PATH: join(dir, 'admin.db'),
        AUTH_TOKENS: 'admin-secret-token',
        BUNQUEUE_POSTGRES_URL: '',
        TLS_CERT_FILE: '',
        TLS_KEY_FILE: '',
      },
      stdio: ['ignore', 'ignore', 'ignore'],
    });
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline) {
      try {
        const r = await fetch(`http://127.0.0.1:${httpPort}/health`);
        if (r.ok) return;
      } catch {
        // retry
      }
      await Bun.sleep(50);
    }
    throw new Error('Broker did not start in time');
  }, 20_000);

  afterAll(async () => {
    proc?.kill('SIGTERM');
    await Bun.sleep(150);
    try {
      proc?.kill('SIGKILL');
    } catch {
      // already exited
    }
    rmSync(dir, { recursive: true, force: true });
  });

  test('accepts canonical { connection } options and resolves BQ_TOKEN env fallback', async () => {
    const prevToken = process.env.BQ_TOKEN;
    process.env.BQ_TOKEN = 'admin-secret-token';
    const admin = new BrokerAdmin({
      connection: { host: '127.0.0.1', port: tcpPort, connectTimeout: 3000, commandTimeout: 5000 },
    });
    try {
      await admin.waitUntilReady();
      const hello = await admin.hello();
      expect(hello.protocolVersion).toBeGreaterThanOrEqual(3);
      const stats: BrokerStats = await admin.getStats();
      expect(typeof stats.waiting).toBe('number');
    } finally {
      if (prevToken === undefined) delete process.env.BQ_TOKEN;
      else process.env.BQ_TOKEN = prevToken;
      admin.close();
    }
  });

  test('getQueueLimits, getQueueMetrics, getJob, getJobState, getJobLogs, clearJobLogs, and dashboard', async () => {
    const opts = {
      connection: { host: '127.0.0.1', port: tcpPort, token: 'admin-secret-token' },
    };
    const admin = new BrokerAdmin(opts);
    const queue = new Queue<{ v: number }>('admin-inspect', {
      host: '127.0.0.1',
      port: tcpPort,
      token: 'admin-secret-token',
    });

    try {
      await admin.waitUntilReady();
      await queue.setGlobalRateLimit(25, 2000);
      await queue.setGlobalConcurrency(8);

      const limits: QueueLimitsInfo = await admin.getQueueLimits('admin-inspect');
      expect(limits.concurrencyLimit).toBe(8);
      expect(limits.rateLimit?.max).toBe(25);

      const job = await queue.add('inspect-me', { v: 42 }, { jobId: 'custom-admin-42' });
      await queue.addJobLog(job.id, 'step one', 'info');

      const snap = await admin.getJob(job.id);
      expect(snap?.id).toBe(job.id);
      expect((await admin.getJobByCustomId('custom-admin-42'))?.id).toBe(job.id);
      expect(await admin.getJob('non-existent-id')).toBeNull();
      expect(await admin.getJobState(job.id)).toBe('waiting');

      const logs: JobLogsResult = await admin.getJobLogs(job.id);
      expect(logs.logs.length).toBeGreaterThanOrEqual(1);
      expect(logs.logs[0]).toContain('step one');
      expect(logs.logs[0]).not.toContain('[object Object]');
      await admin.clearJobLogs(job.id);
      expect((await admin.getJobLogs(job.id)).logs).toHaveLength(0);

      const qMetrics = await admin.getQueueMetrics('admin-inspect', 'completed');
      expect(Array.isArray(qMetrics.data)).toBe(true);

      const overview: DashboardOverview = await admin.getDashboardOverview();
      expect(typeof overview.timestamp).toBe('number');
      expect(typeof overview.stats.waiting).toBe('number');

      const queuesSnap = await admin.getDashboardQueues();
      expect(queuesSnap.queues.some((q) => q.name === 'admin-inspect')).toBe(true);

      const detail = await admin.getDashboardQueue('admin-inspect', { includeJobs: true });
      expect(detail.name).toBe('admin-inspect');
      expect(detail.jobs?.waiting.length).toBeGreaterThanOrEqual(1);

      // Activate job so GetProgress exercises both null-message and non-null-message paths
      const pulled = await admin.connection.call<{ job?: { id: string } }>({
        cmd: 'PULL',
        queue: 'admin-inspect',
        timeout: 0,
      });
      expect(pulled.job?.id).toBe(job.id);
      await admin.connection.call({ cmd: 'Progress', id: job.id, progress: 50 });
      const progressEmpty = await admin.getProgress(job.id);
      expect(progressEmpty.progress).toBe(50);
      expect(progressEmpty.message).toBeUndefined();

      await admin.connection.call({
        cmd: 'Progress',
        id: job.id,
        progress: 75,
        message: 'three-quarters',
      });
      const progressWithMsg = await admin.getProgress(job.id);
      expect(progressWithMsg).toEqual({ progress: 75, message: 'three-quarters' });

      // Reject embedded: true explicitly
      expect(() => new BrokerAdmin({ embedded: true } as never)).toThrow(/TCP-only/i);
    } finally {
      queue.close();
      admin.close();
    }
  });
});
