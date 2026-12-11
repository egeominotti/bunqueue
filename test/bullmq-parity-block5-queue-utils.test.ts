/**
 * BullMQ Parity Block 5 — Queue helpers, Job minor parity, MetricsTime, and Backoffs.
 * Covers both embedded and real TCP broker modes.
 */
import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { Backoffs, MetricsTime, Queue, closeAllSharedPools, shutdownManager } from '../src/client';

async function withMode<T>(
  mode: 'embedded' | 'tcp',
  run: (ctx: { makeQueue: <D = unknown, R = unknown>(name: string) => Queue<D, R> }) => Promise<T>
): Promise<T> {
  shutdownManager();
  closeAllSharedPools();
  const dir = mkdtempSync(join(tmpdir(), `bq-b5-utils-${mode}-`));
  const dbPath = join(dir, 'q.db');
  let manager: QueueManager | null = null;
  let server: TcpServer | null = null;
  const queues: Queue[] = [];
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
                connection: { host: '127.0.0.1', port, poolSize: 1 },
                autoBatch: { enabled: false },
              }
        );
        queues.push(q as Queue);
        return q;
      },
    });
  } finally {
    for (const q of queues) await q.disconnect().catch(() => {});
    server?.stop();
    manager?.shutdown();
    closeAllSharedPools();
    shutdownManager();
    rmSync(dir, { recursive: true, force: true });
  }
}

describe('BullMQ Parity Block 5: MetricsTime & Backoffs utilities', () => {
  test('MetricsTime exports exact BullMQ v5 minute constants', () => {
    expect(MetricsTime.ONE_MINUTE).toBe(1);
    expect(MetricsTime.FIVE_MINUTES).toBe(5);
    expect(MetricsTime.FIFTEEN_MINUTES).toBe(15);
    expect(MetricsTime.THIRTY_MINUTES).toBe(30);
    expect(MetricsTime.ONE_HOUR).toBe(60);
    expect(MetricsTime.ONE_WEEK).toBe(10080);
    expect(MetricsTime.TWO_WEEKS).toBe(20160);
    expect(MetricsTime.ONE_MONTH).toBe(80640);
  });

  test('Backoffs.normalize and Backoffs.calculate support fixed, exponential, jitter, and custom', () => {
    expect(Backoffs.normalize(500)).toEqual({ type: 'fixed', delay: 500 });
    expect(Backoffs.normalize({ type: 'exponential', delay: 200, jitter: 0.5 })).toEqual({
      type: 'exponential',
      delay: 200,
      jitter: 0.5,
    });
    expect(Backoffs.normalize(undefined)).toBeUndefined();

    expect(Backoffs.calculate({ type: 'fixed', delay: 250 }, 3, new Error('e'))).toBe(250);
    expect(Backoffs.calculate({ type: 'exponential', delay: 100 }, 1, new Error('e'))).toBe(100);
    expect(Backoffs.calculate({ type: 'exponential', delay: 100 }, 3, new Error('e'))).toBe(400);

    for (let i = 0; i < 20; i++) {
      const jittered = Backoffs.calculate(
        { type: 'fixed', delay: 1000, jitter: 0.5 },
        1,
        new Error('e')
      ) as number;
      expect(jittered).toBeGreaterThanOrEqual(500);
      expect(jittered).toBeLessThanOrEqual(1000);
    }

    const custom = Backoffs.calculate(
      { type: 'linear', delay: 100 },
      4,
      new Error('boom'),
      undefined,
      (attempts, type) => (type === 'linear' ? attempts * 50 : -1)
    );
    expect(custom).toBe(200);

    expect(() => Backoffs.calculate({ type: 'unknown', delay: 10 }, 1, new Error('e'))).toThrow(
      /Unknown backoff strategy unknown/
    );
  });
});

for (const mode of ['embedded', 'tcp'] as const) {
  describe(`BullMQ Parity Block 5: Queue & Job helpers (${mode})`, () => {
    test('getJobCountByTypes, variadic getJobCounts, positional getJobs, exportPrometheusMetrics, logs asc/keepLogs, debounce aliases, and Job minor parity', async () => {
      await withMode(mode, async ({ makeQueue }) => {
        const queue = makeQueue<{ v: number }>('b5-helpers');

        const j1 = await queue.add('t1', { v: 1 });
        const j2 = await queue.add('t2', { v: 2 }, { delay: 60_000 });
        const j3 = await queue.add('t3', { v: 3 }, { deduplication: { id: 'deb-1' } });

        // getJobCounts() 0-arg unchanged + variadic filter + getJobCountByTypes
        const allCounts = await queue.getJobCounts();
        expect(allCounts.waiting).toBe(2);
        expect(allCounts.delayed).toBe(1);

        const subset = await queue.getJobCounts('delayed');
        expect(Object.keys(subset)).toEqual(['delayed']);
        expect(subset.delayed).toBe(1);

        expect(await queue.getJobCountByTypes('waiting', 'delayed')).toBe(3);
        expect(await queue.getJobCountByTypes('delayed')).toBe(1);
        expect(await queue.getJobCountByTypes()).toBe(3);

        // Positional getJobsAsync overload (BullMQ v5 signature)
        const delayedPositional = await queue.getJobsAsync(['delayed'], 0, 10, true);
        expect(delayedPositional.map((j) => j.id)).toEqual([j2.id]);
        const waitPositional = await queue.getJobsAsync('wait', 0, 10, true);
        expect(waitPositional.length).toBe(2);

        // Deprecated debounce aliases
        expect(await queue.getDebounceJobId('deb-1')).toBe(j3.id);
        expect(await queue.removeDebounceKey('deb-1')).toBe(1);
        expect(await queue.getDebounceJobId('deb-1')).toBeNull();

        // Prometheus exposition format with escaped labels
        const prom = await queue.exportPrometheusMetrics({ env: 'prod"1\nline' });
        expect(prom).toContain('# HELP bullmq_job_count Number of jobs in the queue by state');
        expect(prom).toContain(
          'bullmq_job_count{queue="b5-helpers", state="delayed", env="prod\\"1\\nline"} 1'
        );
        expect(prom).toContain(
          'bullmq_job_completed_total{queue="b5-helpers", env="prod\\"1\\nline"}'
        );
        expect(prom).toContain(
          'bullmq_job_failed_total{queue="b5-helpers", env="prod\\"1\\nline"}'
        );

        // addJobLog keepLogs trim + getJobLogs asc=false & total count
        await queue.addJobLog(j1.id, 'log-1');
        await queue.addJobLog(j1.id, 'log-2');
        await queue.addJobLog(j1.id, 'log-3');
        await queue.addJobLog(j1.id, 'log-4', 3); // trims to last 3: log-2, log-3, log-4

        const ascLogs = await queue.getJobLogs(j1.id, 0, -1, true);
        expect(ascLogs.count).toBe(3);
        expect(ascLogs.logs.map((l) => l.replace(/^\[[^\]]+\]\s*/, ''))).toEqual([
          'log-2',
          'log-3',
          'log-4',
        ]);

        const descPage = await queue.getJobLogs(j1.id, 0, 1, false);
        expect(descPage.count).toBe(3);
        expect(descPage.logs.map((l) => l.replace(/^\[[^\]]+\]\s*/, ''))).toEqual([
          'log-4',
          'log-3',
        ]);

        // Job minor parity: updateData syncs local job.data, changePriority optional priority, remove/retry opts
        const fetched = await queue.getJob(j1.id);
        expect(fetched).not.toBeNull();
        await fetched!.updateData({ v: 99 });
        expect(fetched!.data).toEqual({ v: 99 });
        expect(fetched!.toJSON().data).toEqual({ v: 99 });

        await fetched!.changePriority({ lifo: true });
        await fetched!.remove({ removeChildren: false });
        expect(await queue.getJobState(j1.id)).toBe('unknown');
      });
    });
  });
}
