/**
 * Regression: AckBatcher must omit `tokens` on ACKB when no delivery carries a lock token.
 *
 * When `useLocks: false`, `SandboxedWorker` and `Worker` enqueue ACKs with `token: undefined`.
 * Previously `executeAckBatchRequest()` always serialized `tokens: ['']` on the wire.
 * On `PostgresQueueManager`, `tokenFor(id, '')` evaluated `'' ?? this.activeTokens.get(id)`
 * to `''`, throwing `Lock token required for job <id>` on solo (`batch.length === 1`) ACKB
 * flushes (while `batch.length > 1` masked it via single-ACK fallback).
 */

import { afterAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue, SandboxedWorker, TcpConnectionPool, Worker } from '../src/client';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const tempDirs: string[] = [];

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 10_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

afterAll(() => {
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe('AckBatcher lockless ACKB token omission', () => {
  test('omits tokens on ACKB when no item has a token, and preserves tokens when present', async () => {
    const qm = new QueueManager();
    const srv = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const sent: Array<Record<string, unknown>> = [];
    let enforceNoEmptyToken = true;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: srv.server.port,
      onRequest(cmd, payload) {
        if (cmd === 'ACKB') {
          sent.push(payload);
          // Enforce PostgresQueueManager empty-string token rejection on lockless batches.
          if (enforceNoEmptyToken && Array.isArray(payload.tokens)) {
            const emptyIdx = (payload.tokens as string[]).indexOf('');
            if (emptyIdx !== -1) {
              const ids = payload.ids as string[];
              return {
                reply: { ok: false, error: `Lock token required for job ${ids[emptyIdx]}` },
              };
            }
          }
        }
        return 'forward';
      },
    });
    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 1,
      pingInterval: 0,
    });

    try {
      await pool.connect();

      const batcher = new AckBatcher({ batchSize: 1, interval: 10, embedded: false });
      batcher.setTcp(pool);
      try {
        // 1. Solo lockless ACK (batch.length === 1) must omit `tokens`
        await qm.push('ackb-unit-q', { data: { n: 1 } });
        const j1 = (await qm.pull('ackb-unit-q'))!;
        const appliedSolo = await batcher.queue(String(j1.id), { ok: 1 }, undefined, true);
        expect(appliedSolo).toBe(true);
        expect(sent[0]?.cmd).toBe('ACKB');
        expect('tokens' in sent[0]!).toBe(false);
        expect(sent[0]?.tokens).toBeUndefined();
        expect(await qm.getJobState(j1.id)).toBe('unknown');

        // 2. Solo locked ACK must include `tokens: [tok2]`
        await qm.push('ackb-unit-q', { data: { n: 2 } });
        const pulled2 = await qm.pullWithLock('ackb-unit-q', 'w1', 0, 30_000);
        const appliedLocked = await batcher.queue(
          String(pulled2.job!.id),
          { ok: 2 },
          pulled2.token!
        );
        expect(appliedLocked).toBe(true);
        expect(sent[1]?.cmd).toBe('ACKB');
        expect(sent[1]?.tokens).toEqual([pulled2.token!]);
        expect(await qm.getJobState(pulled2.job!.id)).toBe('completed');
      } finally {
        batcher.stop();
      }

      // 3. Multi-item lockless batch must also omit `tokens`
      sent.length = 0;
      const multi = new AckBatcher({ batchSize: 2, interval: 50, embedded: false });
      multi.setTcp(pool);
      try {
        await qm.push('ackb-unit-q', { data: { n: 3 } });
        await qm.push('ackb-unit-q', { data: { n: 4 } });
        const j3 = (await qm.pull('ackb-unit-q'))!;
        const j4 = (await qm.pull('ackb-unit-q'))!;
        const [a, b] = await Promise.all([
          multi.queue(String(j3.id), { ok: 3 }, undefined),
          multi.queue(String(j4.id), { ok: 4 }, undefined),
        ]);
        expect(a).toBe(true);
        expect(b).toBe(true);
        expect(sent).toHaveLength(1);
        expect(sent[0]?.cmd).toBe('ACKB');
        expect('tokens' in sent[0]!).toBe(false);
        expect(await qm.getJobState(j3.id)).toBe('completed');
        expect(await qm.getJobState(j4.id)).toBe('completed');
      } finally {
        multi.stop();
      }

      // 4. Mixed batch (one lockless, one locked) keeps `tokens` array aligned
      sent.length = 0;
      enforceNoEmptyToken = false;
      const mixedBatcher = new AckBatcher({ batchSize: 2, interval: 50, embedded: false });
      mixedBatcher.setTcp(pool);
      try {
        await qm.push('ackb-unit-q', { data: { n: 5 } });
        await qm.push('ackb-unit-q', { data: { n: 6 } });
        const j5 = (await qm.pull('ackb-unit-q'))!;
        const pulled6 = await qm.pullWithLock('ackb-unit-q', 'w1', 0, 30_000);
        await Promise.all([
          mixedBatcher.queue(String(j5.id), undefined, undefined),
          mixedBatcher.queue(String(pulled6.job!.id), undefined, pulled6.token!),
        ]);
        expect(sent).toHaveLength(1);
        expect(sent[0]?.tokens).toEqual(['', pulled6.token!]);
        expect(await qm.getJobState(j5.id)).toBe('completed');
        expect(await qm.getJobState(pulled6.job!.id)).toBe('completed');
      } finally {
        mixedBatcher.stop();
      }
    } finally {
      pool.close();
      proxy.stop();
      srv.stop();
      qm.shutdown();
    }
  });

  test('SandboxedWorker and Worker with useLocks: false complete staggered solo ACKB flushes over TCP', async () => {
    const qm = new QueueManager();
    const srv = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    // Enforce PostgresQueueManager empty-string token rejection at the proxy wire boundary.
    const proxy = new RealTcpFaultProxy({
      upstreamPort: srv.server.port,
      onRequest(cmd, payload) {
        if (cmd === 'ACKB' && Array.isArray(payload.tokens)) {
          const emptyIdx = (payload.tokens as string[]).indexOf('');
          if (emptyIdx !== -1) {
            const ids = payload.ids as string[];
            return { reply: { ok: false, error: `Lock token required for job ${ids[emptyIdx]}` } };
          }
        }
        return 'forward';
      },
    });
    const conn = { host: '127.0.0.1', port: proxy.port, poolSize: 2 };
    const dir = mkdtempSync(join(tmpdir(), 'bq-ackb-lockless-'));
    tempDirs.push(dir);
    const procPath = join(dir, 'proc.ts');
    writeFileSync(
      procPath,
      `export default async (job: any) => {
        if (job.data.delayMs) await Bun.sleep(job.data.delayMs);
        return { n: job.data.n };
      };`,
      'utf8'
    );

    const queue = new Queue<{ n: number; delayMs?: number }>('ackb-lockless-tcp', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const sw = new SandboxedWorker(queue.name, {
      processor: procPath,
      connection: conn,
      concurrency: 2,
      useLocks: false,
      removeOnComplete: true,
    });
    const completed: string[] = [];
    const errors: Error[] = [];
    sw.on('completed', (j) => completed.push(j.id));
    sw.on('error', (err) => errors.push(err));

    try {
      await sw.start();
      // Stagger completions > 10ms apart so AckBatcher flushes two solo batch.length === 1 ACKB frames
      const [j1, j2] = await Promise.all([
        queue.add('fast', { n: 1, delayMs: 5 }),
        queue.add('slow', { n: 2, delayMs: 90 }),
      ]);
      await waitUntil(
        () => completed.includes(j1.id) && completed.includes(j2.id),
        'staggered sandboxed lockless ACKB'
      );
      expect(errors).toEqual([]);
      expect(await queue.getJob(j1.id)).toBeNull();
      expect(await queue.getJob(j2.id)).toBeNull();
      await sw.stop();

      // Verify regular Worker with useLocks: false too
      const wCompleted: string[] = [];
      const wErrors: Error[] = [];
      const w = new Worker<{ n: number; delayMs?: number }, { n: number }>(
        queue.name,
        async (job) => {
          if (job.data.delayMs) await Bun.sleep(job.data.delayMs);
          return { n: job.data.n };
        },
        {
          embedded: false,
          connection: conn,
          concurrency: 2,
          useLocks: false,
          removeOnComplete: true,
        }
      );
      w.on('completed', (j) => wCompleted.push(j.id));
      w.on('error', (err) => wErrors.push(err));
      try {
        const [j3, j4] = await Promise.all([
          queue.add('w-fast', { n: 3, delayMs: 5 }),
          queue.add('w-slow', { n: 4, delayMs: 90 }),
        ]);
        await waitUntil(
          () => wCompleted.includes(j3.id) && wCompleted.includes(j4.id),
          'staggered worker lockless ACKB'
        );
        expect(wErrors).toEqual([]);
        expect(await queue.getJob(j3.id)).toBeNull();
        expect(await queue.getJob(j4.id)).toBeNull();
      } finally {
        await w.close();
      }
    } finally {
      await sw.stop(true);
      await queue.disconnect();
      proxy.stop();
      srv.stop();
      qm.shutdown();
    }
  }, 20_000);
});
