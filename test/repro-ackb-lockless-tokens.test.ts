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
import { Queue, SandboxedWorker, Worker } from '../src/client';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { createTcpServer } from '../src/infrastructure/server/tcp';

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
    const sent: Array<Record<string, unknown>> = [];
    const tcp = {
      send: async (cmd: Record<string, unknown>) => {
        sent.push(cmd);
        // Simulate PostgresQueueManager rejecting explicit empty token strings in ACKB.
        if (cmd.cmd === 'ACKB' && Array.isArray(cmd.tokens)) {
          const emptyIdx = (cmd.tokens as string[]).indexOf('');
          if (emptyIdx !== -1) {
            const ids = cmd.ids as string[];
            return { ok: false, error: `Lock token required for job ${ids[emptyIdx]}` };
          }
        }
        return { ok: true };
      },
    };

    const batcher = new AckBatcher({ batchSize: 1, interval: 10, embedded: false });
    batcher.setTcp(tcp);
    try {
      // 1. Solo lockless ACK (batch.length === 1) must omit `tokens`
      const appliedSolo = await batcher.queue('job-1', { ok: 1 }, undefined, true);
      expect(appliedSolo).toBe(true);
      expect(sent[0]?.cmd).toBe('ACKB');
      expect('tokens' in sent[0]!).toBe(false);
      expect(sent[0]?.tokens).toBeUndefined();

      // 2. Solo locked ACK must include `tokens: ['tok-2']`
      const appliedLocked = await batcher.queue('job-2', { ok: 2 }, 'tok-2');
      expect(appliedLocked).toBe(true);
      expect(sent[1]?.cmd).toBe('ACKB');
      expect(sent[1]?.tokens).toEqual(['tok-2']);
    } finally {
      batcher.stop();
    }

    // 3. Multi-item lockless batch must also omit `tokens`
    sent.length = 0;
    const multi = new AckBatcher({ batchSize: 2, interval: 50, embedded: false });
    multi.setTcp(tcp);
    try {
      const [a, b] = await Promise.all([
        multi.queue('job-3', { ok: 3 }, undefined),
        multi.queue('job-4', { ok: 4 }, undefined),
      ]);
      expect(a).toBe(true);
      expect(b).toBe(true);
      expect(sent).toHaveLength(1);
      expect(sent[0]?.cmd).toBe('ACKB');
      expect('tokens' in sent[0]!).toBe(false);
    } finally {
      multi.stop();
    }

    // 4. Mixed batch (one lockless, one locked) keeps `tokens` array aligned
    const mixedSent: Array<Record<string, unknown>> = [];
    const mixedBatcher = new AckBatcher({ batchSize: 2, interval: 50, embedded: false });
    mixedBatcher.setTcp({
      send: async (cmd) => {
        mixedSent.push(cmd);
        return { ok: true };
      },
    });
    try {
      await Promise.all([
        mixedBatcher.queue('job-5', undefined, undefined),
        mixedBatcher.queue('job-6', undefined, 'tok-6'),
      ]);
      expect(mixedSent).toHaveLength(1);
      expect(mixedSent[0]?.tokens).toEqual(['', 'tok-6']);
    } finally {
      mixedBatcher.stop();
    }
  });

  test('SandboxedWorker and Worker with useLocks: false complete staggered solo ACKB flushes over TCP', async () => {
    const qm = new QueueManager();
    const srv = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 2 };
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

    // Patch ackBatchWithResults to enforce PostgresQueueManager empty-string token rejection
    const origAckBatchWithResults = qm.ackBatchWithResults.bind(qm);
    qm.ackBatchWithResults = async (items) => {
      for (const item of items) {
        if (item.token === '') {
          throw new Error(`Lock token required for job ${String(item.id)}`);
        }
      }
      return origAckBatchWithResults(items);
    };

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
      srv.stop();
      qm.shutdown();
    }
  }, 20_000);
});
