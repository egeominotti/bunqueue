import { describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { cleanup } from '../src/application/cleanupTasks';
import {
  DEFAULT_STREAM_EVENT,
  MAX_STREAM_CHUNK_BYTES,
  assertStreamChunkData,
  normalizeAfterSeq,
  normalizeStreamEvent,
  normalizeStreamLimit,
  normalizeStreamToken,
} from '../src/domain/types/jobStream';
import { JobStreamStore } from '../src/domain/queue/jobStreamStore';

describe('job stream validation', () => {
  test('normalizes event names and blocks SSE injection or reserved done', () => {
    expect(normalizeStreamEvent(undefined)).toBe(DEFAULT_STREAM_EVENT);
    expect(normalizeStreamEvent(null)).toBe(DEFAULT_STREAM_EVENT);
    expect(normalizeStreamEvent('token')).toBe('token');
    expect(normalizeStreamEvent('tool_call.start')).toBe('tool_call.start');

    expect(() => normalizeStreamEvent('')).toThrow();
    expect(() => normalizeStreamEvent('   ')).toThrow();
    expect(() => normalizeStreamEvent('done')).toThrow();
    expect(() => normalizeStreamEvent('token\nevent: done')).toThrow();
    expect(() => normalizeStreamEvent('token\rdata: x')).toThrow();
    expect(() => normalizeStreamEvent('token\0x')).toThrow();
    expect(() => normalizeStreamEvent('a'.repeat(65))).toThrow();
    expect(() => normalizeStreamEvent(123)).toThrow();
  });

  test('validates JSON-serializable chunk payloads up to 64 KiB', () => {
    expect(assertStreamChunkData('hello')).toBeGreaterThan(0);
    expect(assertStreamChunkData({ token: 'hi', index: 1 })).toBeGreaterThan(0);
    expect(assertStreamChunkData(null)).toBe(4);
    expect(assertStreamChunkData(false)).toBe(5);

    expect(() => assertStreamChunkData(undefined)).toThrow();
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    expect(() => assertStreamChunkData(cyclic)).toThrow();
    expect(() => assertStreamChunkData(123n)).toThrow();
    expect(() => assertStreamChunkData('x'.repeat(MAX_STREAM_CHUNK_BYTES + 1))).toThrow();
  });

  test('validates afterSeq, limit, and token arguments', () => {
    expect(normalizeAfterSeq(undefined)).toBe(0);
    expect(normalizeAfterSeq(0)).toBe(0);
    expect(normalizeAfterSeq(42)).toBe(42);
    expect(() => normalizeAfterSeq(-1)).toThrow();
    expect(() => normalizeAfterSeq(1.5)).toThrow();
    expect(() => normalizeAfterSeq('1')).toThrow();

    expect(normalizeStreamLimit(undefined)).toBeUndefined();
    expect(normalizeStreamLimit(10)).toBe(10);
    expect(() => normalizeStreamLimit(0)).toThrow();
    expect(() => normalizeStreamLimit(-5)).toThrow();

    expect(normalizeStreamToken(undefined)).toBeUndefined();
    expect(normalizeStreamToken('tok-123')).toBe('tok-123');
    expect(() => normalizeStreamToken('')).toThrow();
    expect(() => normalizeStreamToken(42)).toThrow();
  });
});

describe('JobStreamStore', () => {
  test('assigns monotonic seq, trims by chunk and byte caps, and reports truncation', () => {
    const store = new JobStreamStore({
      maxChunksPerJob: 3,
      maxBytesPerJob: 1024,
      maxJobs: 10,
      closedTtlMs: 60_000,
    });

    for (let i = 1; i <= 5; i++) {
      const chunk = store.append('job-1', `t${i}`, 'token', 1000 + i, 4, 'ai');
      expect(chunk.seq).toBe(i);
    }

    const fromZero = store.read('job-1', 0, undefined, 2000);
    expect(fromZero.chunks.map((c) => c.seq)).toEqual([3, 4, 5]);
    expect(fromZero.truncated).toBe(true);

    const fromTwo = store.read('job-1', 2, undefined, 2000);
    expect(fromTwo.chunks.map((c) => c.seq)).toEqual([3, 4, 5]);
    expect(fromTwo.truncated).toBe(false);

    const limited = store.read('job-1', 2, 2, 2000);
    expect(limited.chunks.map((c) => c.seq)).toEqual([3, 4]);
    expect(limited.truncated).toBe(false);

    const byteBounded = new JobStreamStore({
      maxChunksPerJob: 100,
      maxBytesPerJob: 20,
      maxJobs: 10,
      closedTtlMs: 60_000,
    });
    byteBounded.append('job-b', '1234567890', 'chunk', 10, 12, 'ai');
    byteBounded.append('job-b', '1234567890', 'chunk', 11, 12, 'ai');
    const snap = byteBounded.read('job-b', 0, undefined, 12);
    expect(snap.chunks.map((c) => c.seq)).toEqual([2]);
    expect(snap.truncated).toBe(true);
  });

  test('notifies live subscribers, closes on terminal, preserves TTL replay, and skips non-streaming jobs', () => {
    const store = new JobStreamStore({
      maxChunksPerJob: 16,
      maxBytesPerJob: 4096,
      maxJobs: 10,
      closedTtlMs: 500,
    });

    // Non-streaming job terminal event must allocate zero entries.
    store.markTerminal('never-streamed', 'completed', 1000, { result: 'ok' });
    expect(store.size).toBe(0);

    const received: number[] = [];
    let ended = null as { state: string; result?: unknown } | null;
    const unsub = store.subscribe('job-2', {
      onChunk: (chunk) => received.push(chunk.seq),
      onDone: (done) => {
        ended = { state: done.state, result: done.result };
      },
    });

    store.append('job-2', 'a', 'token', 1000, 3, 'ai');
    store.append('job-2', 'b', 'token', 1001, 3, 'ai');
    store.markTerminal('job-2', 'completed', 1010, { result: 'ab' });
    unsub();

    expect(received).toEqual([1, 2]);
    expect(ended).toEqual({ state: 'completed', result: 'ab' });

    // Within TTL: replay still available with closed=true
    const replay = store.read('job-2', 0, undefined, 1200);
    expect(replay.closed).toBe(true);
    expect(replay.state).toBe('completed');
    expect(replay.chunks.map((c) => c.seq)).toEqual([1, 2]);

    // Past TTL: lazily evicted
    const expired = store.read('job-2', 0, undefined, 1600);
    expect(expired.chunks).toEqual([]);
    expect(store.size).toBe(0);
  });

  test('keeps seq monotonic across reopen and cleans up on queue obliterate and LRU cap', () => {
    const store = new JobStreamStore({
      maxChunksPerJob: 16,
      maxBytesPerJob: 4096,
      maxJobs: 2,
      closedTtlMs: 60_000,
    });

    store.append('j1', 'attempt1', 'chunk', 100, 10, 'q1');
    store.markTerminal('j1', 'failed', 110, { error: 'boom' });
    store.reopen('j1');
    const c2 = store.append('j1', 'attempt2', 'chunk', 120, 10, 'q1');
    expect(c2.seq).toBe(2);

    let doneState = '';
    store.subscribe('j1', {
      onChunk: () => undefined,
      onDone: (d) => {
        doneState = d.state;
      },
    });
    store.markQueueObliterated('q1', 130);
    expect(doneState).toBe('unknown');
    expect(store.size).toBe(0);

    store.append('a', '1', 'chunk', 200, 3, 'q2');
    store.append('b', '2', 'chunk', 201, 3, 'q2');
    store.append('c', '3', 'chunk', 202, 3, 'q2');
    expect(store.size).toBe(2);
  });

  test('QueueManager drain, clean, and periodic cleanup reclaim buffered streams', async () => {
    const qm = new QueueManager();
    try {
      // 1. clean('completed') removes buffered streams
      const j1 = await qm.push('clean-stream-q', { data: { k: 1 } });
      const c1 = await qm.pullWithLock('clean-stream-q', 'w1', 1000);
      qm.streamJobChunk(j1.id, 'tok-clean', 'token', c1.token!);
      await qm.ack(j1.id, 'res1', c1.token!);
      expect(qm.getJobStream(j1.id).chunks.length).toBe(1);
      qm.clean('clean-stream-q', 0, 'completed', 100);
      expect(qm.getJobStream(j1.id).chunks).toEqual([]);

      // 2. drain() removes buffered streams of retrying waiting jobs
      const j2 = await qm.push('drain-stream-q', {
        data: { k: 2 },
        maxAttempts: 2,
        backoff: 0,
      });
      const c2 = await qm.pullWithLock('drain-stream-q', 'w2', 1000);
      qm.streamJobChunk(j2.id, 'tok-drain', 'token', c2.token!);
      await qm.fail(j2.id, 'retry', c2.token!);
      expect(qm.getJobStream(j2.id).chunks.length).toBe(1);
      expect(qm.drain('drain-stream-q')).toBeGreaterThanOrEqual(1);
      expect(qm.getJobStream(j2.id).chunks).toEqual([]);

      // 3. cleanup(bgCtx) invokes jobStreamStore.pruneExpired(now)
      const bgCtx = (
        qm as unknown as {
          contextFactory: { getBackgroundContext(): Parameters<typeof cleanup>[0] };
        }
      ).contextFactory.getBackgroundContext();
      expect(bgCtx.jobStreamStore).toBeDefined();
      bgCtx.jobStreamStore!.append('expired-job', 'old', 'chunk', 1, 5, 'q-exp');
      bgCtx.jobStreamStore!.markTerminal('expired-job', 'completed', 1, {});
      expect(bgCtx.jobStreamStore!.size).toBe(1);
      await cleanup(bgCtx);
      expect(bgCtx.jobStreamStore!.size).toBe(0);
    } finally {
      qm.shutdown();
    }
  });
});
