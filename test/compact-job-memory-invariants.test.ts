import { afterEach, describe, expect, test } from 'bun:test';
import { Queue, Worker, shutdownManager } from '../src/client';
import {
  CompactJob,
  cloneJob,
  latestTimelineState,
  materializeJob,
  recordInitialTimeline,
  timelineForImmediatePack,
} from '../src/domain/job/compactJob';
import { createCompactJob, createJob } from '../src/domain/job/create';
import { GroupScheduler } from '../src/domain/queue/groupScheduler';
import { dlqJobLocation, queueJobLocation } from '../src/domain/queue/jobLocation';
import { IndexedPriorityQueue } from '../src/domain/queue/priorityQueue';
import { TemporalIndex } from '../src/domain/queue/temporalIndex';
import { jobId, type Job } from '../src/domain/types/job';
import {
  decodeMessagePack,
  encodeFramedMessagePack,
  encodeMessagePack,
} from '../src/shared/msgpack';

afterEach(() => {
  shutdownManager();
});

describe('CompactJob memory, mutability & serialization invariants', () => {
  test('createCompactJob matches createJob across all 47 fields, JSON, and msgpackr', () => {
    const now = 1_750_000_000_000;
    const plain = createJob(jobId('j-parity'), 'emails', { data: { to: 'a@b.com' } }, now);
    const compact = createCompactJob(jobId('j-parity'), 'emails', { data: { to: 'a@b.com' } }, now);
    expect(compact instanceof CompactJob).toBe(true);
    expect(plain instanceof CompactJob).toBe(false);

    recordInitialTimeline(compact, 'waiting', now);
    plain.timeline.push({ state: 'waiting', timestamp: now });

    expect((compact as unknown as CompactJob)._tl).toBeUndefined();
    expect(latestTimelineState(compact)).toBe('waiting');
    expect(timelineForImmediatePack(compact)).toEqual([{ state: 'waiting', timestamp: now }]);
    expect((compact as unknown as CompactJob)._tl).toBeUndefined();

    const viaJson = JSON.parse(JSON.stringify(compact)) as Record<string, unknown>;
    const viaMsgpack = decodeMessagePack<Record<string, unknown>>(encodeMessagePack(compact));
    expect(viaJson).toEqual(plain as unknown as Record<string, unknown>);
    expect(viaMsgpack).toEqual(plain as unknown as Record<string, unknown>);
    expect('_tlState' in viaJson).toBe(false);
    expect('_tlTs' in viaJson).toBe(false);
    expect('_tl' in viaJson).toBe(false);
    expect('_tlState' in viaMsgpack).toBe(false);
    expect(materializeJob(compact)).toEqual(plain);
  });

  test('createJob returns fresh mutable default arrays and treats stackTraceLimit: null as default 10', () => {
    const a = createJob(jobId('mut-a'), 'q', {
      data: 1,
      stackTraceLimit: null as unknown as number,
    });
    const b = createJob(jobId('mut-b'), 'q', { data: 2 });
    expect(a.stackTraceLimit).toBe(10);
    expect(Object.isFrozen(a.dependsOn)).toBe(false);
    expect(Object.isFrozen(a.childrenIds)).toBe(false);
    expect(Object.isFrozen(a.tags)).toBe(false);
    expect(a.dependsOn).not.toBe(b.dependsOn);
    a.dependsOn.push(jobId('dep-1'));
    a.childrenIds.push(jobId('ch-1'));
    a.tags.push('t1');
    expect(b.dependsOn).toEqual([]);
    expect(b.childrenIds).toEqual([]);
    expect(b.tags).toEqual([]);
  });

  test('cloneJob preserves CompactJob prototype defaults and lazy timeline', () => {
    const now = 1_750_000_000_000;
    const base = createCompactJob(jobId('j-clone'), 'orders', { data: { n: 1 } }, now);
    recordInitialTimeline(base, 'prioritized', now);

    const cloned = cloneJob(base, { attempts: 2, progress: 50 });
    expect(cloned instanceof CompactJob).toBe(true);
    expect(cloned.maxAttempts).toBe(3);
    expect(cloned.dependsOn).toEqual([]);
    expect(cloned.attempts).toBe(2);
    expect(cloned.progress).toBe(50);
    expect(cloned.timeline).toEqual([{ state: 'prioritized', timestamp: now }]);
    expect((base as unknown as CompactJob)._tl).toBeUndefined();
  });

  test('encodeMessagePack and encodeFramedMessagePack rewrite non-byte TypedArrays/DataViews inside CompactJob', () => {
    const now = 1_750_000_000_000;
    const f64 = new Float64Array([12345.6789, -98765.4321]);
    const bi64 = new BigInt64Array([1n, -2n, 9_007_199_254_740_993n]);
    const dvBuf = new ArrayBuffer(8);
    new DataView(dvBuf).setUint32(0, 0xdeadbeef, false);
    const dv = new DataView(dvBuf, 0, 4);

    const data = { f64, bi64, dv };
    const compact = createCompactJob(jobId('bv-1'), 'q', { data }, now);
    const plain = createJob(jobId('bv-1'), 'q', { data }, now);

    const compactBytes = encodeMessagePack({ job: compact, error: 'boom' });
    const plainBytes = encodeMessagePack({ job: plain, error: 'boom' });
    expect(Array.from(compactBytes)).toEqual(Array.from(plainBytes));

    const compactFramed = encodeFramedMessagePack({ ok: true, job: compact });
    const plainFramed = encodeFramedMessagePack({ ok: true, job: plain });
    expect(Array.from(compactFramed)).toEqual(Array.from(plainFramed));

    const decoded = decodeMessagePack<{
      job: { data: { f64: Uint8Array; bi64: Uint8Array; dv: Uint8Array } };
    }>(compactBytes);
    expect(Array.from(decoded.job.data.f64)).toEqual(
      Array.from(new Uint8Array(f64.buffer, f64.byteOffset, f64.byteLength))
    );
    expect(Array.from(decoded.job.data.bi64)).toEqual(
      Array.from(new Uint8Array(bi64.buffer, bi64.byteOffset, bi64.byteLength))
    );
    expect(Array.from(decoded.job.data.dv)).toEqual([0xde, 0xad, 0xbe, 0xef]);
  });

  test('embedded Worker.getNextJob materializes all Job fields without leaking internal _tl* properties', async () => {
    const qName = `compact-manual-${crypto.randomUUID()}`;
    const q = new Queue<{ to: string }>(qName, { embedded: true });
    const w = new Worker<{ to: string }>(qName, async () => undefined, {
      embedded: true,
      autorun: false,
    });
    try {
      await q.add('email', { to: 'a@b.com' });
      const manual = await w.getNextJob();
      expect(manual).toBeDefined();
      expect(manual!.maxAttempts).toBe(3);
      expect(manual!.backoff).toBe(1000);
      expect(manual!.dependsOn).toEqual([]);
      expect(manual!.childrenIds).toEqual([]);
      expect(manual!.tags).toEqual([]);
      expect(manual!.lifo).toBe(false);
      expect(manual!.progress).toBe(0);
      expect(Array.isArray(manual!.timeline)).toBe(true);
      expect(manual!.timeline.length).toBeGreaterThanOrEqual(1);
      expect('_tlState' in (manual as unknown as Record<string, unknown>)).toBe(false);
      expect('_tlTs' in (manual as unknown as Record<string, unknown>)).toBe(false);
      expect('_tl' in (manual as unknown as Record<string, unknown>)).toBe(false);
    } finally {
      await w.close(true);
      await q.close();
    }
  });
});

describe('JobLocation flyweight invariants', () => {
  test('reuses frozen queue and dlq locations per queue and distinguishes shard mismatch', () => {
    const q1 = queueJobLocation(3, 'billing');
    const q2 = queueJobLocation(3, 'billing');
    expect(q1).toBe(q2);
    expect(Object.isFrozen(q1)).toBe(true);
    expect(q1).toEqual({ type: 'queue', shardIdx: 3, queueName: 'billing' });
    expect(queueJobLocation(7, 'billing').shardIdx).toBe(7);

    const d1 = dlqJobLocation('billing');
    const d2 = dlqJobLocation('billing');
    expect(d1).toBe(d2);
    expect(Object.isFrozen(d1)).toBe(true);
  });
});

describe('Chunked TemporalIndex edge cases', () => {
  test('handles splits, out-of-order inserts, Infinity timestamps, duplicate jobIds, and cleanOrphaned', () => {
    const idx = new TemporalIndex();
    for (let i = 400; i >= 1; i--) idx.add(i * 10, jobId(`rev-${i}`), 'q1');
    idx.add(5, jobId('dup-job'), 'q1');
    idx.add(Number.POSITIVE_INFINITY, jobId('dup-job'), 'q1');
    idx.add(5, jobId('dup-job'), 'q2');
    expect(idx.size).toBe(403);

    expect(idx.getOldJobs('q1', 50, 10)[0]).toEqual({ jobId: jobId('dup-job'), createdAt: 5 });
    idx.remove(jobId('dup-job'));
    idx.remove(jobId('dup-job'));
    idx.remove(jobId('dup-job'));
    expect(idx.size).toBe(400);

    const keep = new Set<string>([jobId('rev-10'), jobId('rev-200'), jobId('rev-400')]);
    expect(idx.cleanOrphaned({ has: (id) => keep.has(id) })).toBe(397);
    expect(idx.getOldJobs('q1', 10_000, 10).map((e) => e.createdAt)).toEqual([100, 2000, 4000]);
  });
});

describe('Parallel-array IndexedPriorityQueue invariants', () => {
  test('updatePriority and updateRunAt never lose live jobs when stale entries drain', () => {
    const now = 1_750_000_000_000;
    const pq1 = new IndexedPriorityQueue();
    pq1.push(createCompactJob(jobId('a'), 'q', { data: 1, priority: 10 }, now));
    pq1.push(createCompactJob(jobId('b'), 'q', { data: 2, priority: 5 }, now));
    expect(pq1.updatePriority(jobId('a'), 1)).toBe(true);
    expect(pq1.pop()?.id).toBe(jobId('b'));
    expect(pq1.peek()?.id).toBe(jobId('a'));
    expect(pq1.pop()?.id).toBe(jobId('a'));
    expect(pq1.size).toBe(0);

    const pq2 = new IndexedPriorityQueue();
    pq2.push(createCompactJob(jobId('x'), 'q', { data: 1, delay: 1_000 }, now));
    pq2.push(createCompactJob(jobId('y'), 'q', { data: 2, delay: 2_000 }, now));
    expect(pq2.updateRunAt(jobId('x'), now + 3_000)).toBe(true);
    expect(pq2.pop()?.id).toBe(jobId('y'));
    expect(pq2.peek()?.id).toBe(jobId('x'));
    expect(pq2.pop()?.id).toBe(jobId('x'));
    expect(pq2.size).toBe(0);
  });

  test('preserves priority/FIFO/LIFO order, stale ratio, re-push, and bounded genOverride/staleCounts', () => {
    const pq = new IndexedPriorityQueue();
    const now = 1_750_000_000_000;
    const j1 = createCompactJob(jobId('a'), 'q', { data: 1, priority: 1 }, now);
    const j2 = createCompactJob(jobId('b'), 'q', { data: 2, priority: 5 }, now);
    const j3 = createCompactJob(jobId('c'), 'q', { data: 3, priority: 5 }, now);
    const j4 = createCompactJob(jobId('d'), 'q', { data: 4, priority: 5, lifo: true }, now);
    pq.push(j1);
    pq.push(j2);
    pq.push(j3);
    pq.push(j4);
    expect(pq.remove(j2.id)?.id).toBe(j2.id);
    expect(pq.getStaleRatio()).toBeCloseTo(1 / 4, 6);

    pq.push(cloneJob(j2, { priority: 10 }) as Job);
    pq.updatePriority(j1.id, 8);
    const order: string[] = [];
    while (pq.size > 0) {
      const popped = pq.pop();
      if (popped) order.push(popped.id);
    }
    expect(order).toEqual(['b', 'a', 'd', 'c']);
    expect(pq.pop()).toBeNull();
    expect((pq as unknown as { genOverride: Map<string, number> | null }).genOverride).toBeNull();
    expect((pq as unknown as { staleCounts: Map<string, number> | null }).staleCounts).toBeNull();

    // GroupScheduler lane churn must not leak genOverride entries
    const scheduler = new GroupScheduler();
    const anchor = createCompactJob(jobId('anchor'), 'q', { data: 0, groupId: 'g1' }, now);
    scheduler.insert('q', anchor, () => [], now);
    for (let i = 0; i < 300; i++) {
      const j = createCompactJob(jobId(`g-${i}`), 'q', { data: i, groupId: 'g1' }, now + i);
      scheduler.insert('q', j, () => [], now + i);
      scheduler.remove('q', j);
    }
    const lanes = (
      scheduler as unknown as {
        queues: Map<
          string,
          { lanes: Map<string, { jobs: { genOverride: Map<string, number> | null } }> }
        >;
      }
    ).queues;
    const genMap = lanes.get('q')?.lanes.get('g1')?.jobs.genOverride;
    expect(genMap?.size ?? 0).toBeLessThanOrEqual(1);
  });
});
