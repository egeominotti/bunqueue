/**
 * TDD regression & correctness suite for Track A2:
 * - P1-2: Opt-in microtask write coalescing in SocketWriteQueue + FrameParser zero-subarray span decode
 * - P1-4: SQLite static db.query() statement caching, BatchInsertManager fixed chunking, bounded shardIndex cache
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { createJob } from '../src/domain/job/create';
import { jobId } from '../src/domain/types/job';
import { BatchInsertManager } from '../src/infrastructure/persistence/batchInsert';
import { PRAGMA_SETTINGS, SCHEMA } from '../src/infrastructure/persistence/schema';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { FrameParser, FrameSizeError, MAX_FRAME_SIZE } from '../src/infrastructure/server/protocol';
import {
  SocketWriteQueue,
  type SocketWriteQueueOptions,
} from '../src/infrastructure/server/socketWriteQueue';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import {
  fnv1a,
  getShardCacheSize,
  MAX_SHARD_CACHE_SIZE,
  processingShardIndex,
  SHARD_MASK,
  shardIndex,
} from '../src/shared/hash';
import {
  decodeMessagePack,
  decodeTcpCommand,
  decodeTcpCommandSpan,
  encodeFramedMessagePack,
  encodeMessagePack,
  RawMsgpackData,
} from '../src/shared/msgpack';

const tempDirs: string[] = [];

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function tempDbPath(name = 'p1-test.db'): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-perf-p1-'));
  tempDirs.push(dir);
  return join(dir, name);
}

function concatBytes(...parts: Uint8Array[]): Uint8Array {
  const total = parts.reduce((sum, p) => sum + p.byteLength, 0);
  const out = new Uint8Array(total);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
}

describe('P1-2A: SocketWriteQueue opt-in microtask write coalescing', () => {
  test('coalesces multiple small frames in one tick into a single socket.write in FIFO order', async () => {
    const writes: Uint8Array[] = [];
    const socket = {
      write(data: Uint8Array): number {
        writes.push(data.slice());
        return data.length;
      },
    };
    const opts: SocketWriteQueueOptions = { coalesce: true };
    const queue = new SocketWriteQueue(64 * 1024 * 1024, opts);

    expect(queue.write(socket, Uint8Array.of(1, 2))).toBe(true);
    expect(queue.write(socket, Uint8Array.of(3, 4, 5))).toBe(true);
    expect(queue.write(socket, Uint8Array.of(6))).toBe(true);

    // Buffered synchronously until microtask flush
    expect(writes.length).toBe(0);
    expect(queue.bytesQueued).toBe(6);
    expect(queue.hasPending).toBe(true);

    await Promise.resolve();

    expect(writes.length).toBe(1);
    expect(Array.from(writes[0])).toEqual([1, 2, 3, 4, 5, 6]);
    expect(queue.bytesQueued).toBe(0);
    expect(queue.hasPending).toBe(false);
  });

  test('1-frame tick writes the original Uint8Array directly with zero copy', async () => {
    const seenRefs: Uint8Array[] = [];
    const socket = {
      write(data: Uint8Array): number {
        seenRefs.push(data);
        return data.length;
      },
    };
    const queue = new SocketWriteQueue(64 * 1024 * 1024, { coalesce: true });
    const single = Uint8Array.of(10, 20, 30, 40);

    expect(queue.write(socket, single)).toBe(true);
    expect(seenRefs.length).toBe(0);

    await Promise.resolve();

    expect(seenRefs.length).toBe(1);
    expect(seenRefs[0]).toBe(single);
    expect(queue.bytesQueued).toBe(0);
  });

  test('large frame flushes prior coalesced frames first and preserves FIFO order under short write', async () => {
    const received: number[] = [];
    let capacity = 100_000;
    const writeSizes: number[] = [];
    const socket = {
      write(data: Uint8Array): number {
        writeSizes.push(data.length);
        const n = Math.min(capacity, data.length);
        for (let i = 0; i < n; i++) received.push(data[i]);
        capacity -= n;
        return n;
      },
    };
    const queue = new SocketWriteQueue(64 * 1024 * 1024, {
      coalesce: true,
      coalesceFlushBytes: 8,
    });

    // Small frame buffered, then large frame (>= 8) flushes small frame first, then writes large directly
    const big = Uint8Array.of(3, 4, 5, 6, 7, 8, 9, 10);
    expect(queue.write(socket, Uint8Array.of(1, 2))).toBe(true);
    expect(queue.write(socket, big)).toBe(true);
    expect(writeSizes).toEqual([2, 8]);
    expect(received).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

    // Now test backpressure on prior coalesced frame when a large frame arrives
    received.length = 0;
    writeSizes.length = 0;
    capacity = 1; // short-write on the 3-byte coalesced frame!
    expect(queue.write(socket, Uint8Array.of(21, 22, 23))).toBe(true);
    expect(queue.write(socket, Uint8Array.of(24, 25, 26, 27, 28, 29, 30, 31))).toBe(true);
    // Only 1 byte could be sent; the large frame MUST wait in pending behind [22, 23]
    expect(received).toEqual([21]);
    expect(queue.bytesQueued).toBe(10);

    capacity = 100;
    expect(queue.flush(socket)).toBe(true);
    expect(received).toEqual([21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31]);
    expect(queue.bytesQueued).toBe(0);
    await Promise.resolve();
    expect(received).toEqual([21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31]);
  });

  test('enforces maxBytes cap synchronously on write() without killing healthy sockets', async () => {
    // Blocked socket trips isOverBudget synchronously
    const blocked = { write: () => 0 };
    const qBlocked = new SocketWriteQueue(10, { coalesce: true, coalesceFlushBytes: 32 * 1024 });
    expect(qBlocked.write(blocked, new Uint8Array(6))).toBe(true);
    expect(qBlocked.bytesQueued).toBe(6);
    expect(qBlocked.isOverBudget).toBe(false);

    expect(qBlocked.write(blocked, new Uint8Array(6))).toBe(true);
    expect(qBlocked.bytesQueued).toBe(12);
    expect(qBlocked.isOverBudget).toBe(true);

    // Healthy socket with maxBytes < coalesceFlushBytes flushes instead of falsely tripping isOverBudget
    let healthyBytes = 0;
    const healthy = {
      write(data: Uint8Array): number {
        healthyBytes += data.length;
        return data.length;
      },
    };
    const qHealthy = new SocketWriteQueue(10, { coalesce: true, coalesceFlushBytes: 32 * 1024 });
    expect(qHealthy.write(healthy, new Uint8Array(6))).toBe(true);
    expect(qHealthy.write(healthy, new Uint8Array(6))).toBe(true);
    expect(qHealthy.isOverBudget).toBe(false);
    expect(qHealthy.bytesQueued).toBe(0);
    expect(healthyBytes).toBe(12);
    await Promise.resolve();
  });

  test('flush() drains coalesced frames synchronously before socket.end() and clear() cancels pending microtask', async () => {
    const events: string[] = [];
    const socket = {
      write(data: Uint8Array): number {
        events.push(`write:${Array.from(data).join(',')}`);
        return data.length;
      },
      end(): void {
        events.push('end');
      },
    };
    const queue = new SocketWriteQueue(64 * 1024, { coalesce: true });
    expect(queue.write(socket, Uint8Array.of(7, 8))).toBe(true);
    expect(queue.flush(socket)).toBe(true);
    socket.end();
    await Promise.resolve();
    expect(events).toEqual(['write:7,8', 'end']);

    // clear() prevents scheduled microtask from touching socket
    const qClear = new SocketWriteQueue(64 * 1024, { coalesce: true });
    let touched = false;
    const spySocket = {
      write(): number {
        touched = true;
        return 0;
      },
    };
    expect(qClear.write(spySocket, Uint8Array.of(1, 2, 3))).toBe(true);
    qClear.clear();
    expect(qClear.bytesQueued).toBe(0);
    expect(qClear.hasPending).toBe(false);
    await Promise.resolve();
    expect(touched).toBe(false);
  });

  test('calls onFlushError when microtask write fails (returns < 0 or throws)', async () => {
    const errored: unknown[] = [];
    const closedSocket = { write: () => -1 };
    const q1 = new SocketWriteQueue(64 * 1024, {
      coalesce: true,
      onFlushError: (sock) => errored.push(sock),
    });
    expect(q1.write(closedSocket, Uint8Array.of(1, 2))).toBe(true);
    await Promise.resolve();
    expect(errored).toEqual([closedSocket]);

    const throwingSocket = {
      write(): number {
        throw new Error('EPIPE');
      },
    };
    const q2 = new SocketWriteQueue(64 * 1024, {
      coalesce: true,
      onFlushError: (sock) => errored.push(sock),
    });
    expect(q2.write(throwingSocket, Uint8Array.of(3, 4))).toBe(true);
    await Promise.resolve();
    expect(errored).toEqual([closedSocket, throwingSocket]);
  });
});

describe('P1-2B: FrameParser.forEachFrameSpan and decodeTcpCommandSpan', () => {
  test('decodes multi-frame Buffer chunks with zero subarray allocation and owned RawMsgpackData/bin copies', () => {
    const f1 = encodeFramedMessagePack({
      cmd: 'PUSH',
      queue: 'q1',
      name: 'job1',
      data: { ok: true, tags: ['a', '🚀'] },
      reqId: 'r1',
    });
    const f2 = encodeFramedMessagePack({
      cmd: 'PUSH',
      queue: 'q1',
      name: 'job2',
      data: { bin: new Uint8Array([9, 8, 7, 6]) },
      reqId: 'r2',
    });
    const f3 = encodeFramedMessagePack({
      cmd: 'PUSHB',
      queue: 'q1',
      jobs: [
        { name: 'b0', data: { n: 0 } },
        { name: 'b1', data: { n: 1 } },
      ],
      reqId: 'r3',
    });
    const chunk = Buffer.from(concatBytes(f1, f2, f3));
    const parser = new FrameParser();
    const decoded: Array<Record<string, unknown>> = [];
    const backingRefs: Uint8Array[] = [];

    parser.forEachFrameSpan(chunk, (buf, start, end) => {
      backingRefs.push(buf);
      decoded.push(decodeTcpCommandSpan<Record<string, unknown>>(buf, start, end));
    });

    expect(backingRefs.length).toBe(3);
    // Every frame span points directly at the incoming Buffer (zero subarray)
    for (const ref of backingRefs) expect(ref).toBe(chunk);

    // Mutate chunk after decode: owned RawMsgpackData and Uint8Array binary copies must remain intact
    chunk.fill(0xaa);
    expect(decoded[0].cmd).toBe('PUSH');
    expect(decoded[0].data).toBeInstanceOf(RawMsgpackData);
    expect((decoded[0].data as RawMsgpackData).decode()).toEqual({ ok: true, tags: ['a', '🚀'] });
    expect(Array.from((decoded[1].data as { bin: Uint8Array }).bin)).toEqual([9, 8, 7, 6]);
    const jobs = decoded[2].jobs as Array<{ data: RawMsgpackData }>;
    expect(jobs[0].data).toBeInstanceOf(RawMsgpackData);
    expect(jobs[0].data.decode()).toEqual({ n: 0 });
    expect(jobs[1].data.decode()).toEqual({ n: 1 });
  });

  test('handles split chunks, non-Buffer Uint8Array spans, abort return false, and FrameSizeError', () => {
    const f1 = encodeFramedMessagePack({ cmd: 'Ping', reqId: 'a' });
    const f2 = encodeFramedMessagePack({ cmd: 'Ping', reqId: 'b' });
    const stream = concatBytes(f1, f2);

    // 1-byte split chunks into FrameParser
    const parser = new FrameParser();
    const seen: string[] = [];
    for (let i = 0; i < stream.length; i++) {
      parser.forEachFrameSpan(stream.subarray(i, i + 1), (buf, start, end) => {
        const cmd = decodeTcpCommandSpan<{ reqId: string }>(buf, start, end);
        seen.push(cmd.reqId);
      });
    }
    expect(seen).toEqual(['a', 'b']);

    // Non-Buffer Uint8Array with non-zero start/end
    const plainU8 = new Uint8Array(f1.length + 10);
    plainU8.set(f1.subarray(4), 5);
    const plainDec = decodeTcpCommandSpan<{ cmd: string; reqId: string }>(
      plainU8,
      5,
      5 + f1.length - 4
    );
    expect(plainDec).toEqual({ cmd: 'Ping', reqId: 'a' });

    // Returning false aborts iteration and clears state
    const pAbort = new FrameParser();
    const abortSeen: string[] = [];
    pAbort.forEachFrameSpan(stream, (buf, start, end) => {
      abortSeen.push(decodeTcpCommandSpan<{ reqId: string }>(buf, start, end).reqId);
      return false;
    });
    expect(abortSeen).toEqual(['a']);
    expect(pAbort.bufferedBytes).toBe(0);

    // FrameSizeError pre-auth and post-auth
    const pLimit = new FrameParser(16);
    const bigHeader = FrameParser.frame(new Uint8Array(32));
    expect(() => pLimit.forEachFrameSpan(bigHeader, () => {})).toThrow(FrameSizeError);
    expect(pLimit.bufferedBytes).toBe(0);
    pLimit.setMaxFrameSize(MAX_FRAME_SIZE);
    let bigLen = 0;
    pLimit.forEachFrameSpan(bigHeader, (_b, s, e) => {
      bigLen = e - s;
    });
    expect(bigLen).toBe(32);
  });

  test('preserves T21 mid-chunk throw resumption, duplicate-cmd smuggling defense, trailing-byte and bounds checks', () => {
    // Mid-chunk throw resumption (both direct and buffered)
    const f1 = FrameParser.frame(new Uint8Array([1, 2]));
    const f2 = FrameParser.frame(new Uint8Array([3, 4]));
    const f3 = FrameParser.frame(new Uint8Array([5, 6]));
    const combined = concatBytes(f1, f2);

    const pDirect = new FrameParser();
    const directOut: number[][] = [];
    expect(() =>
      pDirect.forEachFrameSpan(combined, (buf, s, e) => {
        directOut.push(Array.from(buf.subarray(s, e)));
        throw new Error('mid-throw');
      })
    ).toThrow('mid-throw');
    pDirect.forEachFrameSpan(f3, (buf, s, e) => {
      directOut.push(Array.from(buf.subarray(s, e)));
    });
    expect(directOut).toEqual([
      [1, 2],
      [3, 4],
      [5, 6],
    ]);

    const pBuffered = new FrameParser();
    const bufferedOut: number[][] = [];
    pBuffered.forEachFrameSpan(combined.subarray(0, 2), (buf, s, e) => {
      bufferedOut.push(Array.from(buf.subarray(s, e)));
    });
    expect(() =>
      pBuffered.forEachFrameSpan(combined.subarray(2), (buf, s, e) => {
        bufferedOut.push(Array.from(buf.subarray(s, e)));
        throw new Error('buf-throw');
      })
    ).toThrow('buf-throw');
    pBuffered.forEachFrameSpan(f3, (buf, s, e) => {
      bufferedOut.push(Array.from(buf.subarray(s, e)));
    });
    expect(bufferedOut).toEqual([
      [1, 2],
      [3, 4],
      [5, 6],
    ]);

    // Duplicate-cmd smuggling protection on span decode
    const dupCmd = Buffer.from(
      concatBytes(
        new Uint8Array([0xaa, 0xbb]), // prefix junk
        new Uint8Array([0x83]),
        encodeMessagePack('cmd'),
        encodeMessagePack('PUSH'),
        encodeMessagePack('data'),
        encodeMessagePack({ secret: 1 }),
        encodeMessagePack('cmd'),
        encodeMessagePack('Update'),
        new Uint8Array([0xcc]) // suffix junk
      )
    );
    const dupDec = decodeTcpCommandSpan<{ cmd: string; data: unknown }>(
      dupCmd,
      2,
      dupCmd.length - 1
    );
    expect(dupDec.cmd).toBe('Update');
    expect(dupDec.data instanceof RawMsgpackData).toBe(false);
    expect(dupDec.data).toEqual({ secret: 1 });

    // Trailing-byte rejection when span includes extra byte
    expect(() => decodeTcpCommandSpan(dupCmd, 2, dupCmd.length)).toThrow(/Trailing/);

    // Empty / invalid span bounds
    expect(() => decodeTcpCommandSpan(dupCmd, 5, 5)).toThrow(/Empty MessagePack payload/);
    expect(() => decodeTcpCommandSpan(dupCmd, -1, 4)).toThrow(/Empty MessagePack payload/);
    expect(() => decodeTcpCommandSpan(dupCmd, 0, dupCmd.length + 1)).toThrow(
      /Empty MessagePack payload/
    );

    // Lone WTF-8 surrogate parity with decodeTcpCommand (and malformed UTF-8 still rejected)
    const wtf8Wire = Buffer.from(
      encodeMessagePack({ cmd: 'PUSH', queue: 'q', name: 'j', data: { s: '\uD800' } })
    );
    expect(decodeTcpCommandSpan<{ cmd: string }>(wtf8Wire, 0, wtf8Wire.length).cmd).toBe('PUSH');
    expect(decodeTcpCommand<{ cmd: string }>(wtf8Wire).cmd).toBe('PUSH');
  });

  test('live TCP broker coalesces pipelined responses and flushes FrameSizeError before FIN', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret-tok'],
    });
    try {
      // 1. Pre-auth oversized frame must flush FrameSizeError response before socket.end()
      let closed = false;
      const errReplies: Array<Record<string, unknown>> = [];
      const errParser = new FrameParser();
      const sErr = await Bun.connect({
        hostname: '127.0.0.1',
        port: server.server.port,
        socket: {
          data(_s, chunk) {
            errParser.forEachFrame(chunk, (f) => {
              errReplies.push(decodeMessagePack<Record<string, unknown>>(f));
            });
          },
          close() {
            closed = true;
          },
        },
      });
      sErr.write(encodeFramedMessagePack({ cmd: 'Ping', pad: 'X'.repeat(20_000) }));
      const d1 = Date.now() + 2000;
      while ((!closed || errReplies.length === 0) && Date.now() < d1) await Bun.sleep(10);
      expect(closed).toBe(true);
      expect(errReplies.length).toBe(1);
      expect(errReplies[0].ok).toBe(false);
      expect(String(errReplies[0].error)).toContain('Frame too large');

      // 2. Authenticated pipelined burst of 20 PUSH commands receives all 20 responses intact
      const replies: Array<Record<string, unknown>> = [];
      let doneResolve!: () => void;
      const done = new Promise<void>((r) => {
        doneResolve = r;
      });
      const rp = new FrameParser();
      const sPipe = await Bun.connect({
        hostname: '127.0.0.1',
        port: server.server.port,
        socket: {
          data(_s, chunk) {
            rp.forEachFrame(chunk, (f) => {
              replies.push(decodeMessagePack<Record<string, unknown>>(f));
              if (replies.length === 21) doneResolve();
            });
          },
          open() {},
          close() {},
          error() {},
        },
      });
      try {
        const frames: Uint8Array[] = [
          encodeFramedMessagePack({ cmd: 'Auth', token: 'secret-tok', reqId: 'auth' }),
        ];
        for (let i = 0; i < 20; i++) {
          frames.push(
            encodeFramedMessagePack({
              cmd: 'PUSH',
              queue: 'pipe-coalesce',
              name: `j-${i}`,
              data: { i },
              reqId: `r-${i}`,
            })
          );
        }
        sPipe.write(concatBytes(...frames));
        await done;
      } finally {
        sPipe.end();
      }
      expect(replies.length).toBe(21);
      for (const r of replies) expect(r.ok).toBe(true);
    } finally {
      server.stop();
      qm.shutdown();
    }
  });
});

describe('P1-4: SQLite db.query() caching, BatchInsertManager fixed chunking, bounded shardIndex', () => {
  test('BatchInsertManager fixed chunking (128/100/64/32/1..31) compiles 0 statements on second sweep', () => {
    const db = new Database(':memory:');
    try {
      db.run(PRAGMA_SETTINGS);
      db.run(SCHEMA);
      const mgr = new BatchInsertManager(db);

      let prepareCalls = 0;
      const preparedRowCounts: number[] = [];
      const origPrepare = db.prepare.bind(db);
      (db as unknown as { prepare: typeof db.prepare }).prepare = ((sql: string) => {
        prepareCalls++;
        const matches = sql.match(/\(\?, \?, \?/g);
        if (matches) preparedRowCounts.push(matches.length);
        return origPrepare(sql);
      }) as typeof db.prepare;

      // Exact default writeBufferSize = 100 should compile ONE single 100-row statement
      const batch100 = Array.from({ length: 100 }, (_, i) =>
        createJob(jobId(`w100-${i}`), 'q-fixed', { name: 'w', data: { i } })
      );
      expect(mgr.insertJobsBatch(batch100)).toEqual({ transient: [], conflicts: [] });
      expect(preparedRowCounts).toEqual([100]);

      // Sweep arbitrary sizes 33..127 and 200
      let totalInserted = 100;
      for (let size = 33; size <= 127; size++) {
        const jobs = Array.from({ length: size }, (_, i) =>
          createJob(jobId(`s1-${size}-${i}`), 'q-fixed', { name: 'w', data: { i } })
        );
        expect(mgr.insertJobsBatch(jobs)).toEqual({ transient: [], conflicts: [] });
        totalInserted += size;
      }
      const batch200 = Array.from({ length: 200 }, (_, i) =>
        createJob(jobId(`s1-200-${i}`), 'q-fixed', { name: 'w', data: { i } })
      );
      expect(mgr.insertJobsBatch(batch200)).toEqual({ transient: [], conflicts: [] });
      totalInserted += 200;

      // At most 35 fixed chunk statements ever compiled (128, 100, 64, 32, 1..31)
      expect(prepareCalls).toBeLessThanOrEqual(35);
      const remainderCache = (mgr as unknown as { remainderCache: Map<number, unknown> })
        .remainderCache;
      expect(remainderCache.size).toBe(0);

      // Second sweep across 40+ distinct sizes MUST compile 0 statements!
      const preparesBeforeSecondSweep = prepareCalls;
      for (const size of [
        33, 35, 37, 39, 41, 43, 45, 47, 49, 51, 53, 55, 57, 59, 61, 63, 64, 65, 67, 69, 71, 73, 75,
        77, 79, 81, 83, 85, 87, 89, 91, 93, 95, 97, 99, 100, 105, 113, 127, 200,
      ]) {
        const jobs = Array.from({ length: size }, (_, i) =>
          createJob(jobId(`s2-${size}-${i}`), 'q-fixed', { name: 'w', data: { i } })
        );
        expect(mgr.insertJobsBatch(jobs)).toEqual({ transient: [], conflicts: [] });
        totalInserted += size;
      }
      expect(prepareCalls).toBe(preparesBeforeSecondSweep);

      const count = db.query<{ c: number }, []>('SELECT COUNT(*) AS c FROM jobs').get()?.c;
      expect(count).toBe(totalInserted);
    } finally {
      db.close();
    }
  });

  test('SQLite mutations, flows, control, and group deletes reuse db.query() without per-call db.prepare()', () => {
    const dbPath = tempDbPath('query-cache.db');
    const storage = new SqliteStorage({ path: dbPath });
    try {
      const db = (storage as unknown as { db: Database }).db;
      const now = Date.now();
      const j1 = createJob(jobId('01900000-0000-7000-8000-000000000101'), 'q-sql', {
        name: 'work',
        data: { v: 1 },
        uniqueKey: 'uk-1',
      });
      const j2 = createJob(jobId('01900000-0000-7000-8000-000000000102'), 'q-sql', {
        name: 'work',
        data: { v: 2 },
      });
      storage.insertJobImmediate(j1);
      storage.insertJobImmediate(j2);

      let prepareCalls = 0;
      const origPrepare = db.prepare.bind(db);
      (db as unknown as { prepare: typeof db.prepare }).prepare = ((
        ...args: Parameters<typeof db.prepare>
      ) => {
        prepareCalls++;
        return origPrepare(...args);
      }) as typeof db.prepare;

      // Exercise converted static SQL operations twice
      for (let round = 0; round < 2; round++) {
        storage.updateJobData(j1.id, { v: round + 10 });
        storage.updateJobPriority(j1.id, round + 5, round === 1);
        storage.updateRunAt(j1.id, now + 1000 * round);
        storage.updateRunAtBatch([j1.id, j2.id], now + 2000 * round);
        storage.clearJobUniqueKey(j1.id);
        storage.updateJobChildrenIds(j1.id, [j2.id]);
        storage.saveGroupRateLimit('q-sql', 'g1', 10, 1000);
        storage.saveGroupConcurrency('q-sql', 'g1', 2, null);
        storage.saveGroupPaused('q-sql', 'g1', true);
        storage.saveGroupPaused('q-sql', 'g1', false);
        storage.removeGroupRateLimit('q-sql', 'g1');
        storage.removeGroupConcurrency('q-sql', 'g1');
        storage.deleteGroupStateForGroup('q-sql', 'g1');
        storage.deleteGroupState('q-sql');
        storage.deleteCron('non-existent-cron');
        storage.saveFlowFailure({
          parentId: j1.id,
          childId: j2.id,
          childQueue: 'q-sql',
          mode: 'continue',
          error: 'err',
          createdAt: now,
        });
        storage.insertMissingFlowFailures([
          {
            parentId: j1.id,
            childId: j2.id,
            childQueue: 'q-sql',
            mode: 'continue',
            error: 'err',
            createdAt: now,
          },
        ]);
        storage.updateFlowParentResolution({
          id: j1.id,
          dependsOn: [],
          runAt: now,
          priority: 1,
          timeline: [],
        });
      }

      expect(prepareCalls).toBe(0);
    } finally {
      storage.close();
    }
  });

  test('shardIndex matches fnv1a & SHARD_MASK, rejects non-strings, and bounds cache across >5,000 queues', () => {
    // Non-string inputs MUST throw TypeError before cache lookup
    for (const bad of [null, undefined, 123, {}, []]) {
      expect(() => shardIndex(bad as unknown as string)).toThrow(TypeError);
    }

    // Exact parity and bounded cache across 5,500 distinct queue names
    for (let i = 0; i < 5_500; i++) {
      const q = `bounded-shard-queue-${i}`;
      const expected = fnv1a(q) & SHARD_MASK;
      expect(shardIndex(q)).toBe(expected);
      expect(shardIndex(q)).toBe(expected); // cache hit
      expect(getShardCacheSize()).toBeLessThanOrEqual(MAX_SHARD_CACHE_SIZE);
    }
    expect(getShardCacheSize()).toBeGreaterThan(0);
    expect(getShardCacheSize()).toBeLessThanOrEqual(MAX_SHARD_CACHE_SIZE);

    // processingShardIndex formula unchanged
    const sampleId = '019b1234-5678-7abc-8def-0123456789ab';
    expect(processingShardIndex(sampleId)).toBe(fnv1a(sampleId) & SHARD_MASK);
  });

  test('QueueManager pull and pullBatch finalize processing and emit pulled events cleanly', async () => {
    const qm = new QueueManager();
    const pulledIds: string[] = [];
    const unsub = qm.subscribe((ev) => {
      if (ev.eventType === 'pulled') pulledIds.push(String(ev.jobId));
    });
    try {
      const j1 = await qm.push('q-pull-fin', { data: { n: 1 } });
      const j2 = await qm.push('q-pull-fin', { data: { n: 2 } });
      const j3 = await qm.push('q-pull-fin', { data: { n: 3 } });

      const one = await qm.pull('q-pull-fin', 0);
      expect(one?.id).toBe(j1.id);
      const batch = await qm.pullBatch('q-pull-fin', 2, 0);
      expect(batch.map((j) => j.id)).toEqual([j2.id, j3.id]);
      expect(pulledIds).toEqual([String(j1.id), String(j2.id), String(j3.id)]);
    } finally {
      unsub();
      qm.shutdown();
    }
  });
});
