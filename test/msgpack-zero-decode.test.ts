import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { FlowProducer, Queue, Worker } from '../src/client';
import { TcpClient } from '../src/client/tcp/client';
import { CompactJob, cloneJob, rawJobDataBytes } from '../src/domain/job/compactJob';
import { createCompactJob, createJob } from '../src/domain/job/create';
import { jobId } from '../src/domain/types/job';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import {
  decodeMessagePack,
  decodeTcpCommand,
  encodeFramedMessagePack,
  encodeMessagePack,
  MAX_FAST_RAW_DATA_BYTES,
  RawMsgpackData,
  unwrapRawMsgpackData,
} from '../src/shared/msgpack';

const concatBytes = (...parts: Uint8Array[]): Uint8Array => {
  const total = parts.reduce((sum, p) => sum + p.byteLength, 0);
  const out = new Uint8Array(total);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
};

describe('Zero-decode TCP MessagePack command decoder (Part B1)', () => {
  test('captures owned RawMsgpackData for JSON-safe PUSH and PUSHB payloads without frame pinning', () => {
    const nested = {
      id: '019b1234-5678-7abc-8def-0123456789ab',
      count: 42,
      neg: -999999,
      flt: 3.14159,
      ok: true,
      no: false,
      nil: null,
      undef: undefined,
      tags: ['ai', 'gpu', '🚀', '日本語'],
      meta: { deep: [{ k: 'v' }, 0, -1, 127, 255, 65535, 70000] },
    };
    const pushWire = Uint8Array.prototype.slice.call(
      encodeMessagePack({ cmd: 'PUSH', queue: 'q', name: 'job', data: nested, priority: 5 })
    );
    const decodedPush = decodeTcpCommand<{
      cmd: string;
      queue: string;
      name: string;
      data: unknown;
      priority: number;
    }>(pushWire);

    expect(decodedPush.cmd).toBe('PUSH');
    expect(decodedPush.priority).toBe(5);
    expect(decodedPush.data).toBeInstanceOf(RawMsgpackData);
    const raw = decodedPush.data as RawMsgpackData;
    expect(raw.bytes.buffer.byteLength).toBe(raw.bytes.byteLength);

    // Mutating the wire frame after decode must not corrupt owned raw bytes
    pushWire.fill(0xff);
    expect(raw.decode()).toEqual(nested);
    expect(unwrapRawMsgpackData(raw)).toEqual(nested);
    expect(JSON.parse(JSON.stringify(raw))).toEqual(JSON.parse(JSON.stringify(nested)));
    expect(decodeMessagePack<unknown>(encodeMessagePack(raw))).toEqual(nested);

    // PUSHB: 50 jobs in one batch frame must each own an independent right-sized buffer
    const batchCmd = {
      cmd: 'PUSHB',
      queue: 'q',
      jobs: Array.from({ length: 50 }, (_, i) => ({
        name: 'job',
        data: { idx: i, text: `payload-${i}` },
      })),
    };
    const batchWire = Uint8Array.prototype.slice.call(encodeMessagePack(batchCmd));
    const decodedBatch = decodeTcpCommand<{
      cmd: string;
      jobs: Array<{ name: string; data: unknown }>;
    }>(batchWire);
    batchWire.fill(0xee);

    expect(decodedBatch.jobs.length).toBe(50);
    for (let i = 0; i < 50; i++) {
      const item = decodedBatch.jobs[i].data;
      expect(item).toBeInstanceOf(RawMsgpackData);
      const r = item as RawMsgpackData;
      // Independent owned buffer, never pinning the whole multi-KB batch frame
      expect(r.bytes.buffer.byteLength).toBe(r.bytes.byteLength);
      expect(r.bytes.byteLength).toBeLessThan(64);
      expect(r.decode()).toEqual({ idx: i, text: `payload-${i}` });
    }
  });

  test('falls back to normal decode for BigInt, bin, Date, ext, non-string map keys, >1.4MB, and data-before-cmd', () => {
    const cases: Array<{ label: string; data: unknown }> = [
      { label: 'bigint-i64', data: { n: 9007199254740993n } },
      { label: 'bigint-u64', data: { n: (1n << 64n) - 1n } },
      { label: 'bin-u8', data: { buf: new Uint8Array([1, 2, 3]) } },
      { label: 'date', data: { at: new Date('2026-12-11T00:00:00.000Z') } },
      { label: 'large-over-cap', data: { big: 'a'.repeat(MAX_FAST_RAW_DATA_BYTES + 100) } },
    ];
    for (const c of cases) {
      const wire = encodeMessagePack({ cmd: 'PUSH', queue: 'q', name: 'job', data: c.data });
      const dec = decodeTcpCommand<{ data: unknown }>(wire);
      expect(dec.data instanceof RawMsgpackData).toBe(false);
      expect(dec.data).toEqual(c.data);
    }

    // Non-string map key inside PUSH data: { 1: "x" } -> must rewind and normalize key to "1"
    const intKeyMap = new Uint8Array([0x81, 0x01, 0xa1, 0x78]);
    const pushPrefix = new Uint8Array([
      0x83, // map(3)
      0xa3,
      0x63,
      0x6d,
      0x64, // "cmd"
      0xa4,
      0x50,
      0x55,
      0x53,
      0x48, // "PUSH"
      0xa5,
      0x71,
      0x75,
      0x65,
      0x75,
      0x65, // "queue"
      0xa1,
      0x71, // "q"
      0xa4,
      0x64,
      0x61,
      0x74,
      0x61, // "data"
    ]);
    const decIntKey = decodeTcpCommand<{ data: unknown }>(concatBytes(pushPrefix, intKeyMap));
    expect(decIntKey.data instanceof RawMsgpackData).toBe(false);
    expect(decIntKey.data).toEqual({ '1': 'x' });

    // Out-of-order "data" before "cmd": safe fallback to normal decode
    const wireDataFirst = encodeMessagePack({ data: { a: 1 }, cmd: 'PUSH', queue: 'q', name: 'j' });
    const decDataFirst = decodeTcpCommand<{ cmd: string; data: unknown }>(wireDataFirst);
    expect(decDataFirst.cmd).toBe('PUSH');
    expect(decDataFirst.data instanceof RawMsgpackData).toBe(false);
    expect(decDataFirst.data).toEqual({ a: 1 });
  });

  test('enforces identical error handling, depth <= 128, UTF-8 validation, and __proto__ safety', () => {
    const pushPrefix = new Uint8Array([
      0x82, // map(2)
      0xa3,
      0x63,
      0x6d,
      0x64, // "cmd"
      0xa4,
      0x50,
      0x55,
      0x53,
      0x48, // "PUSH"
      0xa4,
      0x64,
      0x61,
      0x74,
      0x61, // "data"
    ]);

    // Invalid UTF-8 inside data (overlong 0xc0 0x80)
    expect(() =>
      decodeTcpCommand(concatBytes(pushPrefix, new Uint8Array([0xa2, 0xc0, 0x80])))
    ).toThrow(/UTF-8/);
    // Invalid opcode 0xc1 inside data
    expect(() => decodeTcpCommand(concatBytes(pushPrefix, new Uint8Array([0xc1])))).toThrow(/0xc1/);
    // Disallowed extension 0x62 inside data
    expect(() =>
      decodeTcpCommand(concatBytes(pushPrefix, new Uint8Array([0xd4, 0x62, 0x00])))
    ).toThrow(/Disallowed/);
    // Non-primitive map key inside data
    expect(() =>
      decodeTcpCommand(concatBytes(pushPrefix, new Uint8Array([0x81, 0x91, 0x01, 0xa1, 0x78])))
    ).toThrow(/non-primitive/);
    // Depth > 128 inside data (top-level map is depth 0, data starts at depth 1)
    const deep128 = new Uint8Array(129);
    deep128.fill(0x91, 0, 128);
    deep128[128] = 0x01;
    expect(() => decodeTcpCommand(concatBytes(pushPrefix, deep128))).toThrow(/nesting depth/);
    // Depth === 127 nested arrays + scalar MUST stay on RawMsgpackData fast path
    const deep127 = new Uint8Array(128);
    deep127.fill(0x91, 0, 127);
    deep127[127] = 0x01;
    const dec127 = decodeTcpCommand<{ data: unknown }>(concatBytes(pushPrefix, deep127));
    expect(dec127.data).toBeInstanceOf(RawMsgpackData);
    // Empty container at exact depth 128 (127 outer arrays wrapping 1 empty array) MUST stay accepted
    const deep128Empty = new Uint8Array(128);
    deep128Empty.fill(0x91, 0, 127);
    deep128Empty[127] = 0x90;
    const dec128Empty = decodeTcpCommand<{ data: unknown }>(concatBytes(pushPrefix, deep128Empty));
    expect(dec128Empty.data).toBeInstanceOf(RawMsgpackData);
    // Long str8/str16 keys and alternating map/array UTF-8 nesting stay on fast path
    const longKey8 = 'k'.repeat(40);
    const longKey16 = 'm'.repeat(300);
    const rich = {
      [longKey8]: [
        { '🚀-key': 'val-日本語', [longKey16]: [1, -2, 3.5, true, false, null, undefined] },
      ],
      emptyArr: [],
      emptyObj: {},
    };
    const decRich = decodeTcpCommand<{ data: unknown }>(
      encodeMessagePack({ cmd: 'PUSH', queue: 'q', name: 'r', data: rich })
    );
    expect(decRich.data).toBeInstanceOf(RawMsgpackData);
    expect((decRich.data as RawMsgpackData).decode()).toEqual(rich);
    // Non-string map key nested at depth 3 rewinds cleanly and normalizes key
    const nestedIntKey = new Uint8Array([0x81, 0xa1, 0x61, 0x91, 0x81, 0x07, 0xa1, 0x7a]);
    const decNestedInt = decodeTcpCommand<{ data: unknown }>(concatBytes(pushPrefix, nestedIntKey));
    expect(decNestedInt.data instanceof RawMsgpackData).toBe(false);
    expect(decNestedInt.data).toEqual({ a: [{ '7': 'z' }] });
    // Trailing bytes after PUSH frame
    const validPush = encodeMessagePack({ cmd: 'PUSH', queue: 'q', name: 'j', data: { a: 1 } });
    expect(() => decodeTcpCommand(concatBytes(validPush, new Uint8Array([0x01])))).toThrow(
      /Trailing/
    );

    // __proto__ inside data stays safe own property upon decode
    const protoData = new Uint8Array([
      0x81,
      0xa9,
      0x5f,
      0x5f,
      0x70,
      0x72,
      0x6f,
      0x74,
      0x6f,
      0x5f,
      0x5f, // "__proto__"
      0x81,
      0xa1,
      0x78,
      0xc3, // { x: true }
    ]);
    const decProto = decodeTcpCommand<{ data: RawMsgpackData }>(concatBytes(pushPrefix, protoData));
    expect(decProto.data).toBeInstanceOf(RawMsgpackData);
    const materialized = decProto.data.decode() as Record<string, unknown>;
    expect(Object.hasOwn(materialized, '__proto__')).toBe(true);
    expect(({} as Record<string, unknown>).x).toBeUndefined();

    // Non-PUSH commands decode identically to decodeMessagePack
    const pullWire = encodeMessagePack({ cmd: 'PULL', queue: 'q', timeout: 1000, reqId: 'r1' });
    expect(decodeTcpCommand(pullWire)).toEqual(decodeMessagePack(pullWire));
  });
});

describe('Zero-decode CompactJob, SQLite & live TCP integration (Part B2)', () => {
  test('CompactJob unboxes RawMsgpackData lazily, preserves across cloneJob/encode, and invalidates on read or write', () => {
    const now = 1_750_000_000_000;
    const payload = { user: 'alice', nested: [1, 2, { ok: true }], tags: ['a', '🚀'] };
    const rawBytes = Uint8Array.prototype.slice.call(encodeMessagePack(payload));
    const job = createCompactJob(
      jobId('j-raw-1'),
      'q',
      { name: 'n', data: new RawMsgpackData(rawBytes) },
      now
    );

    expect(job instanceof CompactJob).toBe(true);
    expect(rawJobDataBytes(job)).toBe(rawBytes);

    // cloneJob must preserve _rawData without eagerly decoding
    const cloned = cloneJob(job, { attempts: 2 });
    expect(rawJobDataBytes(cloned)).toBe(rawBytes);
    expect(rawJobDataBytes(job)).toBe(rawBytes);

    // encodeCompactJob must emit byte-for-byte identical wire bytes without decoding
    const directBytes = Uint8Array.prototype.slice.call(encodeMessagePack(job));
    expect(rawJobDataBytes(job)).toBe(rawBytes);
    const plain = createJob(jobId('j-raw-1'), 'q', { name: 'n', data: payload }, now);
    const plainBytes = Uint8Array.prototype.slice.call(encodeMessagePack(plain));
    expect(Array.from(directBytes)).toEqual(Array.from(plainBytes));
    expect(rawJobDataBytes(plain)).toBeUndefined();

    // Reading job.data lazily decodes AND clears _rawData so in-place mutations are never lost
    const readObj = job.data as { user: string; nested: unknown[] };
    expect(readObj).toEqual(payload);
    expect(rawJobDataBytes(job)).toBeUndefined();
    readObj.user = 'bob';
    const reEncoded = decodeMessagePack<{ data: { user: string } }>(encodeMessagePack(job));
    expect(reEncoded.data.user).toBe('bob');

    // Reassigning job.data on a raw job clears _rawData immediately
    expect(rawJobDataBytes(cloned)).toBe(rawBytes);
    (cloned as { data: unknown }).data = { replaced: true };
    expect(rawJobDataBytes(cloned)).toBeUndefined();
    expect(cloned.data).toEqual({ replaced: true });
    expect(decodeMessagePack<{ data: unknown }>(encodeMessagePack(cloned)).data).toEqual({
      replaced: true,
    });
  });

  test('live TCP PUSH/PUSHB -> SQLite WAL -> restart recovery, validation parity, legacy name, updateData, and flows', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-zero-decode-'));
    const dbPath = join(dir, 'queue.db');
    let qm = new QueueManager({ dataPath: dbPath });
    let server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: server.server.port };
    const client = new TcpClient(conn);
    await client.connect();

    try {
      // 1. Live TCP PUSH & PUSHB keep _rawData on queued CompactJob and roundtrip via PULL/PULLB
      const pushResp = (await client.send({
        cmd: 'PUSH',
        queue: 'zd-q',
        name: 'single',
        data: { nested: { arr: [1, '🚀', null] }, ok: true },
        durable: true,
      })) as { ok: boolean; id: string };
      expect(pushResp.ok).toBe(true);
      const liveJob = await qm.getJob(jobId(pushResp.id));
      expect(liveJob).toBeDefined();
      expect(rawJobDataBytes(liveJob!)).toBeInstanceOf(Uint8Array);

      const batchResp = (await client.send({
        cmd: 'PUSHB',
        queue: 'zd-q',
        jobs: [
          { name: 'b0', data: { i: 0, msg: 'hello' }, durable: true },
          { name: 'b1', data: { i: 1, msg: 'world' }, durable: true },
        ],
      })) as { ok: boolean; ids: string[] };
      expect(batchResp.ok).toBe(true);
      expect(batchResp.ids.length).toBe(2);
      expect(rawJobDataBytes((await qm.getJob(jobId(batchResp.ids[0])))!)).toBeInstanceOf(
        Uint8Array
      );

      // 2. Validation parity: TcpClient rejects BigInt client-side, while raw wire BigInt frames
      //    (e.g. polyglot int64/uint64) are rejected on PUSH and PUSHB by the server with exact errors.
      await expect(
        client.send({
          cmd: 'PUSH',
          queue: 'zd-q',
          name: 'big',
          data: { bad: 9007199254740993n },
        })
      ).rejects.toThrow(/BigInt/i);

      const rawResponses: Array<Record<string, unknown>> = [];
      let resolveRaw!: () => void;
      const gotRaw = new Promise<void>((r) => {
        resolveRaw = r;
      });
      const rawParser = new FrameParser();
      const rawSock = await Bun.connect({
        hostname: '127.0.0.1',
        port: server.server.port,
        socket: {
          data(_s, chunk) {
            rawParser.forEachFrame(chunk, (frame) => {
              rawResponses.push(decodeMessagePack<Record<string, unknown>>(frame));
              if (rawResponses.length === 2) resolveRaw();
            });
          },
          open() {},
          close() {},
          error() {},
        },
      });
      try {
        rawSock.write(
          concatBytes(
            encodeFramedMessagePack({
              cmd: 'PUSH',
              queue: 'zd-q',
              name: 'big',
              data: { bad: 9007199254740993n },
              reqId: 'raw-big-push',
            }),
            encodeFramedMessagePack({
              cmd: 'PUSHB',
              queue: 'zd-q',
              jobs: [
                { name: 'ok', data: { good: true } },
                { name: 'bad', data: { bad: 9007199254740993n } },
              ],
              reqId: 'raw-big-pushb',
            })
          )
        );
        await gotRaw;
      } finally {
        rawSock.end();
      }
      const rawByReq = new Map(rawResponses.map((r) => [String(r.reqId), r]));
      const bigPush = rawByReq.get('raw-big-push') as { ok: boolean; error?: string };
      expect(bigPush.ok).toBe(false);
      expect(bigPush.error).toBe('Job data must be JSON serializable');

      const bigBatch = rawByReq.get('raw-big-pushb') as { ok: boolean; error?: string };
      expect(bigBatch.ok).toBe(false);
      expect(bigBatch.error).toBe('jobs[1]: Job data must be JSON serializable');

      // 3. Size validation parity:
      //    - 3MB binary (raw msgpack < 10MB, JSON.stringify = 12MB) -> MUST reject
      //    - 1.8MB control-char string (\u0000 expands 6x = 10.8MB JSON) -> MUST reject
      //    - 10MB+1 ASCII string -> MUST reject
      //    - 1.41MB plain ASCII string (exceeds 1.4MB fast-path cap, <10MB JSON) -> MUST accept
      const hugeBin = (await client.send({
        cmd: 'PUSH',
        queue: 'zd-q',
        name: 'bin',
        data: new Uint8Array(3_000_000).fill(100),
      })) as { ok: boolean; error?: string };
      expect(hugeBin.ok).toBe(false);
      expect(hugeBin.error).toBe('Job data too large (max 10MB)');

      const ctrlOver10Mb = (await client.send({
        cmd: 'PUSH',
        queue: 'zd-q',
        name: 'ctrl',
        data: '\x00'.repeat(1_800_000),
      })) as { ok: boolean; error?: string };
      expect(ctrlOver10Mb.ok).toBe(false);
      expect(ctrlOver10Mb.error).toBe('Job data too large (max 10MB)');

      const over10Mb = (await client.send({
        cmd: 'PUSH',
        queue: 'zd-q',
        name: 'huge',
        data: 'x'.repeat(10 * 1024 * 1024 + 1),
      })) as { ok: boolean; error?: string };
      expect(over10Mb.ok).toBe(false);
      expect(over10Mb.error).toBe('Job data too large (max 10MB)');

      const midStr = 'm'.repeat(MAX_FAST_RAW_DATA_BYTES + 10_000);
      const midResp = (await client.send({
        cmd: 'PUSH',
        queue: 'zd-mid',
        name: 'mid',
        data: midStr,
      })) as { ok: boolean; id: string };
      expect(midResp.ok).toBe(true);
      const midPulled = (await client.send({ cmd: 'PULL', queue: 'zd-mid', timeout: 0 })) as {
        ok: boolean;
        job: { data: string };
      };
      expect(midPulled.job.data.length).toBe(midStr.length);

      // 4. Legacy pre-v3 PUSH without top-level `name` extracts name from `data`
      const legacyResp = (await client.send({
        cmd: 'PUSH',
        queue: 'zd-legacy',
        data: { name: 'legacy-email', to: 'a@b.com' },
      })) as { ok: boolean; id: string };
      expect(legacyResp.ok).toBe(true);
      const legacyPulled = (await client.send({
        cmd: 'PULL',
        queue: 'zd-legacy',
        timeout: 0,
      })) as { ok: boolean; job: { name: string; data: unknown } };
      expect(legacyPulled.job.name).toBe('legacy-email');
      expect(legacyPulled.job.data).toEqual({ to: 'a@b.com' });

      // 5. updateJobData on a raw-data queued job updates RAM & SQLite and delivers new data
      const updTarget = (await client.send({
        cmd: 'PUSH',
        queue: 'zd-upd',
        name: 'upd',
        data: { v: 1 },
        durable: true,
      })) as { ok: boolean; id: string };
      expect(rawJobDataBytes((await qm.getJob(jobId(updTarget.id)))!)).toBeInstanceOf(Uint8Array);
      const updRes = (await client.send({
        cmd: 'Update',
        id: updTarget.id,
        data: { v: 2, changed: true },
      })) as { ok: boolean };
      expect(updRes.ok).toBe(true);
      const gotUpd = (await client.send({ cmd: 'GetJob', id: updTarget.id })) as {
        ok: boolean;
        job: { data: unknown };
      };
      expect(gotUpd.job.data).toEqual({ v: 2, changed: true });

      // 6. FlowProducer parent-child over TCP works cleanly with zero-decode PUSH/PUSHB
      const flow = new FlowProducer({ embedded: false, connection: conn });
      try {
        const tree = await flow.add({
          name: 'parent',
          queueName: 'zd-flow-parent',
          data: { role: 'parent' },
          children: [{ name: 'child', queueName: 'zd-flow-child', data: { role: 'child', n: 7 } }],
        });
        expect(tree.job.id).toBeTruthy();
        expect(tree.children?.[0]?.job.id).toBeTruthy();
      } finally {
        flow.close();
      }

      // 7. SQLite WAL restart recovery: close broker, reopen on same dbPath, pull recovered jobs
      client.close();
      server.stop();
      qm.shutdown();

      qm = new QueueManager({ dataPath: dbPath });
      server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
      const conn2 = { host: '127.0.0.1', port: server.server.port };
      const q2 = new Queue('zd-q', { embedded: false, connection: conn2 });
      const recovered: Array<{ name: string; data: unknown }> = [];
      let resolveRecovered!: () => void;
      const done = new Promise<void>((r) => {
        resolveRecovered = r;
      });
      const w2 = new Worker(
        'zd-q',
        async (job) => {
          recovered.push({ name: job.name, data: job.data });
          if (recovered.length === 3) resolveRecovered();
        },
        { embedded: false, connection: conn2, concurrency: 3 }
      );
      try {
        await done;
        expect(recovered.map((r) => r.name).sort()).toEqual(['b0', 'b1', 'single']);
        expect(recovered.find((r) => r.name === 'single')?.data).toEqual({
          nested: { arr: [1, '🚀', null] },
          ok: true,
        });
        expect(recovered.find((r) => r.name === 'b0')?.data).toEqual({ i: 0, msg: 'hello' });
        expect(recovered.find((r) => r.name === 'b1')?.data).toEqual({ i: 1, msg: 'world' });
      } finally {
        await w2.close();
        q2.close();
      }
    } finally {
      client.close();
      server.stop();
      qm.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('Wave 2: pipelined TCP chunk with mixed valid/invalid/binary/batch frames and consecutive framed encodes', async () => {
    // 1. 1,000 consecutive encodeFramedMessagePack slices held simultaneously remain intact across slab boundaries
    const retained: Uint8Array[] = [];
    for (let i = 0; i < 1000; i++) {
      retained.push(
        encodeFramedMessagePack({
          type: 'event',
          event: {
            eventType: 'completed',
            queue: 'q',
            jobId: `job-${i}`,
            timestamp: 1700000000 + i,
          },
          pad: i % 50 === 0 ? 'x'.repeat(2048) : 'ok',
        })
      );
    }
    for (let i = 0; i < retained.length; i++) {
      const f = retained[i];
      const len = ((f[0] << 24) | (f[1] << 16) | (f[2] << 8) | f[3]) >>> 0;
      expect(len).toBe(f.byteLength - 4);
      const dec = decodeMessagePack<{ event: { jobId: string } }>(f.subarray(4));
      expect(dec.event.jobId).toBe(`job-${i}`);
    }

    // 2. FrameParser.forEachFrame with Buffer chunk yields owned binary copies after decode
    const binWire = encodeFramedMessagePack({
      cmd: 'PUSH',
      queue: 'q',
      data: { b: new Uint8Array([9, 8, 7, 6]) },
    });
    const srcBuf = Buffer.from(binWire);
    const parser = new FrameParser();
    let decodedBin: Uint8Array | undefined;
    parser.forEachFrame(srcBuf, (frame) => {
      const dec = decodeTcpCommand<{ data: { b: Uint8Array } }>(frame);
      decodedBin = dec.data.b;
    });
    srcBuf.fill(0x55);
    expect(decodedBin).toBeDefined();
    expect(Array.from(decodedBin!)).toEqual([9, 8, 7, 6]);
    expect(decodedBin!.buffer.byteLength).toBe(4);

    // 3. Pipelined raw TCP chunk: [PUSH(valid), invalid opcode, PUSH(bin), PUSHB(3)] in one write
    const qm = new QueueManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    try {
      const f1 = encodeFramedMessagePack({
        cmd: 'PUSH',
        queue: 'pipe-q',
        name: 'p1',
        data: { n: 1 },
        reqId: 'r1',
      });
      const fBad = FrameParser.frame(new Uint8Array([0xc1]));
      const f2 = encodeFramedMessagePack({
        cmd: 'PUSH',
        queue: 'pipe-q',
        name: 'p2',
        data: { raw: new Uint8Array([4, 5, 6]) },
        reqId: 'r2',
      });
      const f3 = encodeFramedMessagePack({
        cmd: 'PUSHB',
        queue: 'pipe-q',
        jobs: [
          { name: 'b0', data: { k: 0 } },
          { name: 'b1', data: { k: 1 } },
          { name: 'b2', data: { k: 2 } },
        ],
        reqId: 'r3',
      });
      const combined = concatBytes(f1, fBad, f2, f3);

      const responses: Array<Record<string, unknown>> = [];
      let resolveAll!: () => void;
      const gotAll = new Promise<void>((r) => {
        resolveAll = r;
      });
      const respParser = new FrameParser();
      const sock = await Bun.connect({
        hostname: '127.0.0.1',
        port: server.server.port,
        socket: {
          data(_s, chunk) {
            respParser.forEachFrame(chunk, (frame) => {
              responses.push(decodeMessagePack<Record<string, unknown>>(frame));
              if (responses.length === 4) resolveAll();
            });
          },
          open() {},
          close() {},
          error() {},
        },
      });
      try {
        sock.write(combined);
        await gotAll;
      } finally {
        sock.end();
      }

      const byReq = new Map(responses.map((r) => [r.reqId ?? 'err', r]));
      expect(byReq.get('r1')?.ok).toBe(true);
      expect(byReq.get('err')?.ok).toBe(false);
      expect(byReq.get('r2')?.ok).toBe(true);
      expect(byReq.get('r3')?.ok).toBe(true);
      expect((byReq.get('r3')?.ids as string[]).length).toBe(3);

      const binJob = await qm.getJob(jobId(byReq.get('r2')!.id as string));
      expect(Array.from((binJob!.data as { raw: Uint8Array }).raw)).toEqual([4, 5, 6]);
    } finally {
      server.stop();
      qm.shutdown();
    }
  });

  test('Skeptic regression: duplicate cmd keys cannot smuggle RawMsgpackData into non-PUSH/PUSHB commands', async () => {
    const encStr = (s: string) => encodeMessagePack(s);

    // 1. { cmd: 'PUSH', cmd: 'Update', data: { ok: true } } -> mode MUST reset to 0 on second cmd
    const dupCmdBeforeData = concatBytes(
      new Uint8Array([0x83]),
      encStr('cmd'),
      encStr('PUSH'),
      encStr('cmd'),
      encStr('Update'),
      encStr('data'),
      encodeMessagePack({ ok: true })
    );
    const dec1 = decodeTcpCommand<{ cmd: string; data: unknown }>(dupCmdBeforeData);
    expect(dec1.cmd).toBe('Update');
    expect(dec1.data instanceof RawMsgpackData).toBe(false);
    expect(dec1.data).toEqual({ ok: true });

    // 2. { cmd: 'PUSH', data: { ok: true }, cmd: 'Update' } -> already-captured RawMsgpackData MUST unwrap
    const dupCmdAfterData = concatBytes(
      new Uint8Array([0x83]),
      encStr('cmd'),
      encStr('PUSH'),
      encStr('data'),
      encodeMessagePack({ ok: true }),
      encStr('cmd'),
      encStr('Update')
    );
    const dec2 = decodeTcpCommand<{ cmd: string; data: unknown }>(dupCmdAfterData);
    expect(dec2.cmd).toBe('Update');
    expect(dec2.data instanceof RawMsgpackData).toBe(false);
    expect(dec2.data).toEqual({ ok: true });

    // 3. { cmd: 'PUSHB', jobs: [{ data: { i: 1 } }], cmd: 'Other' } -> batch RawMsgpackData MUST unwrap
    const dupCmdAfterBatch = concatBytes(
      new Uint8Array([0x83]),
      encStr('cmd'),
      encStr('PUSHB'),
      encStr('jobs'),
      encodeMessagePack([{ name: 'j', data: { i: 1 } }]),
      encStr('cmd'),
      encStr('Other')
    );
    const dec3 = decodeTcpCommand<{ cmd: string; jobs: Array<{ data: unknown }> }>(
      dupCmdAfterBatch
    );
    expect(dec3.cmd).toBe('Other');
    expect(dec3.jobs[0].data instanceof RawMsgpackData).toBe(false);
    expect(dec3.jobs[0].data).toEqual({ i: 1 });

    // 4. Live TCP Update with duplicate cmd keys must NOT corrupt flow parent data or bypass __ reserved key guard
    const qm = new QueueManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: server.server.port };
    const flow = new FlowProducer({ embedded: false, connection: conn });
    try {
      const tree = await flow.add({
        name: 'parent',
        queueName: 'dup-cmd-parent',
        data: { initial: true },
        children: [{ name: 'child', queueName: 'dup-cmd-child', data: { c: 1 } }],
      });

      const sendRawFrame = async (payload: Uint8Array): Promise<Record<string, unknown>> => {
        const frame = FrameParser.frame(payload);
        let resolveResp!: (r: Record<string, unknown>) => void;
        const done = new Promise<Record<string, unknown>>((r) => {
          resolveResp = r;
        });
        const rp = new FrameParser();
        const sock = await Bun.connect({
          hostname: '127.0.0.1',
          port: server.server.port,
          socket: {
            data(_s, chunk) {
              rp.forEachFrame(chunk, (f) =>
                resolveResp(decodeMessagePack<Record<string, unknown>>(f))
              );
            },
            open() {},
            close() {},
            error() {},
          },
        });
        try {
          sock.write(frame);
          return await done;
        } finally {
          sock.end();
        }
      };

      // Reserved __ key must still be rejected even with smuggled PUSH prefix
      const badUpdate = concatBytes(
        new Uint8Array([0x85]),
        encStr('cmd'),
        encStr('PUSH'),
        encStr('data'),
        encodeMessagePack({ __childrenIds: ['evil'] }),
        encStr('cmd'),
        encStr('Update'),
        encStr('id'),
        encStr(tree.job.id),
        encStr('reqId'),
        encStr('r-bad')
      );
      const badResp = await sendRawFrame(badUpdate);
      expect(badResp.ok).toBe(false);

      // Valid Update with smuggled PUSH prefix must store clean object, never { bytes, decoded }
      const goodUpdate = concatBytes(
        new Uint8Array([0x85]),
        encStr('cmd'),
        encStr('PUSH'),
        encStr('data'),
        encodeMessagePack({ updated: true }),
        encStr('cmd'),
        encStr('Update'),
        encStr('id'),
        encStr(tree.job.id),
        encStr('reqId'),
        encStr('r-good')
      );
      const goodResp = await sendRawFrame(goodUpdate);
      expect(goodResp.ok).toBe(true);
      const stored = await qm.getJob(jobId(tree.job.id));
      expect(stored?.data).toMatchObject({ updated: true });
      expect((stored?.data as Record<string, unknown>).bytes).toBeUndefined();
    } finally {
      flow.close();
      server.stop();
      qm.shutdown();
    }
  });

  test('rawScan covers exact MAX_FAST_RAW_DATA_BYTES boundary, map16/array16, float32, and invalid UTF-8 map keys', () => {
    const pushPrefix = concatBytes(
      new Uint8Array([0x82]),
      encodeMessagePack('cmd'),
      encodeMessagePack('PUSH'),
      encodeMessagePack('data')
    );
    // Exact MAX_FAST_RAW_DATA_BYTES (5-byte str32 header + body = 1_400_000 bytes) stays RawMsgpackData
    const exactBody = 'a'.repeat(MAX_FAST_RAW_DATA_BYTES - 5);
    const exactEnc = encodeMessagePack(exactBody);
    expect(exactEnc.byteLength).toBe(MAX_FAST_RAW_DATA_BYTES);
    const decExact = decodeTcpCommand<{ data: unknown }>(concatBytes(pushPrefix, exactEnc));
    expect(decExact.data).toBeInstanceOf(RawMsgpackData);

    // MAX_FAST_RAW_DATA_BYTES + 1 falls back to normal decode
    const overBody = 'a'.repeat(MAX_FAST_RAW_DATA_BYTES - 4);
    const overEnc = encodeMessagePack(overBody);
    expect(overEnc.byteLength).toBe(MAX_FAST_RAW_DATA_BYTES + 1);
    const decOver = decodeTcpCommand<{ data: unknown }>(concatBytes(pushPrefix, overEnc));
    expect(decOver.data instanceof RawMsgpackData).toBe(false);
    expect((decOver.data as string).length).toBe(overBody.length);

    // map16 (>=16 keys), array16 (>=16 elems), and wire float32 (0xca) stay on fast path
    const map16: Record<string, unknown> = {};
    for (let i = 0; i < 20; i++) map16[`k${i}`] = i;
    const arr16 = Array.from({ length: 20 }, (_, i) => i);
    const decWide = decodeTcpCommand<{ data: unknown }>(
      encodeMessagePack({ cmd: 'PUSH', queue: 'q', name: 'w', data: { map16, arr16 } })
    );
    expect(decWide.data).toBeInstanceOf(RawMsgpackData);
    expect((decWide.data as RawMsgpackData).decode()).toEqual({ map16, arr16 });

    const f32Wire = concatBytes(pushPrefix, new Uint8Array([0xca, 0x3f, 0xc0, 0x00, 0x00]));
    const decF32 = decodeTcpCommand<{ data: unknown }>(f32Wire);
    expect(decF32.data).toBeInstanceOf(RawMsgpackData);
    expect((decF32.data as RawMsgpackData).decode()).toBe(1.5);

    // Invalid UTF-8 tail in a non-ASCII map key must rewind and throw /UTF-8/
    const badKeyMap = new Uint8Array([0x81, 0xa5, 0x61, 0x62, 0x63, 0xc0, 0x80, 0x01]);
    expect(() => decodeTcpCommand(concatBytes(pushPrefix, badKeyMap))).toThrow(/UTF-8/);
  });
});
