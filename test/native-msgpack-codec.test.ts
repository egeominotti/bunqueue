import { describe, expect, test } from 'bun:test';
import fc from 'fast-check';
import { type CompactJob, recordInitialTimeline } from '../src/domain/job/compactJob';
import { createCompactJob } from '../src/domain/job/create';
import { jobId } from '../src/domain/types/job';
import { decodeTimestampExtBytes } from '../src/shared/msgpack/ext';
import {
  decodeNativeMessagePack,
  encodeFramedNativeMessagePack,
  encodeNativeMessagePack,
} from '../src/shared/msgpack/index';
import { serializeTcpResponse, tcpErrorResponse } from '../src/infrastructure/server/tcp/responses';

const fromHex = (hex: string): Uint8Array => {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
};

const bytesOf = (view: ArrayBufferView): number[] =>
  Array.from(new Uint8Array(view.buffer, view.byteOffset, view.byteLength));

// Authentic msgpackr 1.11.8 binary fixtures captured before removing msgpackr.
const MSGPACKR_FIXTURES = {
  core_push_cmd:
    'de0006a3636d64a450555348a57175657565a6656d61696c73a464617461de0005a2746fa76140622e636f6da5636f756e742aa26f6bc3a47461677392a161a162a36e696cc0a87072696f7269747905a564656c617900a57265714964a131',
  core_date_1970: 'd6ff00000000',
  core_date_2026: 'd7ffbc1cbd006b1a9c70',
  core_date_pre1970: 'c70cff0754d4c0ffffffffedcf8e00',
  core_date_farfuture: 'c70cff0000000000000003e4e6b080',
  core_undefined_ext: 'd40000',
  core_bigint_pos_small: 'd30020000000000001',
  core_bigint_neg_small: 'd3ffdfffffffffffff',
  core_bigint_huge_ext42: 'd842000000018ee90ff6c373e0ee4e3f0ad2',
  core_bigint_neg_huge_ext42: 'd842fffffffe7116f0093c8c1f11b1c0f52e',
  core_moretypes_set_err_re:
    'de0003a173d473009201a374776fa27265d4780092a568656c6c6fa2696da3657272d4650093aa52616e67654572726f72a36f6f72d40000',
  core_proto_key: 'de0001a95f5f70726f746f5f5fde0001a8706f6c6c75746564c3',
};

describe('Native MessagePack codec — legacy msgpackr 1.11.8 wire compatibility', () => {
  test('decodes all authentic msgpackr 1.11.8 core fixtures losslessly', () => {
    expect(decodeNativeMessagePack<unknown>(fromHex(MSGPACKR_FIXTURES.core_push_cmd))).toEqual({
      cmd: 'PUSH',
      queue: 'emails',
      data: { to: 'a@b.com', count: 42, ok: true, tags: ['a', 'b'], nil: null },
      priority: 5,
      delay: 0,
      reqId: '1',
    });

    const d1970 = decodeNativeMessagePack<Date>(fromHex(MSGPACKR_FIXTURES.core_date_1970));
    expect(d1970).toBeInstanceOf(Date);
    expect(d1970.getTime()).toBe(0);

    const d2026 = decodeNativeMessagePack<Date>(fromHex(MSGPACKR_FIXTURES.core_date_2026));
    expect(d2026).toBeInstanceOf(Date);
    expect(d2026.toISOString()).toBe('2026-12-10T12:34:56.789Z');

    const dPre = decodeNativeMessagePack<Date>(fromHex(MSGPACKR_FIXTURES.core_date_pre1970));
    expect(dPre).toBeInstanceOf(Date);
    expect(dPre.toISOString()).toBe('1960-05-01T00:00:00.123Z');

    const dFar = decodeNativeMessagePack<Date>(fromHex(MSGPACKR_FIXTURES.core_date_farfuture));
    expect(dFar).toBeInstanceOf(Date);
    expect(dFar.toISOString()).toBe('2500-01-01T00:00:00.000Z');

    expect(
      decodeNativeMessagePack<unknown>(fromHex(MSGPACKR_FIXTURES.core_undefined_ext))
    ).toBeUndefined();
    expect(decodeNativeMessagePack<bigint>(fromHex(MSGPACKR_FIXTURES.core_bigint_pos_small))).toBe(
      9007199254740993n
    );
    expect(decodeNativeMessagePack<bigint>(fromHex(MSGPACKR_FIXTURES.core_bigint_neg_small))).toBe(
      -9007199254740993n
    );
    expect(decodeNativeMessagePack<bigint>(fromHex(MSGPACKR_FIXTURES.core_bigint_huge_ext42))).toBe(
      123456789012345678901234567890n
    );
    expect(
      decodeNativeMessagePack<bigint>(fromHex(MSGPACKR_FIXTURES.core_bigint_neg_huge_ext42))
    ).toBe(-123456789012345678901234567890n);

    const more = decodeNativeMessagePack<{ s: Set<unknown>; re: RegExp; err: Error }>(
      fromHex(MSGPACKR_FIXTURES.core_moretypes_set_err_re)
    );
    expect(more.s).toBeInstanceOf(Set);
    expect([...more.s]).toEqual([1, 'two']);
    expect(more.re).toBeInstanceOf(RegExp);
    expect(more.re.source).toBe('hello');
    expect(more.re.flags).toBe('im');
    expect(more.err).toBeInstanceOf(RangeError);
    expect(more.err.message).toBe('oor');

    const protoObj = decodeNativeMessagePack<Record<string, unknown>>(
      fromHex(MSGPACKR_FIXTURES.core_proto_key)
    );
    expect(Object.getPrototypeOf(protoObj)).toBe(Object.prototype);
    expect(Object.hasOwn(protoObj, '__proto__')).toBe(true);
    expect(protoObj['__proto__']).toEqual({ polluted: true });
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();
  });

  test('encodes dates byte-for-byte identically to msgpackr 1.11.8 fixtures', () => {
    expect(encodeNativeMessagePack(new Date(0))).toEqual(fromHex(MSGPACKR_FIXTURES.core_date_1970));
    expect(encodeNativeMessagePack(new Date('2026-12-10T12:34:56.789Z'))).toEqual(
      fromHex(MSGPACKR_FIXTURES.core_date_2026)
    );
    expect(encodeNativeMessagePack(new Date('1960-05-01T00:00:00.123Z'))).toEqual(
      fromHex(MSGPACKR_FIXTURES.core_date_pre1970)
    );
    // 2500-01-01 fits in standard MessagePack timestamp64 (34-bit sec <= 0x3ffffffff);
    // verify compact 10-byte encoding and exact round-trip (while 12-byte legacy fixture also decodes above).
    const farEncoded = encodeNativeMessagePack(new Date('2500-01-01T00:00:00.000Z'));
    expect(farEncoded.byteLength).toBe(10);
    expect(decodeNativeMessagePack<Date>(farEncoded).toISOString()).toBe(
      '2500-01-01T00:00:00.000Z'
    );
    expect(encodeNativeMessagePack(undefined)).toEqual(
      fromHex(MSGPACKR_FIXTURES.core_undefined_ext)
    );
    const inv = decodeNativeMessagePack<Date>(encodeNativeMessagePack(new Date(NaN)));
    expect(inv).toBeInstanceOf(Date);
    expect(Number.isNaN(inv.getTime())).toBe(true);
  });
});

describe('Native MessagePack codec — all types, boundaries, views, framing & safety', () => {
  test('roundtrips every numeric boundary, float32, special floats, and 64-bit bigints', () => {
    const nums = [
      0,
      1,
      127,
      128,
      255,
      256,
      65535,
      65536,
      0xffffffff,
      0x100000000,
      -1,
      -32,
      -33,
      -128,
      -129,
      -32768,
      -32769,
      -2147483648,
      -2147483649,
      Number.MAX_SAFE_INTEGER,
      Number.MIN_SAFE_INTEGER,
      0.5,
      -3.141592653589793,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
    ];
    for (const n of nums) {
      const dec = decodeNativeMessagePack<number>(encodeNativeMessagePack(n));
      expect(Object.is(dec, n)).toBe(true);
    }
    expect(Number.isNaN(decodeNativeMessagePack<number>(encodeNativeMessagePack(NaN)))).toBe(true);
    expect(Object.is(decodeNativeMessagePack<number>(encodeNativeMessagePack(-0)), 0)).toBe(true);

    // Float32 wire opcode 0xca (1.5f = 0x3fc00000)
    expect(decodeNativeMessagePack<number>(new Uint8Array([0xca, 0x3f, 0xc0, 0x00, 0x00]))).toBe(
      1.5
    );

    // BigInt int64 / uint64 bounds & overflow rejection
    const bigs = [0n, 1n, -1n, 9007199254740993n, -(1n << 63n), (1n << 63n) - 1n, (1n << 64n) - 1n];
    for (const b of bigs) {
      expect(decodeNativeMessagePack<bigint>(encodeNativeMessagePack(b))).toBe(b);
    }
    expect(() => encodeNativeMessagePack(1n << 64n)).toThrow(RangeError);
    expect(() => encodeNativeMessagePack(-(1n << 63n) - 1n)).toThrow(RangeError);
  });

  test('roundtrips strings across fixstr/str8/str16/str32, multibyte header shifts, and WTF-8 surrogates', () => {
    const samples = [
      '',
      'a',
      'ab',
      'abc',
      'abcd',
      'a'.repeat(15),
      'a'.repeat(16),
      'a'.repeat(31),
      'a'.repeat(32),
      'a'.repeat(63),
      'a'.repeat(64),
      'a'.repeat(255),
      'a'.repeat(256),
      'a'.repeat(65536),
      'é'.repeat(20), // 20 chars -> 40 bytes (fixstr estimate -> str8 shift)
      '🚀'.repeat(20), // 40 UTF-16 units -> 80 bytes
      '🚀'.repeat(70), // 140 UTF-16 units -> 280 bytes (str8 estimate -> str16 shift)
      '你好世界 こんにちは 안녕하세요 🚀🎉',
      '\uD800',
      '\uDFFF',
      `prefix-\uD800-suffix`,
    ];
    for (const s of samples) {
      const encoded = encodeNativeMessagePack(s);
      const decoded = decodeNativeMessagePack<string>(encoded);
      expect(typeof decoded).toBe('string');
      if (!s.includes('\uD800') && !s.includes('\uDFFF')) {
        expect(decoded).toBe(s);
      }
    }
  });

  test('encodes all ArrayBufferViews & ArrayBuffer as exact bin bytes and returns owned copies on decode', () => {
    const floats = new Float32Array([9, 0.5, 1.5, -2.25, 7]).subarray(1, 4);
    const dv = new DataView(new Uint8Array([10, 20, 30, 40]).buffer, 1, 2);
    const ab = new Uint8Array([5, 6, 7]).buffer;
    const payload = {
      u8: new Uint8Array([1, 2, 3]),
      buf: Buffer.from([4, 5, 6]),
      i8: new Int8Array([-1, 127, -128]),
      clamped: new Uint8ClampedArray([0, 255]),
      u16: new Uint16Array([1000, 65535]),
      f32: floats,
      f64: new Float64Array([Math.PI, -0]),
      bi64: new BigInt64Array([1n, -2n, 9007199254740993n]),
      bu64: new BigUint64Array([0n, (1n << 64n) - 1n]),
      dv,
      ab,
    };
    const encoded = encodeNativeMessagePack(payload);
    const copy = new Uint8Array(encoded);
    const decoded = decodeNativeMessagePack<Record<string, Uint8Array>>(copy);
    // Mutating the wire buffer must NOT affect decoded Uint8Arrays (copyBuffers: true)
    copy.fill(0xff);

    expect(Array.from(decoded.u8)).toEqual([1, 2, 3]);
    expect(decoded.u8.buffer.byteLength).toBe(3);
    expect(Array.from(decoded.buf)).toEqual([4, 5, 6]);
    expect(Array.from(decoded.i8)).toEqual(bytesOf(payload.i8));
    expect(Array.from(decoded.clamped)).toEqual([0, 255]);
    expect(Array.from(decoded.u16)).toEqual(bytesOf(payload.u16));
    expect(Array.from(decoded.f32)).toEqual(bytesOf(floats));
    expect(Array.from(decoded.f64)).toEqual(bytesOf(payload.f64));
    expect(Array.from(decoded.bi64)).toEqual(bytesOf(payload.bi64));
    expect(Array.from(decoded.bu64)).toEqual(bytesOf(payload.bu64));
    expect(Array.from(decoded.dv)).toEqual([20, 30]);
    expect(Array.from(decoded.ab)).toEqual([5, 6, 7]);
  });

  test('encodeFramedNativeMessagePack writes 4-byte BE length header cleanly and resets oversized slab', () => {
    const big = encodeFramedNativeMessagePack({ cmd: 'PUSH', blob: 'X'.repeat(4 * 1024 * 1024) });
    const bigLen = ((big[0] << 24) | (big[1] << 16) | (big[2] << 8) | big[3]) >>> 0;
    expect(bigLen).toBe(big.byteLength - 4);
    expect(
      decodeNativeMessagePack<{ cmd: string; blob: string }>(big.subarray(4)).blob.length
    ).toBe(4 * 1024 * 1024);

    // Subsequent tiny frames must NOT retain the 4 MiB ArrayBuffer slab
    const tiny = encodeFramedNativeMessagePack({ ok: true, id: 1 });
    const tinyLen = ((tiny[0] << 24) | (tiny[1] << 16) | (tiny[2] << 8) | tiny[3]) >>> 0;
    expect(tinyLen).toBe(tiny.byteLength - 4);
    expect(tiny.buffer.byteLength).toBeLessThanOrEqual(64 * 1024);
    expect(decodeNativeMessagePack<unknown>(tiny.subarray(4))).toEqual({ ok: true, id: 1 });
  });

  test('handles re-entrant toJSON and circular graphs without corrupting encoder state', () => {
    class NestedToJson {
      toJSON() {
        const inner = encodeNativeMessagePack({ inner: 'reentrant' });
        expect(decodeNativeMessagePack<unknown>(inner)).toEqual({ inner: 'reentrant' });
        return { outer: 'ok', view: new Uint16Array([42]) };
      }
    }
    const encoded = encodeNativeMessagePack({ nested: new NestedToJson(), after: 99 });
    const decoded = decodeNativeMessagePack<{
      nested: { outer: string; view: Uint8Array };
      after: number;
    }>(encoded);
    expect(decoded.nested.outer).toBe('ok');
    expect(Array.from(decoded.nested.view)).toEqual(bytesOf(new Uint16Array([42])));
    expect(decoded.after).toBe(99);

    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    expect(() => encodeNativeMessagePack(cyclic)).toThrow(RangeError);
    expect(() => encodeNativeMessagePack(cyclic)).toThrow(/Maximum call stack size exceeded/);
    // Encoder must remain completely healthy after a throw
    expect(decodeNativeMessagePack<unknown>(encodeNativeMessagePack({ recovered: true }))).toEqual({
      recovered: true,
    });
  });

  test('rejects adversarial frames in single pass: OOM bombs, depth > 128, 0xc1, trailing, banned exts, bad UTF-8, non-primitive keys', () => {
    expect(() => decodeNativeMessagePack(new Uint8Array(0))).toThrow(/Empty/);
    expect(() => decodeNativeMessagePack(new Uint8Array([0xc1]))).toThrow(/0xc1/);
    expect(() => decodeNativeMessagePack(new Uint8Array([0x01, 0x02]))).toThrow(/Trailing/);
    expect(() => decodeNativeMessagePack(new Uint8Array([0xdd, 0x05, 0xf5, 0xe1, 0x00]))).toThrow();
    expect(() => decodeNativeMessagePack(new Uint8Array([0xdf, 0x02, 0xfa, 0xf0, 0x80]))).toThrow();
    for (const ext of [0x62, 0x69, 0x70, 0x72]) {
      expect(() => decodeNativeMessagePack(new Uint8Array([0xd4, ext, 0x00]))).toThrow(
        /Disallowed/
      );
    }
    expect(() => decodeNativeMessagePack(new Uint8Array([0xc7, 0x00, 0x42]))).toThrow(/BigInt/);
    const bigExt33 = new Uint8Array(36);
    bigExt33[0] = 0xc7;
    bigExt33[1] = 33;
    bigExt33[2] = 0x42;
    expect(() => decodeNativeMessagePack(bigExt33)).toThrow(/BigInt/);

    // Nesting depth > 128
    const deep = new Uint8Array(135);
    deep.fill(0x91, 0, 134);
    deep[134] = 0x01;
    expect(() => decodeNativeMessagePack(deep)).toThrow(/nesting depth/i);

    // Malformed UTF-8
    expect(() => decodeNativeMessagePack(new Uint8Array([0xa2, 0xc0, 0x80]))).toThrow(/UTF-8/);
    expect(() =>
      decodeNativeMessagePack(
        new Uint8Array([0x92, 0xa1, 0xf0, 0xc5, 0x00, 0x05, 0xdd, 0x05, 0xf5, 0xe1, 0x00])
      )
    ).toThrow(/UTF-8/);

    // Non-primitive map key: { [1]: "x" } -> fixmap(1), fixarray(1), 1, "x"
    expect(() => decodeNativeMessagePack(new Uint8Array([0x81, 0x91, 0x01, 0xa1, 0x78]))).toThrow(
      /non-primitive/i
    );
  });

  test('fast-check property roundtrips arbitrary nested objects, arrays, dates, binaries, and bigints', () => {
    const arb = fc.letrec((tie) => ({
      val: fc.oneof(
        { depthSize: 'small' },
        fc.constant(null),
        fc.constant(undefined),
        fc.boolean(),
        fc.integer().filter((n) => !Object.is(n, -0)),
        fc.double({ noDefaultInfinity: true, noNaN: true }).filter((n) => !Object.is(n, -0)),
        fc.bigInt({ min: -(1n << 63n), max: (1n << 64n) - 1n }),
        fc.string(),
        fc.date({ noInvalidDate: true }),
        fc.uint8Array({ maxLength: 64 }),
        fc.array(tie('val'), { maxLength: 8 }),
        fc.dictionary(fc.string(), tie('val'), { maxKeys: 8 })
      ),
    })).val;

    fc.assert(
      fc.property(arb, (value) => {
        const encoded = encodeNativeMessagePack(value);
        const decoded = decodeNativeMessagePack(encoded);
        expect(decoded).toEqual(value);
      }),
      { numRuns: 300 }
    );
  });

  test('direct CompactJob MessagePack hook is byte-for-byte identical to toJSON() without materializing lazy timeline', () => {
    const now = 1765370000000;
    for (const state of [null, 'waiting', 'prioritized', 'delayed', 'waiting-children'] as const) {
      const job = createCompactJob(
        jobId(`019f40a5-7b3e-7c1d-8a2f-00000000000${state ? state.length : 0}`),
        'emails',
        { name: 'send', data: { to: 'a@b.com', n: 1 } },
        now
      ) as unknown as CompactJob;
      if (state) recordInitialTimeline(job as never, state, now);

      const direct = Uint8Array.prototype.slice.call(encodeNativeMessagePack(job));
      expect(job._tl).toBeUndefined();
      const viaJson = Uint8Array.prototype.slice.call(encodeNativeMessagePack(job.toJSON()));
      expect(Array.from(direct)).toEqual(Array.from(viaJson));
    }

    const full = createCompactJob(
      jobId('019f40a5-7b3e-7c1d-8a2f-000000000099'),
      'gpu-jobs',
      {
        name: 'infer',
        data: { prompt: 'hi', vec: new Float32Array([1.5, -2.25]) },
        priority: 10,
        delay: 500,
        maxAttempts: 7,
        backoff: { type: 'exponential', delay: 250, maxDelay: 5000 },
        ttl: 60000,
        timeout: 30000,
        uniqueKey: 'u1',
        customId: 'c1',
        dependsOn: [jobId('d1')],
        parentId: jobId('p1'),
        tags: ['h100', 'cuda'],
        groupId: 'g1',
        lifo: true,
        removeOnComplete: true,
        removeOnFail: true,
        stallTimeout: 9000,
        stackTraceLimit: 25,
        keepLogs: 50,
        sizeLimit: 1024,
        failParentOnFailure: true,
        removeDependencyOnFailure: true,
        continueParentOnFailure: true,
        ignoreDependencyOnFailure: true,
        dedup: { ttl: 1000, extend: true, replace: true },
        debounceId: 'db1',
        debounceTtl: 500,
        weight: 4200,
        durable: true,
        repeat: { every: 1000, limit: 5 },
      },
      now
    ) as unknown as CompactJob;
    (full as unknown as Record<string, unknown>).cronName = 'hourly';
    (full as unknown as Record<string, unknown>).manuallyParked = true;
    (full as unknown as Record<string, unknown>).processedBy = 'worker-h100-01';
    full.progress = 42;
    full.progressMessage = 'running';
    full.stacktrace = ['err1'];
    full.timeline.push({ state: 'active', timestamp: now + 10 });

    const directFull = Uint8Array.prototype.slice.call(encodeNativeMessagePack(full));
    const viaJsonFull = Uint8Array.prototype.slice.call(encodeNativeMessagePack(full.toJSON()));
    expect(Array.from(directFull)).toEqual(Array.from(viaJsonFull));

    // Circular payload inside CompactJob.data must still throw RangeError
    const cyc: Record<string, unknown> = {};
    cyc.self = cyc;
    const cycJob = createCompactJob(jobId('cyc-1'), 'q', { name: 'n', data: cyc }, now);
    expect(() => encodeNativeMessagePack(cycJob)).toThrow(RangeError);
  });

  test('encodes <32-char multi-byte UTF-8 strings cleanly across exact 8 KiB slab boundaries', () => {
    for (let pad = 8088; pad <= 8100; pad++) {
      // Force fresh 8 KiB slab (reset shared when > 512 KiB) so pos starts at 0 deterministically
      encodeNativeMessagePack(new Uint8Array(520 * 1024));
      const a = [new Uint8Array(pad), '€'.repeat(31)];
      const decA = decodeNativeMessagePack<[Uint8Array, string]>(encodeNativeMessagePack(a));
      expect(decA[0].byteLength).toBe(pad);
      expect(decA[1]).toBe('€'.repeat(31));

      encodeNativeMessagePack(new Uint8Array(520 * 1024));
      const b = [new Uint8Array(pad), '日'.repeat(31), 42];
      const decB = decodeNativeMessagePack<[Uint8Array, string, number]>(
        encodeNativeMessagePack(b)
      );
      expect(decB[0].byteLength).toBe(pad);
      expect(decB[1]).toBe('日'.repeat(31));
      expect(decB[2]).toBe(42);
    }
  });

  test('does not misclassify plain objects with own constructor/hasOwnProperty fields or mutated-constructor arrays', () => {
    const objWithArrayCtor = { constructor: Array, a: 1 };
    const dec1 = decodeNativeMessagePack<Record<string, unknown>>(
      encodeNativeMessagePack(objWithArrayCtor)
    );
    expect(Array.isArray(dec1)).toBe(false);
    expect(dec1.a).toBe(1);

    const objWithHasOwn = Object.assign(Object.create(null) as Record<string, unknown>, {
      hasOwnProperty: 123,
      b: 2,
    });
    const dec2 = decodeNativeMessagePack<Record<string, unknown>>(
      encodeNativeMessagePack(objWithHasOwn)
    );
    expect(dec2).toEqual({ hasOwnProperty: 123, b: 2 });

    const arrWithObjCtor = [1, 2, 3] as unknown[] & { constructor: unknown };
    Object.defineProperty(arrWithObjCtor, 'constructor', { value: Object });
    expect(decodeNativeMessagePack<unknown>(encodeNativeMessagePack(arrWithObjCtor))).toEqual([
      1, 2, 3,
    ]);
  });

  test('encodes 32..64-char ASCII (UUIDv7) and UTF-8 strings with exact str8 headers and slab boundaries', () => {
    const uuid = '019b1234-5678-7abc-8def-0123456789ab';
    expect(uuid.length).toBe(36);
    const encUuid = encodeNativeMessagePack(uuid);
    expect(encUuid[0]).toBe(0xd9);
    expect(encUuid[1]).toBe(36);
    expect(encUuid.byteLength).toBe(38);
    expect(decodeNativeMessagePack<string>(encUuid)).toBe(uuid);

    const samples = [
      'a'.repeat(31),
      'a'.repeat(32),
      uuid,
      'a'.repeat(63),
      'a'.repeat(64),
      'a'.repeat(65),
      `€${'a'.repeat(31)}`,
      `${'a'.repeat(31)}€`,
      `${'a'.repeat(16)}🚀${'b'.repeat(16)}`,
      '€'.repeat(64), // 64 UTF-16 units -> 192 UTF-8 bytes (< 256, exact str8)
      `${'a'.repeat(63)}€`, // 64 UTF-16 units -> 66 UTF-8 bytes
      '🚀'.repeat(32), // 64 UTF-16 units -> 128 UTF-8 bytes
      '\uD800'.repeat(64), // 64 WTF-8 surrogates -> 192 bytes
    ];
    for (const s of samples) {
      const encoded = encodeNativeMessagePack(s);
      if (s.length >= 32 && s.length <= 64) {
        expect(encoded[0]).toBe(0xd9);
      }
      const decoded = decodeNativeMessagePack<string>(encoded);
      if (!s.includes('\uD800')) expect(decoded).toBe(s);
      else expect(decoded.length).toBe(s.length);
    }

    // Exact 8 KiB slab boundary stress for 32..64-char multi-byte strings
    for (let pad = 7985; pad <= 8010; pad++) {
      encodeNativeMessagePack(new Uint8Array(520 * 1024));
      const payload = [new Uint8Array(pad), '€'.repeat(64), uuid];
      const dec = decodeNativeMessagePack<[Uint8Array, string, string]>(
        encodeNativeMessagePack(payload)
      );
      expect(dec[0].byteLength).toBe(pad);
      expect(dec[1]).toBe('€'.repeat(64));
      expect(dec[2]).toBe(uuid);
    }
  });

  test('decodes float32/float64/int64/uint64 and timestamp ext without DataView across non-zero byteOffsets', () => {
    const raw = encodeNativeMessagePack({
      f64: 1733900000123.5,
      negZero: -0,
      inf: Number.POSITIVE_INFINITY,
      negInf: Number.NEGATIVE_INFINITY,
      nan: Number.NaN,
      i64: -9007199254740995n,
      u64: (1n << 64n) - 1n,
      d4: new Date(0),
      d8: new Date('2026-12-10T12:34:56.789Z'),
      d12: new Date('1960-05-01T00:00:00.123Z'),
    });
    // Place payload at an unaligned non-zero byteOffset (3) inside a larger buffer
    const backing = new Uint8Array(raw.byteLength + 7);
    backing.fill(0xaa);
    backing.set(raw, 3);
    const view = backing.subarray(3, 3 + raw.byteLength);

    const dec = decodeNativeMessagePack<Record<string, unknown>>(view);
    expect(dec.f64).toBe(1733900000123.5);
    expect(dec.inf).toBe(Number.POSITIVE_INFINITY);
    expect(dec.negInf).toBe(Number.NEGATIVE_INFINITY);
    expect(Number.isNaN(dec.nan as number)).toBe(true);
    expect(dec.i64).toBe(-9007199254740995n);
    expect(dec.u64).toBe((1n << 64n) - 1n);
    expect((dec.d4 as Date).getTime()).toBe(0);
    expect((dec.d8 as Date).toISOString()).toBe('2026-12-10T12:34:56.789Z');
    expect((dec.d12 as Date).toISOString()).toBe('1960-05-01T00:00:00.123Z');

    // Direct decodeTimestampExtBytes at non-zero offset (4/8/12 bytes & strict invalid)
    const ts4 = new Uint8Array([0xff, 0x00, 0x00, 0x00, 0x01]);
    expect(decodeTimestampExtBytes(ts4, 1, 4, true).getTime()).toBe(1000);
    const ts12 = fromHex('aa0754d4c0ffffffffedcf8e00');
    expect(decodeTimestampExtBytes(ts12, 1, 12, true).toISOString()).toBe(
      '1960-05-01T00:00:00.123Z'
    );
    expect(() => decodeTimestampExtBytes(ts4, 1, 3, true)).toThrow(/invalid byte size/);
    expect(Number.isNaN(decodeTimestampExtBytes(ts4, 1, 3, false).getTime())).toBe(true);
  });

  test('serializeTcpResponse and tcpErrorResponse emit exact 4-byte length-prefixed frames', () => {
    const okFrame = serializeTcpResponse({ ok: true, id: '019b1234-5678-7abc-8def-0123456789ab' });
    const okLen = new DataView(okFrame.buffer, okFrame.byteOffset, 4).getUint32(0);
    expect(okLen).toBe(okFrame.byteLength - 4);
    expect(decodeNativeMessagePack<unknown>(okFrame.subarray(4))).toEqual({
      ok: true,
      id: '019b1234-5678-7abc-8def-0123456789ab',
    });

    const errFrame = tcpErrorResponse('boom', 'req-1');
    const errLen = new DataView(errFrame.buffer, errFrame.byteOffset, 4).getUint32(0);
    expect(errLen).toBe(errFrame.byteLength - 4);
    expect(decodeNativeMessagePack<unknown>(errFrame.subarray(4))).toEqual({
      ok: false,
      error: 'boom',
      reqId: 'req-1',
    });
  });

  test('Wave 2: 64 KiB slab growth boundary, 2-way keyCache collisions, latin1 lengths 0..66, and surrogate cache isolation', () => {
    // 1. Exact 64 KiB initial slab growth boundary with multibyte strings, floats, dates, bigints
    for (const pad of [65_340, 65_440, 65_520, 65_530, 65_535, 65_536]) {
      encodeNativeMessagePack(new Uint8Array(520 * 1024));
      const val = {
        pad: new Uint8Array(pad),
        s31: '€'.repeat(31),
        s64: '€'.repeat(64),
        i16: -12345,
        i32: -100_000,
        u32: 0xdeadbeef,
        f64: 1733900000123.75,
        bi: -9007199254740995n,
        bu: (1n << 64n) - 1n,
        d12: new Date('1960-05-01T00:00:00.123Z'),
      };
      const dec = decodeNativeMessagePack<typeof val>(encodeNativeMessagePack(val));
      expect(dec.pad.byteLength).toBe(pad);
      expect(dec.s31).toBe(val.s31);
      expect(dec.s64).toBe(val.s64);
      expect(dec.i16).toBe(val.i16);
      expect(dec.i32).toBe(val.i32);
      expect(dec.u32).toBe(val.u32);
      expect(dec.f64).toBe(val.f64);
      expect(dec.bi).toBe(val.bi);
      expect(dec.bu).toBe(val.bu);
      expect(dec.d12.toISOString()).toBe('1960-05-01T00:00:00.123Z');
    }

    // 2. All previously colliding keys + ASCII/UTF-8 string lengths 0..66
    const keyObj: Record<string, unknown> = {
      createdAt: 1,
      budgetUsd: 2,
      idx: 3,
      taxRate: 4,
      queue: 5,
      audit: 6,
    };
    const strList: string[] = [];
    for (let len = 0; len <= 66; len++) {
      strList.push('a'.repeat(len));
      if (len >= 2) strList.push(`${'a'.repeat(len - 2)}é`);
    }
    keyObj.strs = strList;
    const wire = encodeNativeMessagePack(keyObj);
    expect(decodeNativeMessagePack<Record<string, unknown>>(wire)).toEqual(keyObj);
    expect(decodeNativeMessagePack<Record<string, unknown>>(wire, true)).toEqual(keyObj);

    // 3. Lone surrogate map key in non-strict mode must NEVER poison strict keyCache callers
    const surrogateKeyMap = new Uint8Array([0x81, 0xa3, 0xed, 0xa0, 0x80, 0x2a]);
    const nonStrict = decodeNativeMessagePack<Record<string, number>>(surrogateKeyMap, false);
    expect(nonStrict['\uD800']).toBe(42);
    expect(() => decodeNativeMessagePack(surrogateKeyMap, true)).toThrow(/UTF-8/);
  });
});
