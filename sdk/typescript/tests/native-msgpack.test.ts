import { describe, expect, test } from 'bun:test';
import fc from 'fast-check';
import { decodeFrame } from '../src/frame.js';
import { decodeMessagePackFrame } from '../src/msgpack-decode.js';
import { encodeMessagePack } from '../src/msgpack-encode.js';
import { serializeCommand } from '../src/serialization.js';

describe('SDK zero-dependency native MessagePack codec', () => {
  test('roundtrips wire payloads, dates, binaries (owned copyBuffers), and __proto__ safely', () => {
    const payload = {
      ok: true,
      id: 'job-123',
      n: 42,
      neg: -99999,
      flt: 3.14159,
      nil: null,
      at: new Date('2026-12-10T12:34:56.789Z'),
      pre: new Date('1960-05-01T00:00:00.123Z'),
      bin: new Uint8Array([7, 8, 9]),
      tags: ['ai', 'gpu', '🚀', '日本語'],
    };
    const wire = encodeMessagePack(payload);
    const mutable = Buffer.from(wire);
    const decoded = decodeMessagePackFrame(mutable) as typeof payload;
    mutable.fill(0xff);

    expect(decoded.ok).toBe(true);
    expect(decoded.id).toBe('job-123');
    expect(decoded.n).toBe(42);
    expect(decoded.neg).toBe(-99999);
    expect(decoded.flt).toBeCloseTo(3.14159, 6);
    expect(decoded.nil).toBeNull();
    expect(decoded.at).toBeInstanceOf(Date);
    expect(decoded.at.toISOString()).toBe('2026-12-10T12:34:56.789Z');
    expect(decoded.pre.toISOString()).toBe('1960-05-01T00:00:00.123Z');
    expect(decoded.bin).toBeInstanceOf(Uint8Array);
    expect(Array.from(decoded.bin)).toEqual([7, 8, 9]);
    expect(decoded.bin.buffer.byteLength).toBe(3);
    expect(decoded.tags).toEqual(['ai', 'gpu', '🚀', '日本語']);

    // __proto__ safe own property without polluting Object.prototype
    const protoWire = Buffer.from('de0001a95f5f70726f746f5f5fde0001a8706f6c6c75746564c3', 'hex');
    const protoObj = decodeMessagePackFrame(protoWire) as Record<string, unknown>;
    expect(Object.getPrototypeOf(protoObj)).toBe(Object.prototype);
    expect(Object.hasOwn(protoObj, '__proto__')).toBe(true);
    expect(protoObj['__proto__']).toEqual({ polluted: true });
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();
  });

  test('enforces strict RFC 3629 UTF-8, ext whitelist (0x00/0xff/0x42), depth <= 128, and OOM bounds', () => {
    // Rejects lone UTF-8 surrogates (0xED 0xA0 0x80)
    expect(() => decodeMessagePackFrame(Buffer.from([0xa3, 0xed, 0xa0, 0x80]))).toThrow(/UTF-8/);
    // Rejects overlong UTF-8 and truncated UTF-8
    expect(() => decodeMessagePackFrame(Buffer.from([0xa2, 0xc0, 0x80]))).toThrow(/UTF-8/);
    expect(() => decodeMessagePackFrame(Buffer.from([0xa2, 0xe2, 0x82]))).toThrow(/UTF-8/);

    // Whitelisted extensions work
    expect(decodeMessagePackFrame(Buffer.from([0xd4, 0x00, 0x00]))).toBeUndefined();
    expect(decodeMessagePackFrame(Buffer.from([0xd6, 0xff, 0, 0, 0, 0]))).toEqual(new Date(0));
    expect(decodeMessagePackFrame(Buffer.from('d842000000018ee90ff6c373e0ee4e3f0ad2', 'hex'))).toBe(
      123456789012345678901234567890n
    );

    // Invalid ext sizes & disallowed extensions are rejected
    expect(() => decodeMessagePackFrame(Buffer.from([0xc7, 0x02, 0x00, 0, 0]))).toThrow(
      /undefined extension/
    );
    expect(() => decodeMessagePackFrame(Buffer.from([0xd4, 0xff, 0xff]))).toThrow(
      /timestamp extension/
    );
    expect(() => decodeMessagePackFrame(Buffer.from([0xc7, 0x00, 0x42]))).toThrow(
      /BigInt extension/
    );
    for (const ext of [0x62, 0x65, 0x69, 0x70, 0x72, 0x73, 0x74, 0x78]) {
      expect(() => decodeMessagePackFrame(Buffer.from([0xd4, ext, 0x00]))).toThrow(/Disallowed/);
    }

    // OOM bombs, 0xc1, trailing bytes, depth > 128, non-primitive map key
    expect(() => decodeMessagePackFrame(Buffer.alloc(0))).toThrow(/Empty/);
    expect(() => decodeMessagePackFrame(Buffer.from([0xc1]))).toThrow(/0xc1/);
    expect(() => decodeMessagePackFrame(Buffer.from([0x01, 0x02]))).toThrow(/Trailing/);
    expect(() => decodeMessagePackFrame(Buffer.from([0xdd, 0x05, 0xf5, 0xe1, 0x00]))).toThrow(
      /exceeds frame/
    );
    expect(() => decodeMessagePackFrame(Buffer.from([0x81, 0x91, 0x01, 0xa1, 0x78]))).toThrow(
      /non-primitive/
    );
    const deep = Buffer.alloc(135, 0x91);
    deep[134] = 0x01;
    expect(() => decodeMessagePackFrame(deep)).toThrow(/nesting depth/);
  });

  test('serializeCommand bounds slab retention and decodes via decodeFrame', () => {
    const big = serializeCommand(
      { cmd: 'PUSH', queue: 'q', data: 'A'.repeat(2 * 1024 * 1024) },
      'r1'
    );
    expect(big.readUInt32BE(0)).toBe(big.length - 4);
    const tiny = serializeCommand({ cmd: 'Ping' }, 'r2');
    expect(tiny.buffer.byteLength).toBeLessThanOrEqual(64 * 1024);
    expect(decodeFrame(tiny.subarray(4))).toEqual({ cmd: 'Ping', reqId: 'r2' });
  });

  test('fast-check roundtrip over arbitrary SDK wire values', () => {
    const arb = fc.letrec((tie) => ({
      val: fc.oneof(
        { depthSize: 'small' },
        fc.constant(null),
        fc.boolean(),
        fc.integer().filter((n) => !Object.is(n, -0)),
        fc.double({ noDefaultInfinity: true, noNaN: true }).filter((n) => !Object.is(n, -0)),
        fc.string(),
        fc.date({ noInvalidDate: true }),
        fc.uint8Array({ maxLength: 32 }),
        fc.array(tie('val'), { maxLength: 6 }),
        fc.dictionary(fc.string(), tie('val'), { maxKeys: 6 })
      ),
    })).val;

    fc.assert(
      fc.property(arb, (value) => {
        const encoded = encodeMessagePack(value);
        expect(decodeMessagePackFrame(encoded)).toEqual(value);
      }),
      { numRuns: 200 }
    );
  });

  test('handles exact 8 KiB slab-boundary multi-byte strings, hasOwnProperty shadowing, and Invalid Date cleanly', () => {
    for (let pad = 8088; pad <= 8100; pad++) {
      encodeMessagePack(new Uint8Array(520 * 1024));
      const a = [new Uint8Array(pad), '€'.repeat(31)];
      const decA = decodeMessagePackFrame(encodeMessagePack(a)) as [Uint8Array, string];
      expect(decA[0].byteLength).toBe(pad);
      expect(decA[1]).toBe('€'.repeat(31));

      encodeMessagePack(new Uint8Array(520 * 1024));
      const b = [new Uint8Array(pad), '日'.repeat(31), 42];
      const decB = decodeMessagePackFrame(encodeMessagePack(b)) as [Uint8Array, string, number];
      expect(decB[0].byteLength).toBe(pad);
      expect(decB[1]).toBe('日'.repeat(31));
      expect(decB[2]).toBe(42);
    }

    const shadowed = { hasOwnProperty: 123, ok: true };
    expect(decodeMessagePackFrame(encodeMessagePack(shadowed))).toEqual(shadowed);

    expect(() => encodeMessagePack(new Date(NaN))).toThrow(RangeError);
    expect(() => encodeMessagePack(new Date(NaN))).toThrow(/Invalid Date/);
    expect(decodeMessagePackFrame(encodeMessagePack({ healthy: true }))).toEqual({ healthy: true });
  });

  test('encodes 32..64-char ASCII UUIDv7 and UTF-8 strings cleanly and decodes unaligned numeric views', () => {
    const uuid = '019b1234-5678-7abc-8def-0123456789ab';
    const encUuid = encodeMessagePack(uuid);
    expect(encUuid[0]).toBe(0xd9);
    expect(encUuid[1]).toBe(36);
    expect(decodeMessagePackFrame(encUuid)).toBe(uuid);

    for (const s of [
      'a'.repeat(32),
      'a'.repeat(64),
      'a'.repeat(65),
      `€${'a'.repeat(31)}`,
      `${'a'.repeat(31)}€`,
      '€'.repeat(64),
      '🚀'.repeat(32),
    ]) {
      expect(decodeMessagePackFrame(encodeMessagePack(s))).toBe(s);
    }

    const raw = encodeMessagePack({
      ts: 1733900000123.5,
      d4: new Date(0),
      d8: new Date('2026-12-10T12:34:56.789Z'),
      d12: new Date('1960-05-01T00:00:00.123Z'),
    });
    const backing = new Uint8Array(raw.byteLength + 5);
    backing.fill(0x55);
    backing.set(raw, 3);
    const dec = decodeMessagePackFrame(backing.subarray(3, 3 + raw.byteLength)) as Record<
      string,
      unknown
    >;
    expect(dec.ts).toBe(1733900000123.5);
    expect((dec.d4 as Date).getTime()).toBe(0);
    expect((dec.d8 as Date).toISOString()).toBe('2026-12-10T12:34:56.789Z');
    expect((dec.d12 as Date).toISOString()).toBe('1960-05-01T00:00:00.123Z');

    // Unaligned float32 (0xca), uint64 (0xcf), and int64 (0xd3) wire decoding
    const u64Buf = new Uint8Array([
      0xaa, 0xaa, 0xaa, 0xcf, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    ]);
    expect(decodeMessagePackFrame(u64Buf.subarray(3))).toBe((1n << 64n) - 1n);
    const i64Buf = new Uint8Array([
      0xaa, 0xaa, 0xaa, 0xd3, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ]);
    expect(decodeMessagePackFrame(i64Buf.subarray(3))).toBe(-(1n << 63n));
    const f32Buf = new Uint8Array([0xaa, 0xaa, 0xaa, 0xca, 0x3f, 0xc0, 0x00, 0x00]);
    expect(decodeMessagePackFrame(f32Buf.subarray(3))).toBe(1.5);
  });

  test('Wave 2: 64 KiB slab growth boundaries, 2-way keyCache collisions, and latin1 lengths 0..66', () => {
    for (const pad of [65_340, 65_440, 65_520, 65_530, 65_535, 65_536]) {
      encodeMessagePack(new Uint8Array(520 * 1024));
      const val = {
        pad: new Uint8Array(pad),
        s31: '€'.repeat(31),
        s64: '€'.repeat(64),
        i16: -12345,
        i32: -100_000,
        u32: 0xdeadbeef,
        f64: 1733900000123.75,
        d12: new Date('1960-05-01T00:00:00.123Z'),
      };
      const dec = decodeMessagePackFrame(encodeMessagePack(val)) as typeof val;
      expect(dec.pad.byteLength).toBe(pad);
      expect(dec.s31).toBe(val.s31);
      expect(dec.s64).toBe(val.s64);
      expect(dec.i16).toBe(val.i16);
      expect(dec.i32).toBe(val.i32);
      expect(dec.u32).toBe(val.u32);
      expect(dec.f64).toBe(val.f64);
      expect(dec.d12.toISOString()).toBe('1960-05-01T00:00:00.123Z');
    }

    const keyObj: Record<string, unknown> = {
      createdAt: 1,
      budgetUsd: 2,
      idx: 3,
      taxRate: 4,
      queue: 5,
      audit: 6,
      strs: Array.from({ length: 67 }, (_, len) => 'a'.repeat(len)),
    };
    const wire = encodeMessagePack(keyObj);
    expect(decodeMessagePackFrame(wire)).toEqual(keyObj);
    expect(decodeMessagePackFrame(wire)).toEqual(keyObj);
  });
});
