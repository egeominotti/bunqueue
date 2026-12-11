import { describe, expect, test } from 'bun:test';
import { pack, unpack } from '../src/client/workflow/storeCodec';
import { decodeLegacyWorkflowBlob } from '../src/client/workflow/storeCodecLegacy';

const fromHex = (hex: string): Uint8Array => {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
};

// Authentic msgpackr 1.11.8 Packr({ structuredClone: true }) fixtures from production format.
const LEGACY_WF_FIXTURES = {
  wf_input:
    'd4724097a76f726465724964a6616d6f756e74a9637265617465644174a474616773a46d657461a77061747465726ea3657272a56f72642d31cb4058e00000000000d6ff6b1a9440d4730092a26169a367707581a16b01d4780092a3616263a26769d4650093a9547970654572726f72a962616420696e707574d40000',
  wf_steps_with_records_and_shared:
    'd4724093a57374657031a57374657032a57374657033d4724194a6737461747573a6726573756c74a9737461727465644174ab636f6d706c657465644174a9636f6d706c65746564d66900000001d4724292a26964a46e756d73ab7368617265642d6e6f646593010203cb4278bcfe56800000cb4278bcfe5686400041a9636f6d706c65746564d67000000001cb4278bcfe56865000cb4278bcfe568c8000d4724393a6737461747573a56572726f72a8617474656d707473a66661696c6564a4626f6f6d03',
  wf_signals: 'd4724091a8617070726f766564d4724192a26279a26174a561646d696ed6ff6b1a947c',
  wf_cyclic: 'd66900000001d4724092a46e616d65a473656c66a4726f6f74d67000000001',
  wf_repeated_records: '93d4724093a161a162a16301a36f6e65c34002a374776fc24003a57468726565c3',
  wf_bare_map: '81a16b01',
};

describe('Workflow storeCodec — legacy msgpackr 1.11.8 structuredClone read compatibility', () => {
  test('decodes all 5 authentic msgpackr workflow fixtures plus bare Map and 2-byte records', () => {
    const input = unpack(fromHex(LEGACY_WF_FIXTURES.wf_input)) as Record<string, unknown>;
    expect(input.orderId).toBe('ord-1');
    expect(input.amount).toBe(99.5);
    expect(input.createdAt).toBeInstanceOf(Date);
    expect([...(input.tags as Set<string>)]).toEqual(['ai', 'gpu']);
    expect(input.meta).toBeInstanceOf(Map);
    expect((input.meta as Map<string, number>).get('k')).toBe(1);
    expect(input.pattern).toBeInstanceOf(RegExp);
    expect((input.pattern as RegExp).source).toBe('abc');
    expect((input.pattern as RegExp).flags).toBe('gi');
    expect(input.err).toBeInstanceOf(TypeError);
    expect((input.err as Error).message).toBe('bad input');

    const steps = unpack(fromHex(LEGACY_WF_FIXTURES.wf_steps_with_records_and_shared)) as Record<
      string,
      Record<string, unknown>
    >;
    expect(steps.step1.status).toBe('completed');
    expect(steps.step2.status).toBe('completed');
    expect(steps.step1.result).toEqual({ id: 'shared-node', nums: [1, 2, 3] });
    expect(steps.step2.result).toBe(steps.step1.result);
    expect(steps.step3).toEqual({ status: 'failed', error: 'boom', attempts: 3 });

    const signals = unpack(fromHex(LEGACY_WF_FIXTURES.wf_signals)) as {
      approved: { by: string; at: Date };
    };
    expect(signals.approved.by).toBe('admin');
    expect(signals.approved.at).toBeInstanceOf(Date);

    const cyclic = unpack(fromHex(LEGACY_WF_FIXTURES.wf_cyclic)) as {
      name: string;
      self: unknown;
    };
    expect(cyclic.name).toBe('root');
    expect(cyclic.self).toBe(cyclic);

    const repeated = unpack(fromHex(LEGACY_WF_FIXTURES.wf_repeated_records));
    expect(repeated).toEqual([
      { a: 1, b: 'one', c: true },
      { a: 2, b: 'two', c: false },
      { a: 3, b: 'three', c: true },
    ]);

    // Bare legacy Map without 0x72 record def must still decode as Map (disjoint from v1 prefix)
    const bareMap = decodeLegacyWorkflowBlob(fromHex(LEGACY_WF_FIXTURES.wf_bare_map));
    expect(bareMap).toBeInstanceOf(Map);
    expect((bareMap as Map<string, number>).get('k')).toBe(1);
    expect(unpack(fromHex(LEGACY_WF_FIXTURES.wf_bare_map))).toBeInstanceOf(Map);

    // 2-byte own record definition (0xd5 0x72 id highByte) + repeated ref
    // id=0x60 (firstId=32), highByte=0 -> structure[32], followed by keys ['x'], value 7, then 0x60 0x00 value 8
    const twoByte = new Uint8Array([
      0x92, 0xd5, 0x72, 0x60, 0x00, 0x91, 0xa1, 0x78, 0x07, 0x60, 0x00, 0x08,
    ]);
    expect(unpack(twoByte)).toEqual([{ x: 7 }, { x: 8 }]);
  });
});

describe('Workflow storeCodec — native v1 structuredClone round-trips', () => {
  test('emits native v1 header and roundtrips rich JS types, shared refs, cycles, and null/undefined', () => {
    expect(unpack(null)).toBeNull();
    expect(unpack(undefined)).toBeNull();
    expect(unpack(pack(undefined))).toBeUndefined();

    const encodedPlain = pack({ k: 1 });
    expect(encodedPlain[0]).toBe(0xd4);
    expect(encodedPlain[1]).toBe(0x76);
    expect(encodedPlain[2]).toBe(0x01);
    expect(unpack(encodedPlain)).toEqual({ k: 1 });

    const sharedObj = { label: 'shared', nums: [1, 2, 3] };
    const rich = {
      a: sharedObj,
      b: sharedObj,
      date: new Date('2026-12-10T12:34:56.789Z'),
      preDate: new Date('1960-05-01T00:00:00.123Z'),
      invDate: new Date(NaN),
      set: new Set<unknown>(['x', 42, sharedObj]),
      map: new Map<unknown, unknown>([
        ['k', 'v'],
        [7, sharedObj],
      ]),
      re: /^hello\s+world$/gim,
      err: new RangeError('out of bounds', { cause: { code: 400 } }),
      u8: new Uint8Array([1, 2, 3]),
      f32: new Float32Array([0.5, -2.25]),
      bi64: new BigInt64Array([1n, -2n]),
      dv: new DataView(new Uint8Array([9, 8, 7, 6]).buffer, 1, 2),
      ab: new Uint8Array([4, 5]).buffer,
      smallBig: 9007199254740993n,
      hugeBig: 123456789012345678901234567890n,
      negHugeBig: -123456789012345678901234567890n,
      presentUndef: undefined,
    };

    const back = unpack(pack(rich)) as typeof rich;
    expect(back.a).toEqual(sharedObj);
    expect(back.b).toBe(back.a);
    expect(back.date).toBeInstanceOf(Date);
    expect(back.date.toISOString()).toBe('2026-12-10T12:34:56.789Z');
    expect(back.preDate.toISOString()).toBe('1960-05-01T00:00:00.123Z');
    expect(Number.isNaN(back.invDate.getTime())).toBe(true);
    expect(back.set).toBeInstanceOf(Set);
    expect([...back.set][0]).toBe('x');
    expect([...back.set][1]).toBe(42);
    expect([...back.set][2]).toBe(back.a);
    expect(back.map).toBeInstanceOf(Map);
    expect(back.map.get('k')).toBe('v');
    expect(back.map.get(7)).toBe(back.a);
    expect(back.re).toBeInstanceOf(RegExp);
    expect(back.re.source).toBe('^hello\\s+world$');
    expect(back.re.flags).toBe('gim');
    expect(back.err).toBeInstanceOf(RangeError);
    expect(back.err.message).toBe('out of bounds');
    expect(back.err.cause).toEqual({ code: 400 });
    expect(back.u8).toBeInstanceOf(Uint8Array);
    expect(Array.from(back.u8)).toEqual([1, 2, 3]);
    expect(back.f32).toBeInstanceOf(Float32Array);
    expect(Array.from(back.f32)).toEqual([0.5, -2.25]);
    expect(back.bi64).toBeInstanceOf(BigInt64Array);
    expect(Array.from(back.bi64)).toEqual([1n, -2n]);
    expect(back.dv).toBeInstanceOf(DataView);
    expect(back.dv.byteLength).toBe(2);
    expect(back.dv.getUint8(0)).toBe(8);
    expect(back.dv.getUint8(1)).toBe(7);
    expect(back.ab).toBeInstanceOf(ArrayBuffer);
    expect(Array.from(new Uint8Array(back.ab))).toEqual([4, 5]);
    expect(back.smallBig).toBe(9007199254740993n);
    expect(back.hugeBig).toBe(123456789012345678901234567890n);
    expect(back.negHugeBig).toBe(-123456789012345678901234567890n);
    expect(Object.hasOwn(back, 'presentUndef')).toBe(true);
    expect(back.presentUndef).toBeUndefined();
  });

  test('roundtrips cyclic objects, arrays, Maps, and Sets and bounds slab memory', () => {
    const cycObj: Record<string, unknown> = { name: 'node' };
    cycObj.self = cycObj;
    const decObj = unpack(pack(cycObj)) as Record<string, unknown>;
    expect(decObj.name).toBe('node');
    expect(decObj.self).toBe(decObj);

    const cycArr: unknown[] = [1];
    cycArr.push(cycArr);
    const decArr = unpack(pack(cycArr)) as unknown[];
    expect(decArr[0]).toBe(1);
    expect(decArr[1]).toBe(decArr);

    const cycMap = new Map<string, unknown>();
    cycMap.set('self', cycMap);
    const decMap = unpack(pack(cycMap)) as Map<string, unknown>;
    expect(decMap.get('self')).toBe(decMap);

    const cycSet = new Set<unknown>();
    cycSet.add(cycSet);
    const decSet = unpack(pack(cycSet)) as Set<unknown>;
    expect(decSet.has(decSet)).toBe(true);

    // Oversized blob must not pin multi-MB slab on subsequent small packs
    const big = pack({ blob: 'Y'.repeat(2 * 1024 * 1024) });
    expect(big.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    const tiny = pack({ ok: true });
    expect(tiny.buffer.byteLength).toBeLessThanOrEqual(64 * 1024);
  });

  test('enforces depth and bounds on crafted workflow extensions and preserves cyclic Error and shadowed keys', () => {
    // Deeply nested Set ext (0xd4 0x73 0x00) x 400 + 1 -> must reject with nesting depth, never stack overflow
    const deepSet = new Uint8Array(3 + 400 * 3 + 1);
    deepSet.set([0xd4, 0x76, 0x01], 0);
    for (let i = 0; i < 400; i++) deepSet.set([0xd4, 0x73, 0x00], 3 + i * 3);
    deepSet[deepSet.length - 1] = 0x01;
    expect(() => unpack(deepSet)).toThrow(/nesting depth/i);

    // Deeply nested Ref ID ext (0xd6 0x69 00000001) x 400 + 1
    const deepRef = new Uint8Array(3 + 400 * 6 + 1);
    deepRef.set([0xd4, 0x76, 0x01], 0);
    for (let i = 0; i < 400; i++) deepRef.set([0xd6, 0x69, 0, 0, 0, 1], 3 + i * 6);
    deepRef[deepRef.length - 1] = 0x01;
    expect(() => unpack(deepRef)).toThrow(/nesting depth/i);

    // Truncated 0xc7, truncated 0xcc, empty 0x72 legacy record ext
    expect(() => unpack(new Uint8Array([0xd4, 0x76, 0x01, 0xc7]))).toThrow(/Truncated/i);
    expect(() => unpack(new Uint8Array([0xd4, 0x76, 0x01, 0xcc]))).toThrow(/Truncated/i);
    expect(() => unpack(new Uint8Array([0xc7, 0x00, 0x72]))).toThrow(/Invalid|Truncated/i);

    // Plain object with own constructor: Array and hasOwnProperty shadowing
    const decPlain = unpack(pack({ constructor: Array, a: 1 })) as Record<string, unknown>;
    expect(Array.isArray(decPlain)).toBe(false);
    expect(decPlain.a).toBe(1);
    expect(unpack(pack({ hasOwnProperty: 123, b: 2 }))).toEqual({ hasOwnProperty: 123, b: 2 });

    // Cyclic Error preserves Error identity and self cause
    const cycErr = new Error('boom');
    (cycErr as unknown as { cause: unknown }).cause = cycErr;
    const decErr = unpack(pack(cycErr)) as Error;
    expect(decErr).toBeInstanceOf(Error);
    expect(decErr.name).toBe('Error');
    expect(decErr.message).toBe('boom');
    expect(decErr.cause).toBe(decErr);

    // Non-cyclic deep object > 256 levels rejected cleanly by pack()
    let deepObj: Record<string, unknown> = { leaf: 1 };
    for (let i = 0; i < 300; i++) deepObj = { next: deepObj };
    expect(() => pack(deepObj)).toThrow(RangeError);
  });
});
