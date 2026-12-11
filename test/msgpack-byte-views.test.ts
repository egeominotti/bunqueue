/**
 * Native MessagePack byte-view & container invariants.
 *
 * Every ArrayBufferView (Float32Array, Uint16Array, Float64Array, BigInt64Array,
 * DataView, etc.) and ArrayBuffer is encoded directly as a standard MessagePack `bin`
 * of its exact bytes (decoded as an owned `Uint8Array`), inside plain objects,
 * null-prototype objects, `Object.create(...)` objects, Arrays, Maps, Sets, Errors,
 * and `toJSON()` class instances — in a single linear pass with zero double encoding.
 */
import { describe, expect, test } from 'bun:test';
import {
  decodeMessagePack,
  encodeFramedMessagePack,
  encodeMessagePack,
} from '../src/shared/msgpack';

const bytesOf = (view: ArrayBufferView) =>
  Array.from(new Uint8Array(view.buffer, view.byteOffset, view.byteLength));

describe('native msgpack byte views in built-in containers and classes', () => {
  test('views in built-in containers are written as their own exact bytes', () => {
    const floats = new Float32Array([0.5, 1.5, -2.25, 9]).subarray(1, 3);
    const nullProto = Object.assign(Object.create(null) as Record<string, unknown>, { f: floats });
    const value = {
      list: [floats],
      map: new Map([['k', floats]]),
      set: new Set([floats]),
      err: Object.assign(new Error('e', { cause: floats })),
      nullProto,
      view: new DataView(new Uint8Array([1, 2, 3]).buffer, 1, 2),
      big: new BigInt64Array([1n, -2n]),
      ab: new Uint8Array([9, 8, 7]).buffer,
    };
    const decoded = decodeMessagePack<Record<string, unknown>>(encodeMessagePack(value));
    const expected = bytesOf(floats);
    expect(Array.from((decoded.list as Uint8Array[])[0])).toEqual(expected);
    expect(Array.from((decoded.map as Record<string, Uint8Array>).k)).toEqual(expected);
    expect(Array.from((decoded.set as Uint8Array[])[0])).toEqual(expected);
    expect(Array.from((decoded.err as unknown[])[2] as Uint8Array)).toEqual(expected);
    expect(Array.from((decoded.nullProto as Record<string, Uint8Array>).f)).toEqual(expected);
    expect(Array.from(decoded.view as Uint8Array)).toEqual([2, 3]);
    expect(Array.from(decoded.big as Uint8Array)).toEqual(bytesOf(value.big));
    expect(Array.from(decoded.ab as Uint8Array)).toEqual([9, 8, 7]);
  });

  test('a plain object with its own constructor key and Object.create objects keep exact view bytes', () => {
    const floats = new Float32Array([1.5, 2.5]);
    const ownCtor = decodeMessagePack<{ constructor: string; v: Uint8Array }>(
      encodeMessagePack({ constructor: 'x', tags: new Set([1]), v: floats })
    );
    expect(ownCtor.constructor).toBe('x');
    expect(Array.from(ownCtor.v)).toEqual(bytesOf(floats));

    const defaults = { inherited: 1 };
    const created = Object.assign(Object.create(defaults) as Record<string, unknown>, {
      v: floats,
    });
    const decodedNested = decodeMessagePack<{ n: { v: Uint8Array; inherited?: number } }>(
      encodeMessagePack({ n: created })
    );
    expect(Array.from(decodedNested.n.v)).toEqual(bytesOf(floats));
    expect(decodedNested.n.inherited).toBeUndefined();
  });

  test('class instances with toJSON() and built-in subclasses encode cleanly in one pass', () => {
    let toJsonCalls = 0;
    class Holder {
      constructor(readonly v: Float32Array) {}
      toJSON() {
        toJsonCalls++;
        return { v: this.v };
      }
    }
    class Tagged extends Array<number> {}
    const payload = {
      holder: new Holder(new Float32Array([1.5, -2.5])),
      list: Tagged.from([1, 2]),
      re: /abc/gi,
    };
    const decoded = decodeMessagePack<{
      holder: { v: Uint8Array };
      list: number[];
      re: [string, string];
    }>(encodeMessagePack(payload));
    expect(toJsonCalls).toBe(1);
    expect(Array.from(decoded.holder.v)).toEqual(bytesOf(new Float32Array([1.5, -2.5])));
    expect(decoded.list).toEqual([1, 2]);
    expect(decoded.re).toEqual(['abc', 'gi']);
  });

  test('encodeFramedMessagePack matches encodeMessagePack payload byte-for-byte', () => {
    const frame = {
      a: 1,
      s: 'x',
      d: new Date(0),
      b: Buffer.from([1, 2]),
      f: new Float32Array([0.5, -2.25]),
      big: new BigInt64Array([1n, -2n]),
    };
    const unframed = encodeMessagePack(frame);
    const framed = encodeFramedMessagePack(frame);
    const len = ((framed[0] << 24) | (framed[1] << 16) | (framed[2] << 8) | framed[3]) >>> 0;
    expect(len).toBe(unframed.byteLength);
    expect(Array.from(framed.subarray(4))).toEqual(Array.from(unframed));
  });

  test('deeply nested Sets and Maps encode in linear time', () => {
    let sets: unknown = new Float32Array([1, 2]);
    let maps: unknown = new Float32Array([3, 4]);
    for (let depth = 0; depth < 28; depth++) {
      sets = new Set([sets, depth]);
      maps = new Map<unknown, unknown>([
        ['k', maps],
        ['d', depth],
      ]);
    }
    const started = performance.now();
    const encoded = encodeMessagePack({ sets, maps });
    expect(performance.now() - started).toBeLessThan(200);
    expect(encoded.byteLength).toBeGreaterThan(0);
  });
});
