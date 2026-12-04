import { Unpackr } from 'msgpackr';
import { packFramedWithByteViews, packWithByteViews } from './msgpackByteViews';
import { validateMessagePackFrame } from './msgpackValidate';

const fastUnpackr = new Unpackr({
  copyBuffers: true,
  useRecords: false,
  structuredClone: false,
});
let protoUnpackr: Unpackr | null = null;
const HAS_BUFFER = typeof Buffer !== 'undefined';
const PROTO_KEY_BYTES = HAS_BUFFER
  ? Buffer.from('__proto__')
  : new TextEncoder().encode('__proto__');

function containsProtoKey(buffer: Uint8Array): boolean {
  if (buffer.byteLength < 10) return false;
  if (HAS_BUFFER) {
    if (Buffer.isBuffer(buffer)) return buffer.indexOf(PROTO_KEY_BYTES) !== -1;
    return (
      Buffer.from(buffer.buffer, buffer.byteOffset, buffer.byteLength).indexOf(PROTO_KEY_BYTES) !==
      -1
    );
  }
  const needle = PROTO_KEY_BYTES;
  const limit = buffer.byteLength - needle.length;
  outer: for (let i = 0; i <= limit; i++) {
    for (let j = 0; j < needle.length; j++) {
      if (buffer[i + j] !== needle[j]) continue outer;
    }
    return true;
  }
  return false;
}

function defineSafe(target: Record<PropertyKey, unknown>, key: PropertyKey, value: unknown): void {
  Object.defineProperty(target, key, {
    value,
    enumerable: true,
    configurable: true,
    writable: true,
  });
}

function materialize(value: unknown, seen: WeakMap<object, unknown>): unknown {
  if (value === null || typeof value !== 'object') return value;
  const cached = seen.get(value);
  if (cached !== undefined) return cached;

  if (Array.isArray(value)) {
    const result: unknown[] = [];
    seen.set(value, result);
    for (const item of value) result.push(materialize(item, seen));
    return result;
  }

  if (value instanceof Map) {
    const result: Record<PropertyKey, unknown> = {};
    seen.set(value, result);
    for (const [key, item] of value) {
      if (key !== null && (typeof key === 'object' || typeof key === 'function')) {
        throw new Error('Invalid non-primitive MessagePack map key');
      }
      defineSafe(result, typeof key === 'symbol' ? key : String(key), materialize(item, seen));
    }
    return result;
  }

  if (
    value instanceof Date ||
    value instanceof RegExp ||
    value instanceof ArrayBuffer ||
    ArrayBuffer.isView(value)
  ) {
    return value;
  }

  const result: Record<PropertyKey, unknown> = {};
  seen.set(value, result);
  for (const key of Reflect.ownKeys(value)) {
    defineSafe(result, key, materialize(Reflect.get(value, key), seen));
  }
  return result;
}

/**
 * Encode with msgpackr's default packer. A non-byte TypedArray or DataView is
 * written as a `bin` of its own bytes (decoded as a Uint8Array); see msgpackByteViews.
 */
export function encodeMessagePack(value: unknown): Uint8Array {
  return packWithByteViews(value);
}

/** Encode directly into a 4-byte length-prefixed wire frame without an extra copy. */
export function encodeFramedMessagePack(value: unknown): Uint8Array {
  return packFramedWithByteViews(value);
}

/** Decode maps through safe own properties, preserving keys such as `__proto__`. */
export function decodeMessagePack<T = unknown>(buffer: Uint8Array): T {
  validateMessagePackFrame(buffer);
  if (!containsProtoKey(buffer)) return fastUnpackr.unpack(buffer) as T;
  protoUnpackr ??= new Unpackr({
    mapsAsObjects: false,
    useRecords: false,
    copyBuffers: true,
    structuredClone: false,
  });
  return materialize(protoUnpackr.unpack(buffer), new WeakMap()) as T;
}
