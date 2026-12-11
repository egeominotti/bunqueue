/**
 * Standard and legacy-compatible MessagePack extension encoders/decoders:
 * - 0xff (-1): MessagePack timestamp (4 / 8 / 12 bytes, plus 1-byte 0xff Invalid Date)
 * - 0x42 ('B'): Signed two's-complement big-endian BigInt (1..32 bytes)
 * - 0x65 ('e'): Error [name, message, cause]
 * - 0x74 ('t'): TypedArray / ArrayBuffer / DataView (structuredClone / moreTypes)
 */

export const MAX_EXT_BIGINT_BYTES = 32;

const ERROR_CONSTRUCTORS: Record<string, ErrorConstructor | undefined> = {
  Error,
  EvalError,
  RangeError,
  ReferenceError,
  SyntaxError,
  TypeError,
  URIError,
};

const TYPED_ARRAY_NAMES = [
  'Int8Array',
  'Uint8Array',
  'Uint8ClampedArray',
  'Int16Array',
  'Uint16Array',
  'Int32Array',
  'Uint32Array',
  'Float32Array',
  'Float64Array',
  'BigInt64Array',
  'BigUint64Array',
] as const;

/** Decode a MessagePack timestamp ext (-1 / 0xff) span at `pos..pos+len`. */
export function decodeTimestampExt(
  view: DataView,
  pos: number,
  len: number,
  strictLength: boolean
): Date {
  if (len === 4) {
    return new Date(view.getUint32(pos) * 1000);
  }
  if (len === 8) {
    const hi = view.getUint32(pos);
    const lo = view.getUint32(pos + 4);
    const ns = hi >>> 2;
    const sec = (hi & 0x03) * 0x100000000 + lo;
    return new Date(sec * 1000 + ns / 1_000_000);
  }
  if (len === 12) {
    const ns = view.getUint32(pos);
    const sec = Number(view.getBigInt64(pos + 4));
    return new Date(sec * 1000 + ns / 1_000_000);
  }
  if (strictLength) {
    throw new Error('MessagePack timestamp extension has invalid byte size');
  }
  return new Date(NaN);
}

/** Decode signed two's-complement big-endian BigInt ext (0x42). */
export function decodeBigIntExt(buf: Uint8Array, pos: number, len: number): bigint {
  if (len === 0 || len > MAX_EXT_BIGINT_BYTES) {
    throw new Error('MessagePack BigInt extension has invalid byte size');
  }
  const first = buf[pos];
  let result = BigInt(first & 0x80 ? first - 0x100 : first);
  for (let i = 1; i < len; i++) {
    result = (result << 8n) | BigInt(buf[pos + i]);
  }
  return result;
}

/** Encode arbitrary-precision signed BigInt into big-endian two's-complement bytes (ext 0x42). */
export function encodeBigIntExtBytes(value: bigint): Uint8Array {
  const negative = value < 0n;
  let hex = (negative ? ~value : value).toString(16);
  if (hex.length % 2 !== 0) {
    hex = `0${hex}`;
  } else if (parseInt(hex.charAt(0), 16) >= 8) {
    hex = `00${hex}`;
  }
  const len = hex.length / 2;
  const out = new Uint8Array(len);
  for (let i = 0; i < len; i++) {
    const byte = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    out[i] = negative ? ~byte & 0xff : byte;
  }
  return out;
}

/** Reconstruct a JS Error instance from `[name, message, cause]` tuple (ext 0x65). */
export function constructErrorFromTuple(data: unknown): Error {
  if (!Array.isArray(data)) {
    return new Error(String(data));
  }
  const name = typeof data[0] === 'string' ? data[0] : 'Error';
  const message = data[1] !== undefined ? String(data[1]) : '';
  const cause = data[2];
  const Ctor = Object.hasOwn(ERROR_CONSTRUCTORS, name) ? ERROR_CONSTRUCTORS[name] : undefined;
  const options = cause !== undefined ? { cause } : undefined;
  if (Ctor) {
    return options ? new Ctor(message, options) : new Ctor(message);
  }
  const err = options ? new Error(message, options) : new Error(message);
  err.name = name;
  return err;
}

/** Reconstruct TypedArray / ArrayBuffer / DataView from ext 0x74 payload `[typeCode, ...bytes]`. */
export function decodeTypedArrayExt(buf: Uint8Array, pos: number, len: number): unknown {
  if (len < 1) throw new Error('Truncated MessagePack typed array extension');
  const typeCode = buf[pos];
  const copy = Uint8Array.prototype.slice.call(buf, pos + 1, pos + len);
  if (typeCode === 16) return copy.buffer;
  if (typeCode === 17) return new DataView(copy.buffer);
  const name = TYPED_ARRAY_NAMES[typeCode];
  if (!name) throw new Error(`Unknown MessagePack typed array code ${typeCode}`);
  const Ctor = (globalThis as Record<string, unknown>)[name] as
    (new (buffer: ArrayBufferLike) => ArrayBufferView) | undefined;
  if (typeof Ctor !== 'function') {
    throw new Error(`Unsupported typed array ${name}`);
  }
  return new Ctor(copy.buffer);
}

/** Map a TypedArray / ArrayBuffer / DataView to its msgpackr ext 0x74 type code, or -1 if unknown. */
export function typedArrayExtCode(value: ArrayBufferView | ArrayBuffer): number {
  if (value instanceof ArrayBuffer) return 16;
  if (value instanceof DataView) return 17;
  const name = value.constructor?.name ?? '';
  return (TYPED_ARRAY_NAMES as readonly string[]).indexOf(name);
}
