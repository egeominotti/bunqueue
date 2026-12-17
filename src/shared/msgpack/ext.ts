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

const HAS_BUFFER = typeof Buffer !== 'undefined';
const NUM_SCRATCH_U8 = new Uint8Array(8);
const NUM_SCRATCH_DV = new DataView(NUM_SCRATCH_U8.buffer);

export function writeU32Be(buf: Uint8Array, pos: number, v: number): void {
  buf[pos] = (v >>> 24) & 0xff;
  buf[pos + 1] = (v >>> 16) & 0xff;
  buf[pos + 2] = (v >>> 8) & 0xff;
  buf[pos + 3] = v & 0xff;
}

export function writeF64Be(buf: Uint8Array, pos: number, v: number): void {
  if (HAS_BUFFER && Buffer.isBuffer(buf)) {
    buf.writeDoubleBE(v, pos);
    return;
  }
  NUM_SCRATCH_DV.setFloat64(0, v);
  buf.set(NUM_SCRATCH_U8, pos);
}

export function writeI64Be(buf: Uint8Array, pos: number, v: bigint): void {
  if (HAS_BUFFER && Buffer.isBuffer(buf)) {
    buf.writeBigInt64BE(v, pos);
    return;
  }
  NUM_SCRATCH_DV.setBigInt64(0, v);
  buf.set(NUM_SCRATCH_U8, pos);
}

export function writeU64Be(buf: Uint8Array, pos: number, v: bigint): void {
  if (HAS_BUFFER && Buffer.isBuffer(buf)) {
    buf.writeBigUInt64BE(v, pos);
    return;
  }
  NUM_SCRATCH_DV.setBigUint64(0, v);
  buf.set(NUM_SCRATCH_U8, pos);
}

const readU32Be = (buf: Uint8Array, pos: number): number =>
  ((buf[pos] << 24) | (buf[pos + 1] << 16) | (buf[pos + 2] << 8) | buf[pos + 3]) >>> 0;

function copy8(buf: Uint8Array, p: number): void {
  NUM_SCRATCH_U8[0] = buf[p];
  NUM_SCRATCH_U8[1] = buf[p + 1];
  NUM_SCRATCH_U8[2] = buf[p + 2];
  NUM_SCRATCH_U8[3] = buf[p + 3];
  NUM_SCRATCH_U8[4] = buf[p + 4];
  NUM_SCRATCH_U8[5] = buf[p + 5];
  NUM_SCRATCH_U8[6] = buf[p + 6];
  NUM_SCRATCH_U8[7] = buf[p + 7];
}

export function readFloat32Be(buf: Uint8Array, p: number): number {
  NUM_SCRATCH_U8[0] = buf[p];
  NUM_SCRATCH_U8[1] = buf[p + 1];
  NUM_SCRATCH_U8[2] = buf[p + 2];
  NUM_SCRATCH_U8[3] = buf[p + 3];
  return NUM_SCRATCH_DV.getFloat32(0);
}

export function readFloat64Be(buf: Uint8Array, p: number): number {
  copy8(buf, p);
  return NUM_SCRATCH_DV.getFloat64(0);
}

export function readBigUint64Be(buf: Uint8Array, p: number): bigint {
  copy8(buf, p);
  return NUM_SCRATCH_DV.getBigUint64(0);
}

export function readBigInt64Be(buf: Uint8Array, p: number): bigint {
  copy8(buf, p);
  return NUM_SCRATCH_DV.getBigInt64(0);
}

/** Decode a MessagePack timestamp ext (-1 / 0xff) span at `pos..pos+len` without allocating a DataView. */
export function decodeTimestampExtBytes(
  buf: Uint8Array,
  pos: number,
  len: number,
  strictLength: boolean
): Date {
  if (len === 4) return new Date(readU32Be(buf, pos) * 1000);
  if (len === 8) {
    const hi = readU32Be(buf, pos);
    const lo = readU32Be(buf, pos + 4);
    return new Date(((hi & 0x03) * 0x100000000 + lo) * 1000 + (hi >>> 2) / 1_000_000);
  }
  if (len === 12) {
    return new Date(Number(readBigInt64Be(buf, pos + 4)) * 1000 + readU32Be(buf, pos) / 1_000_000);
  }
  if (strictLength) throw new Error('MessagePack timestamp extension has invalid byte size');
  return new Date(NaN);
}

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

/** Reconstruct trailing-value extensions: Error (0x65), Set (0x73), RegExp (0x78). */
export function decodeTrailingExtValue(extType: number, payload: unknown): unknown {
  if (extType === 0x65) return constructErrorFromTuple(payload);
  if (extType === 0x73) return new Set(Array.isArray(payload) ? payload : []);
  if (!Array.isArray(payload)) throw new Error('Invalid MessagePack RegExp extension payload');
  return new RegExp(String(payload[0]), payload[1] !== undefined ? String(payload[1]) : undefined);
}

export function readBeFloat32(buf: Uint8Array, pos: number): number {
  return HAS_BUFFER ? (buf as Buffer).readFloatBE(pos) : readFloat32Be(buf, pos);
}

export function readBeFloat64(buf: Uint8Array, pos: number): number {
  return HAS_BUFFER ? (buf as Buffer).readDoubleBE(pos) : readFloat64Be(buf, pos);
}

export function readBeUint64(buf: Uint8Array, pos: number): bigint {
  return HAS_BUFFER ? (buf as Buffer).readBigUInt64BE(pos) : readBigUint64Be(buf, pos);
}

export function readBeInt64(buf: Uint8Array, pos: number): bigint {
  return HAS_BUFFER ? (buf as Buffer).readBigInt64BE(pos) : readBigInt64Be(buf, pos);
}

/** Decode a non-trailing MessagePack extension payload or throw on disallowed/unknown types. */
export function decodeDirectExt(
  extType: number,
  buf: Uint8Array,
  dataPos: number,
  extLen: number
): unknown {
  if (extType === 0x00) return undefined;
  if (extType === 0xff) return decodeTimestampExtBytes(buf, dataPos, extLen, false);
  if (extType === 0x42) return decodeBigIntExt(buf, dataPos, extLen);
  if (extType === 0x74) return decodeTypedArrayExt(buf, dataPos, extLen);
  if (extType === 0x62 || extType === 0x69 || extType === 0x70 || extType === 0x72) {
    throw new Error(`Disallowed MessagePack extension 0x${extType.toString(16)}`);
  }
  throw new Error(`Unsupported MessagePack extension 0x${extType.toString(16)}`);
}
