/**
 * Single-pass validated, zero-dependency, runtime-neutral MessagePack decoder.
 *
 * Enforces upfront container bounds, nesting depth (`<= 128`), UTF-8/WTF-8 validity,
 * extension policy, owned `Uint8Array` binary copies (`copyBuffers`), safe `__proto__`
 * own-property definition, non-primitive map-key rejection, and zero trailing bytes.
 */

import {
  constructErrorFromTuple,
  decodeBigIntExt,
  decodeTimestampExtBytes,
  decodeTypedArrayExt,
  readBigInt64Be,
  readBigUint64Be,
  readFloat32Be,
  readFloat64Be,
} from './ext';
import { decodeCachedFixstrKey, decodeUtf8String } from './utf8';

export const MAX_MSGPACK_DEPTH = 128;
const HAS_BUFFER = typeof Buffer !== 'undefined';
const EMPTY_BYTES = new Uint8Array(0);

export interface DecoderState {
  buf: Uint8Array;
  end: number;
  strictUtf8: boolean;
  pos: number;
}

const sharedDecoder: DecoderState = { buf: EMPTY_BYTES, end: 0, strictUtf8: false, pos: 0 };
let decoderActive = false;

const readU8 = (s: DecoderState, label: string): number => {
  if (1 > s.end - s.pos) throw new Error(`Truncated MessagePack ${label}`);
  return s.buf[s.pos++];
};

export const readMsgpackU16 = (s: DecoderState, label: string): number => {
  if (2 > s.end - s.pos) throw new Error(`Truncated MessagePack ${label}`);
  const p = s.pos;
  s.pos = p + 2;
  return (s.buf[p] << 8) | s.buf[p + 1];
};

export const readMsgpackU32 = (s: DecoderState, label: string): number => {
  if (4 > s.end - s.pos) throw new Error(`Truncated MessagePack ${label}`);
  const p = s.pos;
  s.pos = p + 4;
  return ((s.buf[p] << 24) | (s.buf[p + 1] << 16) | (s.buf[p + 2] << 8) | s.buf[p + 3]) >>> 0;
};

export function readMsgpackMapKey(s: DecoderState, depth: number): string {
  if (s.pos >= s.end) throw new Error('Truncated MessagePack payload');
  const b = s.buf[s.pos];
  if (b >= 0xa0 && b <= 0xbf) {
    const len = b & 0x1f;
    s.pos++;
    if (len > s.end - s.pos) throw new Error('Truncated MessagePack fixstr');
    const key = decodeCachedFixstrKey(s.buf, s.pos, len, s.strictUtf8);
    s.pos += len;
    return key;
  }
  const keyVal = readMsgpackValue(s, depth);
  if (keyVal !== null && (typeof keyVal === 'object' || typeof keyVal === 'function')) {
    throw new Error('Invalid non-primitive MessagePack map key');
  }
  return String(keyVal);
}

function readMap(s: DecoderState, count: number, depth: number): Record<string, unknown> {
  if (count === 0) return {};
  if (count * 2 > s.end - s.pos) throw new Error('MessagePack map length exceeds frame bytes');
  if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
  const nextDepth = depth + 1;
  const buf = s.buf;
  const end = s.end;
  const strict = s.strictUtf8;
  const obj: Record<string, unknown> = {};
  for (let i = 0; i < count; i++) {
    if (s.pos >= end) throw new Error('Truncated MessagePack payload');
    const b = buf[s.pos];
    let key: string;
    if (b >= 0xa0 && b <= 0xbf) {
      const len = b & 0x1f;
      s.pos++;
      if (len > end - s.pos) throw new Error('Truncated MessagePack fixstr');
      key = decodeCachedFixstrKey(buf, s.pos, len, strict);
      s.pos += len;
    } else key = readMsgpackMapKey(s, nextDepth);
    if (s.pos >= end) throw new Error('Truncated MessagePack payload');
    const vb = buf[s.pos];
    let val: unknown;
    if (vb <= 0x7f) ((val = vb), s.pos++);
    else if (vb === 0xc0) ((val = null), s.pos++);
    else if (vb === 0xc2) ((val = false), s.pos++);
    else if (vb === 0xc3) ((val = true), s.pos++);
    else if (vb >= 0xe0) ((val = vb - 0x100), s.pos++);
    else val = readMsgpackValue(s, nextDepth);
    if (key.length === 9 && key === '__proto__') {
      Object.defineProperty(obj, '__proto__', {
        value: val,
        enumerable: true,
        configurable: true,
        writable: true,
      });
    } else obj[key] = val;
  }
  return obj;
}

function readArray(s: DecoderState, count: number, depth: number): unknown[] {
  if (count === 0) return [];
  if (count > s.end - s.pos) throw new Error('MessagePack array length exceeds frame bytes');
  if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
  const nextDepth = depth + 1;
  const arr = new Array<unknown>(count);
  for (let i = 0; i < count; i++) arr[i] = readMsgpackValue(s, nextDepth);
  return arr;
}

function readBin(s: DecoderState, len: number): Uint8Array {
  if (len > s.end - s.pos) throw new Error('MessagePack byte/string length exceeds frame bytes');
  const start = s.pos;
  s.pos += len;
  return Uint8Array.prototype.slice.call(s.buf, start, start + len);
}

function readStr(s: DecoderState, len: number): string {
  if (len > s.end - s.pos) throw new Error('MessagePack byte/string length exceeds frame bytes');
  const str = decodeUtf8String(s.buf, s.pos, len, s.strictUtf8);
  s.pos += len;
  return str;
}

function readExt(s: DecoderState, extLen: number, depth: number): unknown {
  if (1 + extLen > s.end - s.pos) throw new Error('Truncated MessagePack ext payload');
  const extType = s.buf[s.pos++];
  const dataPos = s.pos;
  s.pos += extLen;
  if (extType === 0x00) return undefined;
  if (extType === 0xff) return decodeTimestampExtBytes(s.buf, dataPos, extLen, false);
  if (extType === 0x42) return decodeBigIntExt(s.buf, dataPos, extLen);
  if (extType === 0x74) return decodeTypedArrayExt(s.buf, dataPos, extLen);
  if (extType === 0x65 || extType === 0x73 || extType === 0x78) {
    if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
    const payload = readMsgpackValue(s, depth + 1);
    if (extType === 0x65) return constructErrorFromTuple(payload);
    if (extType === 0x73) return new Set(Array.isArray(payload) ? payload : []);
    if (!Array.isArray(payload)) throw new Error('Invalid MessagePack RegExp extension payload');
    return new RegExp(
      String(payload[0]),
      payload[1] !== undefined ? String(payload[1]) : undefined
    );
  }
  if (extType === 0x62 || extType === 0x69 || extType === 0x70 || extType === 0x72) {
    throw new Error(`Disallowed MessagePack extension 0x${extType.toString(16)}`);
  }
  throw new Error(`Unsupported MessagePack extension 0x${extType.toString(16)}`);
}

export function readMsgpackValue(s: DecoderState, depth: number): unknown {
  if (s.pos >= s.end) throw new Error('Truncated MessagePack payload');
  const byte = s.buf[s.pos++];

  if (byte <= 0x7f) return byte;
  if (byte >= 0xe0) return byte - 0x100;
  if (byte >= 0xa0 && byte <= 0xbf) {
    const len = byte & 0x1f;
    if (len > s.end - s.pos) throw new Error('Truncated MessagePack fixstr');
    const str = decodeUtf8String(s.buf, s.pos, len, s.strictUtf8);
    s.pos += len;
    return str;
  }
  if (byte >= 0x80 && byte <= 0x8f) return readMap(s, byte & 0x0f, depth);
  if (byte >= 0x90 && byte <= 0x9f) return readArray(s, byte & 0x0f, depth);
  if (byte >= 0xd4 && byte <= 0xd8) return readExt(s, 1 << (byte - 0xd4), depth);

  switch (byte) {
    case 0xc0:
      return null;
    case 0xc1:
      throw new Error('Invalid MessagePack opcode 0xc1');
    case 0xc2:
      return false;
    case 0xc3:
      return true;
    case 0xc4:
      return readBin(s, readU8(s, 'length'));
    case 0xc5:
      return readBin(s, readMsgpackU16(s, 'length'));
    case 0xc6:
      return readBin(s, readMsgpackU32(s, 'length'));
    case 0xc7:
      return readExt(s, readU8(s, 'ext8 header'), depth);
    case 0xc8:
      return readExt(s, readMsgpackU16(s, 'ext16 header'), depth);
    case 0xc9:
      return readExt(s, readMsgpackU32(s, 'ext32 header'), depth);
    case 0xca: {
      if (4 > s.end - s.pos) throw new Error('Truncated MessagePack 32-bit number');
      const v = HAS_BUFFER ? (s.buf as Buffer).readFloatBE(s.pos) : readFloat32Be(s.buf, s.pos);
      s.pos += 4;
      return v;
    }
    case 0xcb: {
      if (8 > s.end - s.pos) throw new Error('Truncated MessagePack 64-bit number');
      const v = HAS_BUFFER ? (s.buf as Buffer).readDoubleBE(s.pos) : readFloat64Be(s.buf, s.pos);
      s.pos += 8;
      return v;
    }
    case 0xcc:
      return readU8(s, '8-bit integer');
    case 0xcd:
      return readMsgpackU16(s, '16-bit integer');
    case 0xce:
      return readMsgpackU32(s, '32-bit number');
    case 0xcf: {
      if (8 > s.end - s.pos) throw new Error('Truncated MessagePack 64-bit number');
      const v = HAS_BUFFER
        ? (s.buf as Buffer).readBigUInt64BE(s.pos)
        : readBigUint64Be(s.buf, s.pos);
      s.pos += 8;
      return v;
    }
    case 0xd0: {
      const b = readU8(s, '8-bit integer');
      return b >= 0x80 ? b - 0x100 : b;
    }
    case 0xd1: {
      const v = readMsgpackU16(s, '16-bit integer');
      return v >= 0x8000 ? v - 0x10000 : v;
    }
    case 0xd2:
      return readMsgpackU32(s, '32-bit number') | 0;
    case 0xd3: {
      if (8 > s.end - s.pos) throw new Error('Truncated MessagePack 64-bit number');
      const v = HAS_BUFFER ? (s.buf as Buffer).readBigInt64BE(s.pos) : readBigInt64Be(s.buf, s.pos);
      s.pos += 8;
      return v;
    }
    case 0xd9:
      return readStr(s, readU8(s, 'length'));
    case 0xda:
      return readStr(s, readMsgpackU16(s, 'length'));
    case 0xdb:
      return readStr(s, readMsgpackU32(s, 'length'));
    case 0xdc:
      return readArray(s, readMsgpackU16(s, 'array header'), depth);
    case 0xdd:
      return readArray(s, readMsgpackU32(s, 'array header'), depth);
    case 0xde:
      return readMap(s, readMsgpackU16(s, 'map header'), depth);
    case 0xdf:
      return readMap(s, readMsgpackU32(s, 'map header'), depth);
    default:
      throw new Error(`Unsupported MessagePack opcode 0x${byte.toString(16)}`);
  }
}

export function acquireDecoderState(buffer: Uint8Array, strictUtf8: boolean): DecoderState {
  const len = buffer.byteLength;
  if (len === 0) throw new Error('Empty MessagePack payload');
  const buf =
    HAS_BUFFER && !Buffer.isBuffer(buffer)
      ? Buffer.from(buffer.buffer, buffer.byteOffset, len)
      : buffer;
  if (!decoderActive) {
    decoderActive = true;
    sharedDecoder.buf = buf;
    sharedDecoder.end = len;
    sharedDecoder.strictUtf8 = strictUtf8;
    sharedDecoder.pos = 0;
    return sharedDecoder;
  }
  return { buf, end: len, strictUtf8, pos: 0 };
}

export function releaseDecoderState(state: DecoderState): void {
  if (state === sharedDecoder) {
    sharedDecoder.buf = EMPTY_BYTES;
    decoderActive = false;
  }
}

/** Decode a validated MessagePack payload in a single pass. */
export function decodeNativeMessagePack<T = unknown>(buffer: Uint8Array, strictUtf8 = false): T {
  const state = acquireDecoderState(buffer, strictUtf8);
  try {
    const result = readMsgpackValue(state, 0);
    if (state.pos !== state.end) throw new Error('Trailing bytes after MessagePack payload');
    return result as T;
  } finally {
    releaseDecoderState(state);
  }
}
