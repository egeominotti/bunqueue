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
  decodeTimestampExt,
  decodeTypedArrayExt,
} from './ext';
import { decodeCachedFixstrKey, decodeUtf8String } from './utf8';

const MAX_MSGPACK_DEPTH = 128;
const HAS_BUFFER = typeof Buffer !== 'undefined';
const EMPTY_BYTES = new Uint8Array(0);

interface DecoderState {
  buf: Uint8Array;
  view: DataView | null;
  end: number;
  strictUtf8: boolean;
  pos: number;
}

const sharedDecoder: DecoderState = {
  buf: EMPTY_BYTES,
  view: null,
  end: 0,
  strictUtf8: false,
  pos: 0,
};
let decoderActive = false;

const getView = (s: DecoderState): DataView =>
  (s.view ??= new DataView(s.buf.buffer, s.buf.byteOffset, s.end));

const u16 = (s: DecoderState, label: string): number => {
  if (2 > s.end - s.pos) throw new Error(`Truncated MessagePack ${label}`);
  const p = s.pos;
  s.pos = p + 2;
  return (s.buf[p] << 8) | s.buf[p + 1];
};

const u32 = (s: DecoderState, label: string): number => {
  if (4 > s.end - s.pos) throw new Error(`Truncated MessagePack ${label}`);
  const p = s.pos;
  s.pos = p + 4;
  return ((s.buf[p] << 24) | (s.buf[p + 1] << 16) | (s.buf[p + 2] << 8) | s.buf[p + 3]) >>> 0;
};

function readMapKey(s: DecoderState, depth: number): string {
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
  const keyVal = readValue(s, depth);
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
  const obj: Record<string, unknown> = {};
  for (let i = 0; i < count; i++) {
    const key = readMapKey(s, nextDepth);
    const val = readValue(s, nextDepth);
    if (key === '__proto__') {
      Object.defineProperty(obj, '__proto__', {
        value: val,
        enumerable: true,
        configurable: true,
        writable: true,
      });
    } else {
      obj[key] = val;
    }
  }
  return obj;
}

function readArray(s: DecoderState, count: number, depth: number): unknown[] {
  if (count === 0) return [];
  if (count > s.end - s.pos) throw new Error('MessagePack array length exceeds frame bytes');
  if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
  const nextDepth = depth + 1;
  const arr = new Array<unknown>(count);
  for (let i = 0; i < count; i++) {
    arr[i] = readValue(s, nextDepth);
  }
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

  switch (extType) {
    case 0x00:
      return undefined;
    case 0xff:
      return decodeTimestampExt(getView(s), dataPos, extLen, false);
    case 0x42:
      return decodeBigIntExt(s.buf, dataPos, extLen);
    case 0x65:
      if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
      return constructErrorFromTuple(readValue(s, depth + 1));
    case 0x73: {
      if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
      const items = readValue(s, depth + 1);
      return new Set(Array.isArray(items) ? items : []);
    }
    case 0x78: {
      if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
      const pair = readValue(s, depth + 1);
      if (!Array.isArray(pair)) throw new Error('Invalid MessagePack RegExp extension payload');
      return new RegExp(String(pair[0]), pair[1] !== undefined ? String(pair[1]) : undefined);
    }
    case 0x74:
      return decodeTypedArrayExt(s.buf, dataPos, extLen);
    case 0x62:
    case 0x69:
    case 0x70:
    case 0x72:
      throw new Error(`Disallowed MessagePack extension 0x${extType.toString(16)}`);
    default:
      throw new Error(`Unsupported MessagePack extension 0x${extType.toString(16)}`);
  }
}

function readValue(s: DecoderState, depth: number): unknown {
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
      if (1 > s.end - s.pos) throw new Error('Truncated MessagePack length');
      return readBin(s, s.buf[s.pos++]);
    case 0xc5:
      return readBin(s, u16(s, 'length'));
    case 0xc6:
      return readBin(s, u32(s, 'length'));
    case 0xc7:
      if (1 > s.end - s.pos) throw new Error('Truncated MessagePack ext8 header');
      return readExt(s, s.buf[s.pos++], depth);
    case 0xc8:
      return readExt(s, u16(s, 'ext16 header'), depth);
    case 0xc9:
      return readExt(s, u32(s, 'ext32 header'), depth);
    case 0xca: {
      if (4 > s.end - s.pos) throw new Error('Truncated MessagePack 32-bit number');
      const v = getView(s).getFloat32(s.pos);
      s.pos += 4;
      return v;
    }
    case 0xcb: {
      if (8 > s.end - s.pos) throw new Error('Truncated MessagePack 64-bit number');
      const v = getView(s).getFloat64(s.pos);
      s.pos += 8;
      return v;
    }
    case 0xcc:
      if (1 > s.end - s.pos) throw new Error('Truncated MessagePack 8-bit integer');
      return s.buf[s.pos++];
    case 0xcd:
      return u16(s, '16-bit integer');
    case 0xce:
      return u32(s, '32-bit number');
    case 0xcf: {
      if (8 > s.end - s.pos) throw new Error('Truncated MessagePack 64-bit number');
      const v = getView(s).getBigUint64(s.pos);
      s.pos += 8;
      return v;
    }
    case 0xd0: {
      if (1 > s.end - s.pos) throw new Error('Truncated MessagePack 8-bit integer');
      const b = s.buf[s.pos++];
      return b >= 0x80 ? b - 0x100 : b;
    }
    case 0xd1: {
      if (2 > s.end - s.pos) throw new Error('Truncated MessagePack 16-bit integer');
      const p = s.pos;
      s.pos = p + 2;
      const v = (s.buf[p] << 8) | s.buf[p + 1];
      return v >= 0x8000 ? v - 0x10000 : v;
    }
    case 0xd2: {
      if (4 > s.end - s.pos) throw new Error('Truncated MessagePack 32-bit number');
      const p = s.pos;
      s.pos = p + 4;
      return (s.buf[p] << 24) | (s.buf[p + 1] << 16) | (s.buf[p + 2] << 8) | s.buf[p + 3];
    }
    case 0xd3: {
      if (8 > s.end - s.pos) throw new Error('Truncated MessagePack 64-bit number');
      const v = getView(s).getBigInt64(s.pos);
      s.pos += 8;
      return v;
    }
    case 0xd9:
      if (1 > s.end - s.pos) throw new Error('Truncated MessagePack length');
      return readStr(s, s.buf[s.pos++]);
    case 0xda:
      return readStr(s, u16(s, 'length'));
    case 0xdb:
      return readStr(s, u32(s, 'length'));
    case 0xdc:
      return readArray(s, u16(s, 'array header'), depth);
    case 0xdd:
      return readArray(s, u32(s, 'array header'), depth);
    case 0xde:
      return readMap(s, u16(s, 'map header'), depth);
    case 0xdf:
      return readMap(s, u32(s, 'map header'), depth);
    default:
      throw new Error(`Unsupported MessagePack opcode 0x${byte.toString(16)}`);
  }
}

/** Decode a validated MessagePack payload in a single pass. */
export function decodeNativeMessagePack<T = unknown>(buffer: Uint8Array, strictUtf8 = false): T {
  const len = buffer.byteLength;
  if (len === 0) throw new Error('Empty MessagePack payload');
  const buf =
    HAS_BUFFER && !Buffer.isBuffer(buffer)
      ? Buffer.from(buffer.buffer, buffer.byteOffset, len)
      : buffer;
  const useShared = !decoderActive;
  let state: DecoderState;
  if (useShared) {
    decoderActive = true;
    sharedDecoder.buf = buf;
    sharedDecoder.view = null;
    sharedDecoder.end = len;
    sharedDecoder.strictUtf8 = strictUtf8;
    sharedDecoder.pos = 0;
    state = sharedDecoder;
  } else state = { buf, view: null, end: len, strictUtf8, pos: 0 };
  try {
    const result = readValue(state, 0);
    if (state.pos !== len) throw new Error('Trailing bytes after MessagePack payload');
    return result as T;
  } finally {
    if (useShared) {
      sharedDecoder.buf = EMPTY_BYTES;
      sharedDecoder.view = null;
      decoderActive = false;
    }
  }
}
