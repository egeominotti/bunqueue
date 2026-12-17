/**
 * Single-pass validated, zero-dependency MessagePack decoder for bunqueue-client.
 * Enforces strict RFC 3629 UTF-8, depth <= 128, upfront bounds, ext whitelist
 * (0x00/0xff/0x42), owned copyBuffers, safe __proto__, and no trailing bytes.
 */

import { decodeCachedKey, decodeStrictUtf8 } from './msgpack-utf8.js';

const MAX_MSGPACK_DEPTH = 128;
const MAX_ARRAY_PREALLOC = 1024;
const MAX_EXT_BIGINT_BYTES = 32;
const EMPTY_BYTES = Buffer.alloc(0);

interface State {
  buf: Buffer;
  end: number;
  pos: number;
  pending: number;
}

const sharedState: State = { buf: EMPTY_BYTES, end: 0, pos: 0, pending: 0 };
let stateActive = false;

const u32At = (b: Buffer, p: number): number =>
  ((b[p] << 24) | (b[p + 1] << 16) | (b[p + 2] << 8) | b[p + 3]) >>> 0;
const need = (s: State, n: number, label: string): void => {
  if (n > s.end - s.pos) throw new Error(`Truncated MessagePack ${label}`);
};
const u8 = (s: State, label: string): number => {
  need(s, 1, label);
  return s.buf[s.pos++];
};
const u16 = (s: State, label: string): number => {
  need(s, 2, label);
  const p = s.pos;
  s.pos = p + 2;
  return (s.buf[p] << 8) | s.buf[p + 1];
};
const u32 = (s: State, label: string): number => {
  need(s, 4, label);
  const p = s.pos;
  s.pos = p + 4;
  return ((s.buf[p] << 24) | (s.buf[p + 1] << 16) | (s.buf[p + 2] << 8) | s.buf[p + 3]) >>> 0;
};

function readKey(s: State, depth: number): string {
  if (s.pos >= s.end) throw new Error('Truncated MessagePack payload');
  const b = s.buf[s.pos];
  if (b >= 0xa0 && b <= 0xbf) {
    const len = b & 0x1f;
    s.pos++;
    need(s, len, 'fixstr');
    const key = decodeCachedKey(s.buf, s.pos, len);
    s.pos += len;
    return key;
  }
  const keyVal = readVal(s, depth);
  if (keyVal !== null && (typeof keyVal === 'object' || typeof keyVal === 'function')) {
    throw new Error('Invalid non-primitive MessagePack map key');
  }
  return String(keyVal);
}

function readMap(s: State, count: number, depth: number): Record<string, unknown> {
  if (count === 0) return {};
  const needed = count * 2;
  if (needed > s.end - s.pos || s.pending + needed > s.end - s.pos) {
    throw new Error('MessagePack map length exceeds frame bytes');
  }
  if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
  s.pending += needed;
  const buf = s.buf;
  const end = s.end;
  const obj: Record<string, unknown> = {};
  for (let i = 0; i < count; i++) {
    s.pending--;
    if (s.pos >= end) throw new Error('Truncated MessagePack payload');
    const b = buf[s.pos];
    let k: string;
    if (b >= 0xa0 && b <= 0xbf) {
      const len = b & 0x1f;
      s.pos++;
      if (len > end - s.pos) throw new Error('Truncated MessagePack fixstr');
      k = decodeCachedKey(buf, s.pos, len);
      s.pos += len;
    } else k = readKey(s, depth + 1);
    s.pending--;
    if (s.pos >= end) throw new Error('Truncated MessagePack payload');
    const vb = buf[s.pos];
    let v: unknown;
    if (vb <= 0x7f) ((v = vb), s.pos++);
    else if (vb === 0xc0) ((v = null), s.pos++);
    else if (vb === 0xc2) ((v = false), s.pos++);
    else if (vb === 0xc3) ((v = true), s.pos++);
    else if (vb >= 0xe0) ((v = vb - 0x100), s.pos++);
    else v = readVal(s, depth + 1);
    if (k.length === 9 && k === '__proto__') {
      Object.defineProperty(obj, '__proto__', {
        value: v,
        enumerable: true,
        configurable: true,
        writable: true,
      });
    } else obj[k] = v;
  }
  return obj;
}

function readArray(s: State, count: number, depth: number): unknown[] {
  if (count === 0) return [];
  if (count > s.end - s.pos || s.pending + count > s.end - s.pos) {
    throw new Error('MessagePack array length exceeds frame bytes');
  }
  if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
  s.pending += count;
  if (count <= MAX_ARRAY_PREALLOC) {
    const arr = new Array<unknown>(count);
    for (let i = 0; i < count; i++) {
      s.pending--;
      arr[i] = readVal(s, depth + 1);
    }
    return arr;
  }
  const arr: unknown[] = [];
  for (let i = 0; i < count; i++) {
    s.pending--;
    arr.push(readVal(s, depth + 1));
  }
  return arr;
}

function readBin(s: State, len: number): Uint8Array {
  if (len > s.end - s.pos) throw new Error('MessagePack byte/string length exceeds frame bytes');
  const start = s.pos;
  s.pos += len;
  return Uint8Array.prototype.slice.call(s.buf, start, start + len);
}

function readStr(s: State, len: number): string {
  if (len > s.end - s.pos) throw new Error('MessagePack byte/string length exceeds frame bytes');
  const str = decodeStrictUtf8(s.buf, s.pos, len);
  s.pos += len;
  return str;
}

function readExt(s: State, extLen: number): unknown {
  need(s, 1 + extLen, 'ext payload');
  const extType = s.buf[s.pos++];
  const p = s.pos;
  s.pos += extLen;
  if (extType === 0x00) {
    if (extLen > 1) throw new Error('MessagePack undefined extension has invalid byte size');
    return undefined;
  }
  if (extType === 0xff) {
    if (extLen === 4) return new Date(u32At(s.buf, p) * 1000);
    if (extLen === 8) {
      const hi = u32At(s.buf, p);
      return new Date(((hi & 0x03) * 0x100000000 + u32At(s.buf, p + 4)) * 1000 + (hi >>> 2) / 1e6);
    }
    if (extLen === 12) {
      return new Date(Number(s.buf.readBigInt64BE(p + 4)) * 1000 + u32At(s.buf, p) / 1e6);
    }
    throw new Error('MessagePack timestamp extension has invalid byte size');
  }
  if (extType === 0x42) {
    if (extLen === 0 || extLen > MAX_EXT_BIGINT_BYTES) {
      throw new Error('MessagePack BigInt extension has invalid byte size');
    }
    const first = s.buf[p];
    let bi = BigInt(first & 0x80 ? first - 0x100 : first);
    for (let i = 1; i < extLen; i++) bi = (bi << 8n) | BigInt(s.buf[p + i]);
    return bi;
  }
  throw new Error(`Disallowed MessagePack extension 0x${extType.toString(16)}`);
}

function readFixedNum(s: State, byte: number): number | bigint {
  if (byte === 0xcc) return u8(s, '8-bit integer');
  if (byte === 0xd0) {
    const b = u8(s, '8-bit integer');
    return b >= 0x80 ? b - 0x100 : b;
  }
  if (byte === 0xcd) return u16(s, '16-bit integer');
  if (byte === 0xd1) {
    const v = u16(s, '16-bit integer');
    return v >= 0x8000 ? v - 0x10000 : v;
  }
  if (byte === 0xce) return u32(s, '32-bit number');
  if (byte === 0xd2) return u32(s, '32-bit number') | 0;
  if (byte === 0xca) {
    need(s, 4, '32-bit number');
    const v = s.buf.readFloatBE(s.pos);
    s.pos += 4;
    return v;
  }
  need(s, 8, '64-bit number');
  const p = s.pos;
  s.pos = p + 8;
  return byte === 0xcb
    ? s.buf.readDoubleBE(p)
    : byte === 0xcf
      ? s.buf.readBigUInt64BE(p)
      : s.buf.readBigInt64BE(p);
}

function readVal(s: State, depth: number): unknown {
  if (s.pos >= s.end) throw new Error('Truncated MessagePack payload');
  const byte = s.buf[s.pos++];
  if (byte <= 0x7f) return byte;
  if (byte >= 0xe0) return byte - 0x100;
  if (byte >= 0xa0 && byte <= 0xbf) {
    const len = byte & 0x1f;
    need(s, len, 'fixstr');
    const str = decodeStrictUtf8(s.buf, s.pos, len);
    s.pos += len;
    return str;
  }
  if (byte >= 0x80 && byte <= 0x8f) return readMap(s, byte & 0x0f, depth);
  if (byte >= 0x90 && byte <= 0x9f) return readArray(s, byte & 0x0f, depth);
  if (byte >= 0xd4 && byte <= 0xd8) return readExt(s, 1 << (byte - 0xd4));
  if (byte >= 0xca && byte <= 0xd3) return readFixedNum(s, byte);

  if (byte === 0xc0) return null;
  if (byte === 0xc2) return false;
  if (byte === 0xc3) return true;
  if (byte === 0xc1) throw new Error('Invalid MessagePack opcode 0xc1');
  if (byte === 0xc4) return readBin(s, u8(s, 'length'));
  if (byte === 0xc5) return readBin(s, u16(s, 'length'));
  if (byte === 0xc6) return readBin(s, u32(s, 'length'));
  if (byte === 0xc7) return readExt(s, u8(s, 'ext header'));
  if (byte === 0xc8) return readExt(s, u16(s, 'ext header'));
  if (byte === 0xc9) return readExt(s, u32(s, 'ext header'));
  if (byte === 0xd9) return readStr(s, u8(s, 'length'));
  if (byte === 0xda) return readStr(s, u16(s, 'length'));
  if (byte === 0xdb) return readStr(s, u32(s, 'length'));
  if (byte === 0xdc) return readArray(s, u16(s, 'container header'), depth);
  if (byte === 0xdd) return readArray(s, u32(s, 'container header'), depth);
  if (byte === 0xde) return readMap(s, u16(s, 'container header'), depth);
  if (byte === 0xdf) return readMap(s, u32(s, 'container header'), depth);
  throw new Error(`Unsupported MessagePack opcode 0x${byte.toString(16)}`);
}

/** Decode a validated MessagePack response buffer in a single pass. */
export function decodeMessagePackFrame(payload: Uint8Array): unknown {
  const len = payload.byteLength;
  if (len === 0) throw new Error('Empty MessagePack payload');
  const buf = Buffer.isBuffer(payload)
    ? payload
    : Buffer.from(payload.buffer, payload.byteOffset, len);
  const useShared = !stateActive;
  const state: State = useShared
    ? ((stateActive = true),
      (sharedState.buf = buf),
      (sharedState.end = len),
      (sharedState.pos = 0),
      (sharedState.pending = 0),
      sharedState)
    : { buf, end: len, pos: 0, pending: 0 };
  try {
    const value = readVal(state, 0);
    if (state.pos !== len) throw new Error('Trailing bytes after MessagePack payload');
    return value;
  } finally {
    if (useShared) {
      sharedState.buf = EMPTY_BYTES;
      stateActive = false;
    }
  }
}
