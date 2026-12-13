/**
 * Reusable bounded slab writer primitives shared by core MessagePack and Workflow codecs.
 * Zero `Bun.*` globals: portable across Bun, Node 20+, Deno 2+, and Cloudflare Workers.
 */

import { writeF64Be, writeI64Be, writeU32Be } from './ext';
import { writeUtf8Bytes } from './utf8';

export const HAS_BUFFER = typeof Buffer !== 'undefined';
export const INITIAL_SLAB_BYTES = 64 * 1024;
export const MAX_RETAINED_SLAB_BYTES = 512 * 1024;
export const DETACH_SMALL_SLICE_LIMIT = 64 * 1024;

export interface EncoderState {
  buf: Uint8Array;
  pos: number;
  start: number;
  limit: number;
  strictClient: boolean;
}

/** Optional zero-alloc MessagePack direct-write hook for domain hot objects (e.g. CompactJob). */
export const MSGPACK_ENCODE = Symbol.for('bunqueue.msgpack.encode');
export type MsgpackValueWriter = (s: EncoderState, value: unknown, depth: number) => void;
export type MsgpackEncodeFn = (
  s: EncoderState,
  writeValue: MsgpackValueWriter,
  depth: number
) => void;

export function writeRaw(s: EncoderState, bytes: Uint8Array): void {
  const len = bytes.byteLength;
  if (s.limit > 0 && s.pos - s.start + len > s.limit)
    throw new RangeError(`Frame size exceeds maximum ${s.limit}`);
  if (s.pos + len > s.buf.byteLength) ensureRoom(s, len);
  s.buf.set(bytes, s.pos);
  s.pos += len;
}

export function allocSlab(size: number): Uint8Array {
  return HAS_BUFFER ? Buffer.allocUnsafeSlow(size) : new Uint8Array(size);
}

export function makeEncoderState(size = INITIAL_SLAB_BYTES): EncoderState {
  return { buf: allocSlab(size), pos: 0, start: 0, limit: 0, strictClient: false };
}

export function ensureRoom(s: EncoderState, extra: number): void {
  if (s.pos + extra <= s.buf.byteLength) return;
  const used = s.pos - s.start;
  if (s.limit > 0 && used >= s.limit) throw new RangeError(`Frame size exceeds maximum ${s.limit}`);
  let nextSize = s.buf.byteLength;
  const targetMin = used + extra;
  while (nextSize < targetMin) {
    nextSize = nextSize < 1024 * 1024 ? nextSize * 2 : Math.ceil(nextSize * 1.5);
  }
  if (s.limit > 0 && targetMin <= s.limit && nextSize > s.limit) nextSize = s.limit;
  const next = allocSlab(nextSize);
  if (used > 0) next.set(s.buf.subarray(s.start, s.pos), 0);
  s.buf = next;
  s.pos = used;
  s.start = 0;
}

export function writeNumber(s: EncoderState, n: number): void {
  if (n >>> 0 === n) {
    if (n < 0x80) {
      if (s.pos + 1 > s.buf.byteLength) ensureRoom(s, 1);
      s.buf[s.pos++] = n;
    } else if (n < 0x100) {
      if (s.pos + 2 > s.buf.byteLength) ensureRoom(s, 2);
      s.buf[s.pos++] = 0xcc;
      s.buf[s.pos++] = n;
    } else if (n < 0x10000) {
      if (s.pos + 3 > s.buf.byteLength) ensureRoom(s, 3);
      s.buf[s.pos++] = 0xcd;
      s.buf[s.pos++] = n >>> 8;
      s.buf[s.pos++] = n & 0xff;
    } else {
      if (s.pos + 5 > s.buf.byteLength) ensureRoom(s, 5);
      s.buf[s.pos++] = 0xce;
      writeU32Be(s.buf, s.pos, n);
      s.pos += 4;
    }
    return;
  }
  if ((n | 0) === n) {
    if (n >= -0x20) {
      if (s.pos + 1 > s.buf.byteLength) ensureRoom(s, 1);
      s.buf[s.pos++] = n & 0xff;
    } else if (n >= -0x80) {
      if (s.pos + 2 > s.buf.byteLength) ensureRoom(s, 2);
      s.buf[s.pos++] = 0xd0;
      s.buf[s.pos++] = n & 0xff;
    } else if (n >= -0x8000) {
      if (s.pos + 3 > s.buf.byteLength) ensureRoom(s, 3);
      s.buf[s.pos++] = 0xd1;
      s.buf[s.pos++] = (n >>> 8) & 0xff;
      s.buf[s.pos++] = n & 0xff;
    } else {
      if (s.pos + 5 > s.buf.byteLength) ensureRoom(s, 5);
      s.buf[s.pos++] = 0xd2;
      writeU32Be(s.buf, s.pos, n >>> 0);
      s.pos += 4;
    }
    return;
  }
  if (s.pos + 9 > s.buf.byteLength) ensureRoom(s, 9);
  s.buf[s.pos++] = 0xcb;
  writeF64Be(s.buf, s.pos, n);
  s.pos += 8;
}

export function writeString(s: EncoderState, str: string): void {
  const strLen = str.length;
  if (strLen < 0x20) {
    const need = 2 + strLen * 3;
    if (s.pos + need > s.buf.byteLength) ensureRoom(s, need);
    const startPos = s.pos;
    const b = s.buf;
    const body = startPos + 1;
    let i = 0;
    for (; i < strLen; i++) {
      const c = str.charCodeAt(i);
      if (c >= 0x80) break;
      b[body + i] = c;
    }
    if (i === strLen) {
      b[startPos] = 0xa0 | strLen;
      s.pos = body + strLen;
      return;
    }
    const byteLen = writeUtf8Bytes(b, body, str);
    if (byteLen < 0x20) {
      b[startPos] = 0xa0 | byteLen;
      s.pos = body + byteLen;
    } else {
      b.copyWithin(startPos + 2, body, body + byteLen);
      b[startPos] = 0xd9;
      b[startPos + 1] = byteLen;
      s.pos = startPos + 2 + byteLen;
    }
    return;
  }
  if (strLen <= 64) {
    const need = 2 + strLen * 3;
    if (s.pos + need > s.buf.byteLength) ensureRoom(s, need);
    const startPos = s.pos;
    const b = s.buf;
    const body = startPos + 2;
    let i = 0;
    for (; i < strLen; i++) {
      const c = str.charCodeAt(i);
      if (c >= 0x80) break;
      b[body + i] = c;
    }
    const byteLen = i === strLen ? strLen : writeUtf8Bytes(b, body, str);
    b[startPos] = 0xd9;
    b[startPos + 1] = byteLen;
    s.pos = body + byteLen;
    return;
  }
  const headerSize = strLen < 0x100 ? 2 : strLen < 0x10000 ? 3 : 5;
  if (s.limit > 0 && s.pos - s.start + headerSize + strLen > s.limit)
    throw new RangeError(`String length ${strLen} exceeds maximum frame size`);
  const need = headerSize + strLen * 3 + 4;
  if (s.pos + need > s.buf.byteLength) ensureRoom(s, need);
  const startPos = s.pos;
  const byteLen = writeUtf8Bytes(s.buf, startPos + headerSize, str);
  const b = s.buf;
  if (byteLen < 0x100) {
    b[startPos] = 0xd9;
    b[startPos + 1] = byteLen;
    s.pos = startPos + 2 + byteLen;
  } else if (byteLen < 0x10000) {
    if (headerSize < 3)
      b.copyWithin(startPos + 3, startPos + headerSize, startPos + headerSize + byteLen);
    b[startPos] = 0xda;
    b[startPos + 1] = byteLen >>> 8;
    b[startPos + 2] = byteLen & 0xff;
    s.pos = startPos + 3 + byteLen;
  } else {
    if (headerSize < 5)
      b.copyWithin(startPos + 5, startPos + headerSize, startPos + headerSize + byteLen);
    b[startPos] = 0xdb;
    writeU32Be(b, startPos + 1, byteLen);
    s.pos = startPos + 5 + byteLen;
  }
  if (s.limit > 0 && s.pos - s.start > s.limit)
    throw new RangeError(`Frame size exceeds maximum ${s.limit}`);
}

export function writeBytes(s: EncoderState, bytes: Uint8Array): void {
  const len = bytes.byteLength;
  const hdr = len < 0x100 ? 2 : len < 0x10000 ? 3 : 5;
  if (s.limit > 0 && s.pos - s.start + hdr + len > s.limit)
    throw new RangeError(`Binary payload ${len} bytes exceeds maximum frame size`);
  if (s.pos + hdr + len > s.buf.byteLength) ensureRoom(s, hdr + len);
  if (hdr === 2) {
    s.buf[s.pos++] = 0xc4;
    s.buf[s.pos++] = len;
  } else if (hdr === 3) {
    s.buf[s.pos++] = 0xc5;
    s.buf[s.pos++] = len >>> 8;
    s.buf[s.pos++] = len & 0xff;
  } else {
    s.buf[s.pos++] = 0xc6;
    writeU32Be(s.buf, s.pos, len);
    s.pos += 4;
  }
  s.buf.set(bytes, s.pos);
  s.pos += len;
}

export function writeExtHeader(s: EncoderState, type: number, len: number): void {
  if (len === 1 || len === 2 || len === 4 || len === 8 || len === 16) {
    ensureRoom(s, 2 + len);
    s.buf[s.pos++] =
      len === 1 ? 0xd4 : len === 2 ? 0xd5 : len === 4 ? 0xd6 : len === 8 ? 0xd7 : 0xd8;
  } else if (len < 0x100) {
    ensureRoom(s, 3 + len);
    s.buf[s.pos++] = 0xc7;
    s.buf[s.pos++] = len;
  } else if (len < 0x10000) {
    ensureRoom(s, 4 + len);
    s.buf[s.pos++] = 0xc8;
    s.buf[s.pos++] = len >>> 8;
    s.buf[s.pos++] = len & 0xff;
  } else {
    ensureRoom(s, 6 + len);
    s.buf[s.pos++] = 0xc9;
    writeU32Be(s.buf, s.pos, len);
    s.pos += 4;
  }
  s.buf[s.pos++] = type;
}

export function writeDate(s: EncoderState, date: Date): void {
  const ms = date.getTime();
  if (Number.isNaN(ms)) {
    ensureRoom(s, 3);
    s.buf[s.pos++] = 0xd4;
    s.buf[s.pos++] = 0xff;
    s.buf[s.pos++] = 0xff;
    return;
  }
  const sec = Math.floor(ms / 1000);
  const ns = (ms - sec * 1000) * 1_000_000;
  if (ns === 0 && sec >= 0 && sec <= 0xffffffff) {
    ensureRoom(s, 6);
    s.buf[s.pos++] = 0xd6;
    s.buf[s.pos++] = 0xff;
    writeU32Be(s.buf, s.pos, sec);
    s.pos += 4;
  } else if (sec >= 0 && sec <= 0x3ffffffff) {
    ensureRoom(s, 10);
    s.buf[s.pos++] = 0xd7;
    s.buf[s.pos++] = 0xff;
    writeU32Be(s.buf, s.pos, ((ns << 2) | Math.floor(sec / 0x100000000)) >>> 0);
    writeU32Be(s.buf, s.pos + 4, sec >>> 0);
    s.pos += 8;
  } else {
    ensureRoom(s, 15);
    s.buf[s.pos++] = 0xc7;
    s.buf[s.pos++] = 12;
    s.buf[s.pos++] = 0xff;
    writeU32Be(s.buf, s.pos, ns);
    writeI64Be(s.buf, s.pos + 4, BigInt(sec));
    s.pos += 12;
  }
}

function writeContainerHeader(s: EncoderState, len: number, isMap: boolean): void {
  const hdr = len < 0x10 ? 1 : len < 0x10000 ? 3 : 5;
  const min = isMap ? len * 2 : len;
  if (s.limit > 0 && s.pos - s.start + hdr + min > s.limit)
    throw new RangeError(`Frame size exceeds maximum ${s.limit}`);
  if (s.pos + hdr > s.buf.byteLength) ensureRoom(s, hdr);
  if (hdr === 1) {
    s.buf[s.pos++] = (isMap ? 0x80 : 0x90) | len;
  } else if (hdr === 3) {
    s.buf[s.pos++] = isMap ? 0xde : 0xdc;
    s.buf[s.pos++] = len >>> 8;
    s.buf[s.pos++] = len & 0xff;
  } else {
    s.buf[s.pos++] = isMap ? 0xdf : 0xdd;
    writeU32Be(s.buf, s.pos, len);
    s.pos += 4;
  }
}

export const writeArrayHeader = (s: EncoderState, len: number): void =>
  writeContainerHeader(s, len, false);
export const writeMapHeader = (s: EncoderState, len: number): void =>
  writeContainerHeader(s, len, true);
