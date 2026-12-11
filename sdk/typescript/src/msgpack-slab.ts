/**
 * Bounded reusable slab buffer and primitive MessagePack writers for bunqueue-client.
 */

import { writeUtf8 } from './msgpack-utf8.js';

export const INITIAL_SLAB = 64 * 1024;
export const MAX_RETAINED_SLAB = 512 * 1024;
export const DETACH_SLICE_LIMIT = 64 * 1024;

export interface Slab {
  buf: Buffer;
  pos: number;
  start: number;
}

export function writeU32Be(buf: Buffer, pos: number, v: number): void {
  buf[pos] = (v >>> 24) & 0xff;
  buf[pos + 1] = (v >>> 16) & 0xff;
  buf[pos + 2] = (v >>> 8) & 0xff;
  buf[pos + 3] = v & 0xff;
}

export function makeSlab(size = INITIAL_SLAB): Slab {
  return { buf: Buffer.allocUnsafeSlow(size), pos: 0, start: 0 };
}

export function ensure(s: Slab, extra: number): void {
  if (s.pos + extra <= s.buf.byteLength) return;
  const used = s.pos - s.start;
  let nextSize = s.buf.byteLength;
  const minSize = used + extra;
  while (nextSize < minSize) {
    nextSize = nextSize < 1024 * 1024 ? nextSize * 2 : Math.ceil(nextSize * 1.5);
  }
  const next = Buffer.allocUnsafeSlow(nextSize);
  if (used > 0) s.buf.copy(next, 0, s.start, s.pos);
  s.buf = next;
  s.pos = used;
  s.start = 0;
}

export function writeStr(s: Slab, str: string): void {
  const len = str.length;
  if (len < 0x20) {
    const need = 2 + len * 3;
    if (s.pos + need > s.buf.byteLength) ensure(s, need);
    const startPos = s.pos;
    const b = s.buf;
    const body = startPos + 1;
    let i = 0;
    for (; i < len; i++) {
      const c = str.charCodeAt(i);
      if (c >= 0x80) break;
      b[body + i] = c;
    }
    if (i === len) {
      b[startPos] = 0xa0 | len;
      s.pos = body + len;
      return;
    }
    const n = writeUtf8(b, body, str);
    if (n < 0x20) {
      b[startPos] = 0xa0 | n;
      s.pos = body + n;
    } else {
      b.copyWithin(startPos + 2, body, body + n);
      b[startPos] = 0xd9;
      b[startPos + 1] = n;
      s.pos = startPos + 2 + n;
    }
    return;
  }
  if (len <= 64) {
    const need = 2 + len * 3;
    if (s.pos + need > s.buf.byteLength) ensure(s, need);
    const startPos = s.pos;
    const b = s.buf;
    const body = startPos + 2;
    let i = 0;
    for (; i < len; i++) {
      const c = str.charCodeAt(i);
      if (c >= 0x80) break;
      b[body + i] = c;
    }
    const n = i === len ? len : writeUtf8(b, body, str);
    b[startPos] = 0xd9;
    b[startPos + 1] = n;
    s.pos = body + n;
    return;
  }
  const hdr = len < 0x100 ? 2 : len < 0x10000 ? 3 : 5;
  const need = hdr + len * 3 + 4;
  if (s.pos + need > s.buf.byteLength) ensure(s, need);
  const startPos = s.pos;
  const n = writeUtf8(s.buf, startPos + hdr, str);
  const b = s.buf;
  if (n < 0x100) {
    b[startPos] = 0xd9;
    b[startPos + 1] = n;
    s.pos = startPos + 2 + n;
  } else if (n < 0x10000) {
    if (hdr < 3) b.copyWithin(startPos + 3, startPos + hdr, startPos + hdr + n);
    b[startPos] = 0xda;
    b[startPos + 1] = n >>> 8;
    b[startPos + 2] = n & 0xff;
    s.pos = startPos + 3 + n;
  } else {
    if (hdr < 5) b.copyWithin(startPos + 5, startPos + hdr, startPos + hdr + n);
    b[startPos] = 0xdb;
    writeU32Be(b, startPos + 1, n);
    s.pos = startPos + 5 + n;
  }
}

export function writeBin(s: Slab, bytes: Uint8Array): void {
  const len = bytes.byteLength;
  if (len < 0x100) {
    if (s.pos + 2 + len > s.buf.byteLength) ensure(s, 2 + len);
    s.buf[s.pos++] = 0xc4;
    s.buf[s.pos++] = len;
  } else if (len < 0x10000) {
    if (s.pos + 3 + len > s.buf.byteLength) ensure(s, 3 + len);
    s.buf[s.pos++] = 0xc5;
    s.buf[s.pos++] = len >>> 8;
    s.buf[s.pos++] = len & 0xff;
  } else {
    if (s.pos + 5 + len > s.buf.byteLength) ensure(s, 5 + len);
    s.buf[s.pos++] = 0xc6;
    writeU32Be(s.buf, s.pos, len);
    s.pos += 4;
  }
  s.buf.set(bytes, s.pos);
  s.pos += len;
}

export function writeNum(s: Slab, n: number): void {
  if (n >>> 0 === n) {
    if (n < 0x80) {
      if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
      s.buf[s.pos++] = n;
    } else if (n < 0x100) {
      if (s.pos + 2 > s.buf.byteLength) ensure(s, 2);
      s.buf[s.pos++] = 0xcc;
      s.buf[s.pos++] = n;
    } else if (n < 0x10000) {
      if (s.pos + 3 > s.buf.byteLength) ensure(s, 3);
      s.buf[s.pos++] = 0xcd;
      s.buf[s.pos++] = n >>> 8;
      s.buf[s.pos++] = n & 0xff;
    } else {
      if (s.pos + 5 > s.buf.byteLength) ensure(s, 5);
      s.buf[s.pos++] = 0xce;
      writeU32Be(s.buf, s.pos, n);
      s.pos += 4;
    }
    return;
  }
  if ((n | 0) === n) {
    if (n >= -0x20) {
      if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
      s.buf[s.pos++] = n & 0xff;
    } else if (n >= -0x80) {
      if (s.pos + 2 > s.buf.byteLength) ensure(s, 2);
      s.buf[s.pos++] = 0xd0;
      s.buf[s.pos++] = n & 0xff;
    } else if (n >= -0x8000) {
      if (s.pos + 3 > s.buf.byteLength) ensure(s, 3);
      s.buf[s.pos++] = 0xd1;
      s.buf[s.pos++] = (n >>> 8) & 0xff;
      s.buf[s.pos++] = n & 0xff;
    } else {
      if (s.pos + 5 > s.buf.byteLength) ensure(s, 5);
      s.buf[s.pos++] = 0xd2;
      writeU32Be(s.buf, s.pos, n >>> 0);
      s.pos += 4;
    }
    return;
  }
  if (s.pos + 9 > s.buf.byteLength) ensure(s, 9);
  s.buf[s.pos++] = 0xcb;
  s.buf.writeDoubleBE(n, s.pos);
  s.pos += 8;
}

export function writeDate(s: Slab, date: Date): void {
  const ms = date.getTime();
  if (Number.isNaN(ms)) throw new RangeError('Invalid Date');
  const sec = Math.floor(ms / 1000);
  const ns = (ms - sec * 1000) * 1_000_000;
  if (ns === 0 && sec >= 0 && sec <= 0xffffffff) {
    ensure(s, 6);
    s.buf[s.pos++] = 0xd6;
    s.buf[s.pos++] = 0xff;
    writeU32Be(s.buf, s.pos, sec);
    s.pos += 4;
  } else if (sec >= 0 && sec <= 0x3ffffffff) {
    ensure(s, 10);
    s.buf[s.pos++] = 0xd7;
    s.buf[s.pos++] = 0xff;
    writeU32Be(s.buf, s.pos, ((ns << 2) | Math.floor(sec / 0x100000000)) >>> 0);
    writeU32Be(s.buf, s.pos + 4, sec >>> 0);
    s.pos += 8;
  } else {
    ensure(s, 15);
    s.buf[s.pos++] = 0xc7;
    s.buf[s.pos++] = 12;
    s.buf[s.pos++] = 0xff;
    writeU32Be(s.buf, s.pos, ns);
    s.buf.writeBigInt64BE(BigInt(sec), s.pos + 4);
    s.pos += 12;
  }
}
