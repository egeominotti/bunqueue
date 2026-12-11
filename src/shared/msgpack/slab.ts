/**
 * Reusable bounded slab writer primitives shared by core MessagePack and Workflow codecs.
 * Zero `Bun.*` globals: portable across Bun, Node 20+, Deno 2+, and Cloudflare Workers.
 */

import { writeUtf8Bytes } from './utf8';

export const HAS_BUFFER = typeof Buffer !== 'undefined';
export const INITIAL_SLAB_BYTES = 8 * 1024;
export const MAX_RETAINED_SLAB_BYTES = 512 * 1024;
export const DETACH_SMALL_SLICE_LIMIT = 64 * 1024;

export interface EncoderState {
  buf: Uint8Array;
  view: DataView;
  pos: number;
  start: number;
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
  ensureRoom(s, len);
  s.buf.set(bytes, s.pos);
  s.pos += len;
}

export function allocSlab(size: number): Uint8Array {
  return HAS_BUFFER ? Buffer.allocUnsafeSlow(size) : new Uint8Array(size);
}

export function makeEncoderState(size = INITIAL_SLAB_BYTES): EncoderState {
  const buf = allocSlab(size);
  return { buf, view: new DataView(buf.buffer, buf.byteOffset, buf.byteLength), pos: 0, start: 0 };
}

export function ensureRoom(s: EncoderState, extra: number): void {
  if (s.pos + extra <= s.buf.byteLength) return;
  const used = s.pos - s.start;
  let nextSize = s.buf.byteLength;
  const targetMin = used + extra;
  while (nextSize < targetMin) {
    nextSize = nextSize < 1024 * 1024 ? nextSize * 2 : Math.ceil(nextSize * 1.5);
  }
  const next = allocSlab(nextSize);
  if (used > 0) next.set(s.buf.subarray(s.start, s.pos), 0);
  s.buf = next;
  s.view = new DataView(next.buffer, next.byteOffset, next.byteLength);
  s.pos = used;
  s.start = 0;
}

export function writeNumber(s: EncoderState, n: number): void {
  if (n >>> 0 === n) {
    if (n < 0x80) {
      ensureRoom(s, 1);
      s.buf[s.pos++] = n;
    } else if (n < 0x100) {
      ensureRoom(s, 2);
      s.buf[s.pos++] = 0xcc;
      s.buf[s.pos++] = n;
    } else if (n < 0x10000) {
      ensureRoom(s, 3);
      s.buf[s.pos++] = 0xcd;
      s.buf[s.pos++] = n >>> 8;
      s.buf[s.pos++] = n & 0xff;
    } else {
      ensureRoom(s, 5);
      s.buf[s.pos++] = 0xce;
      s.view.setUint32(s.pos, n);
      s.pos += 4;
    }
    return;
  }
  if ((n | 0) === n) {
    if (n >= -0x20) {
      ensureRoom(s, 1);
      s.buf[s.pos++] = n & 0xff;
    } else if (n >= -0x80) {
      ensureRoom(s, 2);
      s.buf[s.pos++] = 0xd0;
      s.buf[s.pos++] = n & 0xff;
    } else if (n >= -0x8000) {
      ensureRoom(s, 3);
      s.buf[s.pos++] = 0xd1;
      s.view.setInt16(s.pos, n);
      s.pos += 2;
    } else {
      ensureRoom(s, 5);
      s.buf[s.pos++] = 0xd2;
      s.view.setInt32(s.pos, n);
      s.pos += 4;
    }
    return;
  }
  ensureRoom(s, 9);
  s.buf[s.pos++] = 0xcb;
  s.view.setFloat64(s.pos, n);
  s.pos += 8;
}

export function writeString(s: EncoderState, str: string): void {
  const strLen = str.length;
  if (strLen < 0x20) {
    ensureRoom(s, 2 + strLen * 3);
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
  const headerSize = strLen < 0x100 ? 2 : strLen < 0x10000 ? 3 : 5;
  ensureRoom(s, headerSize + strLen * 3 + 4);
  const startPos = s.pos;
  const byteLen = writeUtf8Bytes(s.buf, startPos + headerSize, str);
  const b = s.buf;
  if (byteLen < 0x100) {
    b[startPos] = 0xd9;
    b[startPos + 1] = byteLen;
    s.pos = startPos + 2 + byteLen;
  } else if (byteLen < 0x10000) {
    if (headerSize < 3) {
      b.copyWithin(startPos + 3, startPos + headerSize, startPos + headerSize + byteLen);
    }
    b[startPos] = 0xda;
    b[startPos + 1] = byteLen >>> 8;
    b[startPos + 2] = byteLen & 0xff;
    s.pos = startPos + 3 + byteLen;
  } else {
    if (headerSize < 5) {
      b.copyWithin(startPos + 5, startPos + headerSize, startPos + headerSize + byteLen);
    }
    b[startPos] = 0xdb;
    s.view.setUint32(startPos + 1, byteLen);
    s.pos = startPos + 5 + byteLen;
  }
}

export function writeBytes(s: EncoderState, bytes: Uint8Array): void {
  const len = bytes.byteLength;
  if (len < 0x100) {
    ensureRoom(s, 2 + len);
    s.buf[s.pos++] = 0xc4;
    s.buf[s.pos++] = len;
  } else if (len < 0x10000) {
    ensureRoom(s, 3 + len);
    s.buf[s.pos++] = 0xc5;
    s.buf[s.pos++] = len >>> 8;
    s.buf[s.pos++] = len & 0xff;
  } else {
    ensureRoom(s, 5 + len);
    s.buf[s.pos++] = 0xc6;
    s.view.setUint32(s.pos, len);
    s.pos += 4;
  }
  s.buf.set(bytes, s.pos);
  s.pos += len;
}

export function writeExtHeader(s: EncoderState, type: number, len: number): void {
  if (len === 1) {
    ensureRoom(s, 2 + len);
    s.buf[s.pos++] = 0xd4;
  } else if (len === 2) {
    ensureRoom(s, 2 + len);
    s.buf[s.pos++] = 0xd5;
  } else if (len === 4) {
    ensureRoom(s, 2 + len);
    s.buf[s.pos++] = 0xd6;
  } else if (len === 8) {
    ensureRoom(s, 2 + len);
    s.buf[s.pos++] = 0xd7;
  } else if (len === 16) {
    ensureRoom(s, 2 + len);
    s.buf[s.pos++] = 0xd8;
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
    s.view.setUint32(s.pos, len);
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
    s.view.setUint32(s.pos, sec);
    s.pos += 4;
  } else if (sec >= 0 && sec <= 0x3ffffffff) {
    ensureRoom(s, 10);
    s.buf[s.pos++] = 0xd7;
    s.buf[s.pos++] = 0xff;
    const hi = ((ns << 2) | Math.floor(sec / 0x100000000)) >>> 0;
    s.view.setUint32(s.pos, hi);
    s.view.setUint32(s.pos + 4, sec >>> 0);
    s.pos += 8;
  } else {
    ensureRoom(s, 15);
    s.buf[s.pos++] = 0xc7;
    s.buf[s.pos++] = 12;
    s.buf[s.pos++] = 0xff;
    s.view.setUint32(s.pos, ns);
    s.view.setBigInt64(s.pos + 4, BigInt(sec));
    s.pos += 12;
  }
}

export function writeArrayHeader(s: EncoderState, len: number): void {
  if (len < 0x10) {
    ensureRoom(s, 1);
    s.buf[s.pos++] = 0x90 | len;
  } else if (len < 0x10000) {
    ensureRoom(s, 3);
    s.buf[s.pos++] = 0xdc;
    s.buf[s.pos++] = len >>> 8;
    s.buf[s.pos++] = len & 0xff;
  } else {
    ensureRoom(s, 5);
    s.buf[s.pos++] = 0xdd;
    s.view.setUint32(s.pos, len);
    s.pos += 4;
  }
}

export function writeMapHeader(s: EncoderState, len: number): void {
  if (len < 0x10) {
    ensureRoom(s, 1);
    s.buf[s.pos++] = 0x80 | len;
  } else if (len < 0x10000) {
    ensureRoom(s, 3);
    s.buf[s.pos++] = 0xde;
    s.buf[s.pos++] = len >>> 8;
    s.buf[s.pos++] = len & 0xff;
  } else {
    ensureRoom(s, 5);
    s.buf[s.pos++] = 0xdf;
    s.view.setUint32(s.pos, len);
    s.pos += 4;
  }
}
