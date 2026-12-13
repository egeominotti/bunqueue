/**
 * Zero-dependency, runtime-neutral MessagePack encoder for bunqueue-client.
 * Preserves Node 20+, Bun, Deno 2+, and Cloudflare Workers (`nodejs_compat`).
 */

import {
  DETACH_SLICE_LIMIT,
  ensure,
  INITIAL_SLAB,
  MAX_RETAINED_SLAB,
  makeSlab,
  type Slab,
  writeBin,
  writeDate,
  writeNum,
  writeStr,
  writeU32Be,
} from './msgpack-slab.js';

const MAX_ENCODE_DEPTH = 256;

let shared: Slab | null = null;
let sharedActive = false;

export function resetEncoderSlab(): void {
  shared = null;
}

export function writeContainerHeader(
  s: Slab,
  len: number,
  fix: number,
  c16: number,
  c32: number
): void {
  if (len < 0x10) {
    if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
    s.buf[s.pos++] = fix | len;
  } else if (len < 0x10000) {
    if (s.pos + 3 > s.buf.byteLength) ensure(s, 3);
    s.buf[s.pos++] = c16;
    s.buf[s.pos++] = len >>> 8;
    s.buf[s.pos++] = len & 0xff;
  } else {
    if (s.pos + 5 > s.buf.byteLength) ensure(s, 5);
    s.buf[s.pos++] = c32;
    writeU32Be(s.buf, s.pos, len);
    s.pos += 4;
  }
}

/** Backpatch a 1-byte reserved map header at `s.start + relHdr` once entry count is known. */
export function patchMapHeader(s: Slab, relHdr: number, count: number): void {
  if (count < 0x10) {
    s.buf[s.start + relHdr] = 0x80 | count;
  } else if (count <= 0xffff) {
    if (s.pos + 2 > s.buf.byteLength) ensure(s, 2);
    const body = s.start + relHdr + 1;
    s.buf.copyWithin(body + 2, body, s.pos);
    s.pos += 2;
    const h = s.start + relHdr;
    s.buf[h] = 0xde;
    s.buf[h + 1] = count >>> 8;
    s.buf[h + 2] = count & 0xff;
  } else {
    if (s.pos + 4 > s.buf.byteLength) ensure(s, 4);
    const body = s.start + relHdr + 1;
    s.buf.copyWithin(body + 4, body, s.pos);
    s.pos += 4;
    const h2 = s.start + relHdr;
    s.buf[h2] = 0xdf;
    writeU32Be(s.buf, h2 + 1, count);
  }
}

function writeVal(s: Slab, value: unknown, depth: number): void {
  if (depth > MAX_ENCODE_DEPTH) throw new RangeError('Maximum call stack size exceeded');
  const t = typeof value;
  if (t === 'string') return writeStr(s, value as string);
  if (t === 'number') return writeNum(s, value as number);
  if (t === 'boolean') {
    if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
    s.buf[s.pos++] = value ? 0xc3 : 0xc2;
    return;
  }
  if (value === null) {
    if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
    s.buf[s.pos++] = 0xc0;
    return;
  }
  if (t === 'undefined') {
    if (s.pos + 3 > s.buf.byteLength) ensure(s, 3);
    s.buf[s.pos++] = 0xd4;
    s.buf[s.pos++] = 0x00;
    s.buf[s.pos++] = 0x00;
    return;
  }
  if (t !== 'object') throw new TypeError(`Unsupported MessagePack value type: ${t}`);

  const obj = value as Record<string, unknown>;
  if (Array.isArray(obj)) {
    writeContainerHeader(s, obj.length, 0x90, 0xdc, 0xdd);
    for (let i = 0; i < obj.length; i++) writeVal(s, obj[i], depth + 1);
    return;
  }
  if (ArrayBuffer.isView(obj)) {
    return writeBin(
      s,
      obj instanceof Uint8Array ? obj : new Uint8Array(obj.buffer, obj.byteOffset, obj.byteLength)
    );
  }
  if (obj instanceof Date) return writeDate(s, obj);
  if (obj instanceof ArrayBuffer) return writeBin(s, new Uint8Array(obj));
  if (obj instanceof Map) {
    writeContainerHeader(s, obj.size, 0x80, 0xde, 0xdf);
    for (const [k, v] of obj) {
      writeVal(s, k, depth + 1);
      writeVal(s, v, depth + 1);
    }
    return;
  }

  if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
  const relHdr = s.pos - s.start;
  s.pos += 1;
  let count = 0;
  for (const key in obj) {
    if (!Object.hasOwn(obj, key)) continue;
    writeStr(s, key);
    writeVal(s, obj[key], depth + 1);
    count++;
  }
  patchMapHeader(s, relHdr, count);
}

/** Run a direct slab writer with re-entrancy isolation and bounded slab retention. */
export function runWithReservedSlab(writeFn: (s: Slab) => void, reserveHeader: boolean): Buffer {
  const useShared = !sharedActive;
  let s: Slab;
  if (useShared) {
    sharedActive = true;
    if (!shared || shared.buf.byteLength - shared.pos < 2048) shared = makeSlab(INITIAL_SLAB);
    else shared.pos = (shared.pos + 7) & 0x7ffffff8;
    s = shared;
  } else {
    s = makeSlab(INITIAL_SLAB);
  }
  s.start = s.pos;
  if (reserveHeader) {
    ensure(s, 4);
    s.pos += 4;
  }
  try {
    writeFn(s);
    const out = s.buf.subarray(s.start, s.pos);
    if (useShared && s.buf.byteLength > MAX_RETAINED_SLAB) {
      shared = null;
      return out.byteLength <= DETACH_SLICE_LIMIT ? Buffer.from(out) : out;
    }
    return out;
  } catch (error) {
    if (useShared) shared = null;
    throw error;
  } finally {
    if (useShared) sharedActive = false;
  }
}

/** Encode a value into an unframed MessagePack Buffer. */
export function encodeMessagePack(value: unknown): Buffer {
  return runWithReservedSlab((s) => writeVal(s, value, 0), false);
}

/** Encode a value with 4 reserved leading bytes for `stampFrameHeader`. */
export function encodeWithReservedHeader(value: unknown): Buffer {
  return runWithReservedSlab((s) => writeVal(s, value, 0), true);
}
