/**
 * Strict RFC 3629 UTF-8 validation/decoding, 2-way fixstr key cache, and UTF-8 writing
 * for the zero-dependency TypeScript SDK. Node 20+, Bun, Deno 2+, Workers compatible.
 */

type BufUtf8Write = (s: string, off: number, len: number) => number;
const BUFFER_UTF8_WRITE: BufUtf8Write | undefined =
  typeof Buffer !== 'undefined'
    ? (Buffer.prototype as unknown as { utf8Write?: BufUtf8Write }).utf8Write
    : undefined;
const textEncoder = typeof TextEncoder !== 'undefined' ? new TextEncoder() : null;
const textDecoder = typeof TextDecoder !== 'undefined' ? new TextDecoder('utf-8') : null;
const fromCharCode = String.fromCharCode;

interface KeyEntry {
  readonly len: number;
  readonly bytes: Uint8Array;
  readonly str: string;
}

const KEY_CACHE_SIZE = 4096;
const keyCache: Array<KeyEntry | undefined> = new Array(KEY_CACHE_SIZE);

/** Validate strict RFC 3629 UTF-8 over `buf[start..end)` (rejects lone surrogates). */
export function validateStrictUtf8(buf: Uint8Array, start: number, end: number): void {
  let i = start;
  const end4 = end - 3;
  while (i < end) {
    while (i < end4 && ((buf[i] | buf[i + 1] | buf[i + 2] | buf[i + 3]) & 0x80) === 0) {
      i += 4;
    }
    if (i >= end) break;
    const b0 = buf[i];
    if (b0 < 0x80) {
      i += 1;
      continue;
    }
    if (b0 >= 0xc2 && b0 <= 0xdf) {
      if (i + 1 >= end || (buf[i + 1] & 0xc0) !== 0x80) {
        throw new Error('Invalid UTF-8 sequence in MessagePack string');
      }
      i += 2;
      continue;
    }
    if (b0 >= 0xe0 && b0 <= 0xef) {
      if (i + 2 >= end) throw new Error('Truncated UTF-8 sequence in MessagePack string');
      const b1 = buf[i + 1];
      const b2 = buf[i + 2];
      const ok =
        (b2 & 0xc0) === 0x80 &&
        ((b0 === 0xe0 && b1 >= 0xa0 && b1 <= 0xbf) ||
          (b0 === 0xed && b1 >= 0x80 && b1 <= 0x9f) ||
          (b0 !== 0xe0 && b0 !== 0xed && (b1 & 0xc0) === 0x80));
      if (!ok) throw new Error('Invalid UTF-8 sequence in MessagePack string');
      i += 3;
      continue;
    }
    if (b0 >= 0xf0 && b0 <= 0xf4) {
      if (i + 3 >= end) throw new Error('Truncated UTF-8 sequence in MessagePack string');
      const b1 = buf[i + 1];
      const b2 = buf[i + 2];
      const b3 = buf[i + 3];
      const ok =
        (b2 & 0xc0) === 0x80 &&
        (b3 & 0xc0) === 0x80 &&
        ((b0 === 0xf0 && b1 >= 0x90 && b1 <= 0xbf) ||
          (b0 === 0xf4 && b1 >= 0x80 && b1 <= 0x8f) ||
          (b0 > 0xf0 && b0 < 0xf4 && (b1 & 0xc0) === 0x80));
      if (!ok) throw new Error('Invalid UTF-8 sequence in MessagePack string');
      i += 4;
      continue;
    }
    throw new Error('Invalid UTF-8 sequence in MessagePack string');
  }
}

function decodeShortAscii(buf: Uint8Array, pos: number, len: number): string | null {
  if (len === 0) return '';
  if (len <= 8) {
    const a = buf[pos];
    if (len === 1) return a < 0x80 ? fromCharCode(a) : null;
    const b = buf[pos + 1];
    if (len === 2) return ((a | b) & 0x80) === 0 ? fromCharCode(a, b) : null;
    const c = buf[pos + 2];
    if (len === 3) return ((a | b | c) & 0x80) === 0 ? fromCharCode(a, b, c) : null;
    const d = buf[pos + 3];
    if (len === 4) return ((a | b | c | d) & 0x80) === 0 ? fromCharCode(a, b, c, d) : null;
    const e = buf[pos + 4];
    if (len === 5) return ((a | b | c | d | e) & 0x80) === 0 ? fromCharCode(a, b, c, d, e) : null;
    const f = buf[pos + 5];
    if (len === 6)
      return ((a | b | c | d | e | f) & 0x80) === 0 ? fromCharCode(a, b, c, d, e, f) : null;
    const g = buf[pos + 6];
    if (len === 7)
      return ((a | b | c | d | e | f | g) & 0x80) === 0 ? fromCharCode(a, b, c, d, e, f, g) : null;
    const h = buf[pos + 7];
    return ((a | b | c | d | e | f | g | h) & 0x80) === 0
      ? fromCharCode(a, b, c, d, e, f, g, h)
      : null;
  }
  let acc = 0;
  let i = pos;
  const end = pos + len;
  const end4 = end - 3;
  while (i < end4) {
    acc |= buf[i] | buf[i + 1] | buf[i + 2] | buf[i + 3];
    i += 4;
  }
  while (i < end) acc |= buf[i++];
  if ((acc & 0x80) !== 0) return null;
  if (Buffer.isBuffer(buf)) return buf.toString('latin1', pos, end);
  let out = '';
  for (let j = pos; j < end; j++) out += fromCharCode(buf[j]);
  return out;
}

/** Validate strict RFC 3629 UTF-8 and decode `buf[start..start+len)`. */
export function decodeStrictUtf8(buf: Uint8Array, start: number, len: number): string {
  if (len === 0) return '';
  if (len <= 64) {
    const ascii = decodeShortAscii(buf, start, len);
    if (ascii !== null) return ascii;
  }
  const end = start + len;
  validateStrictUtf8(buf, start, end);
  if (Buffer.isBuffer(buf)) return buf.toString('utf8', start, end);
  if (textDecoder) return textDecoder.decode(buf.subarray(start, end));
  return Buffer.from(buf.buffer, buf.byteOffset + start, len).toString('utf8');
}

/** Decode a fixstr map key (0..31 bytes) via a bounded 2048x2-way validated key cache. */
export function decodeCachedKey(buf: Uint8Array, start: number, len: number): string {
  if (len === 0) return '';
  const h =
    Math.imul(
      len ^
        (buf[start] << 8) ^
        (buf[start + len - 1] << 16) ^
        (buf[start + (len >> 1)] << 24) ^
        (buf[start + (len >> 2)] << 4),
      0x9e3779b1
    ) >>> 0;
  const slot0 = (h ^ (h >>> 16)) & 4094;
  const e0 = keyCache[slot0];
  if (e0 !== undefined && e0.len === len) {
    const c0 = e0.bytes;
    let i = 0;
    for (; i < len; i++) if (buf[start + i] !== c0[i]) break;
    if (i === len) return e0.str;
  }
  const slot1 = slot0 | 1;
  const e1 = keyCache[slot1];
  if (e1 !== undefined && e1.len === len) {
    const c1 = e1.bytes;
    let i = 0;
    for (; i < len; i++) if (buf[start + i] !== c1[i]) break;
    if (i === len) return e1.str;
  }

  const str = decodeStrictUtf8(buf, start, len);
  const copy = new Uint8Array(len);
  for (let i = 0; i < len; i++) copy[i] = buf[start + i];
  const entry: KeyEntry = { len, bytes: copy, str };
  if (e0 === undefined) keyCache[slot0] = entry;
  else if (e1 === undefined) keyCache[slot1] = entry;
  else {
    keyCache[slot1] = e0;
    keyCache[slot0] = entry;
  }
  return str;
}

/** Write UTF-8 bytes of `str` into `target` at `offset`; return byte length written. */
export function writeUtf8(target: Buffer, offset: number, str: string): number {
  const strLen = str.length;
  if (strLen < 64) {
    let i = 0;
    let p = offset;
    for (; i < strLen; i++) {
      const c = str.charCodeAt(i);
      if (c >= 0x80) break;
      target[p++] = c;
    }
    if (i === strLen) return strLen;
    for (; i < strLen; i++) {
      const c1 = str.charCodeAt(i);
      if (c1 < 0x80) {
        target[p++] = c1;
      } else if (c1 < 0x800) {
        target[p++] = (c1 >> 6) | 0xc0;
        target[p++] = (c1 & 0x3f) | 0x80;
      } else if ((c1 & 0xfc00) === 0xd800 && i + 1 < strLen) {
        const c2 = str.charCodeAt(i + 1);
        if ((c2 & 0xfc00) === 0xdc00) {
          const cp = 0x10000 + ((c1 & 0x3ff) << 10) + (c2 & 0x3ff);
          i++;
          target[p++] = (cp >> 18) | 0xf0;
          target[p++] = ((cp >> 12) & 0x3f) | 0x80;
          target[p++] = ((cp >> 6) & 0x3f) | 0x80;
          target[p++] = (cp & 0x3f) | 0x80;
        } else {
          target[p++] = 0xef;
          target[p++] = 0xbf;
          target[p++] = 0xbd;
        }
      } else if ((c1 & 0xf800) === 0xd800) {
        target[p++] = 0xef;
        target[p++] = 0xbf;
        target[p++] = 0xbd;
      } else {
        target[p++] = (c1 >> 12) | 0xe0;
        target[p++] = ((c1 >> 6) & 0x3f) | 0x80;
        target[p++] = (c1 & 0x3f) | 0x80;
      }
    }
    return p - offset;
  }
  if (BUFFER_UTF8_WRITE !== undefined) {
    return BUFFER_UTF8_WRITE.call(target, str, offset, target.byteLength - offset);
  }
  if (textEncoder) return textEncoder.encodeInto(str, target.subarray(offset)).written;
  return target.write(str, offset, 'utf8');
}
