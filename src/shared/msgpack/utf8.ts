/**
 * Fast, runtime-neutral UTF-8 / WTF-8 validation, decoding, encoding, and fixstr key cache.
 * Zero `Bun.*` globals: runs identically on Bun, Node 20+, Deno 2+, and Cloudflare Workers.
 */

const HAS_BUFFER = typeof Buffer !== 'undefined';
const textEncoder = typeof TextEncoder !== 'undefined' ? new TextEncoder() : null;
const textDecoder = typeof TextDecoder !== 'undefined' ? new TextDecoder('utf-8') : null;
const fromCharCode = String.fromCharCode;

interface KeyCacheEntry {
  readonly len: number;
  readonly bytes: Uint8Array;
  readonly str: string;
}

const KEY_CACHE_SIZE = 4096;
const KEY_CACHE_MASK = KEY_CACHE_SIZE - 1;
const keyCache: Array<KeyCacheEntry | undefined> = new Array(KEY_CACHE_SIZE);

/**
 * Validate UTF-8 bytes in `buf[start..end)`.
 * When `strict` is true (RFC 3629), lone surrogates `U+D800..U+DFFF` are rejected.
 * When `strict` is false, 3-byte WTF-8 surrogates (`0xED 0xA0..0xBF 0x80..0xBF`) are allowed.
 */
export function validateUtf8Span(
  buf: Uint8Array,
  start: number,
  end: number,
  strict: boolean
): boolean {
  let i = start;
  const end4 = end - 3;
  let hasSurrogate = false;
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
      if (i + 1 >= end) throw new Error('Truncated UTF-8 sequence in MessagePack string');
      if ((buf[i + 1] & 0xc0) !== 0x80) {
        throw new Error('Invalid UTF-8 sequence in MessagePack string');
      }
      i += 2;
      continue;
    }
    if (b0 >= 0xe0 && b0 <= 0xef) {
      if (i + 2 >= end) throw new Error('Truncated UTF-8 sequence in MessagePack string');
      const b1 = buf[i + 1];
      const b2 = buf[i + 2];
      if ((b2 & 0xc0) !== 0x80) throw new Error('Invalid UTF-8 sequence in MessagePack string');
      if (b0 === 0xe0) {
        if (b1 < 0xa0 || b1 > 0xbf) {
          throw new Error('Invalid UTF-8 sequence in MessagePack string');
        }
      } else if (b0 === 0xed) {
        if ((b1 & 0xc0) !== 0x80) throw new Error('Invalid UTF-8 sequence in MessagePack string');
        if (b1 >= 0xa0) {
          if (strict) throw new Error('Invalid UTF-8 sequence in MessagePack string');
          hasSurrogate = true;
        }
      } else if ((b1 & 0xc0) !== 0x80) {
        throw new Error('Invalid UTF-8 sequence in MessagePack string');
      }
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
  return hasSurrogate;
}

function decodeShortAscii(buf: Uint8Array, pos: number, len: number): string | null {
  if (len === 0) return '';
  if (len === 1) return buf[pos] < 0x80 ? fromCharCode(buf[pos]) : null;
  if (len === 2) {
    const a = buf[pos];
    const b = buf[pos + 1];
    return ((a | b) & 0x80) === 0 ? fromCharCode(a, b) : null;
  }
  if (len <= 8) {
    const a = buf[pos];
    const b = buf[pos + 1];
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
  if (HAS_BUFFER && Buffer.isBuffer(buf)) return buf.toString('latin1', pos, end);
  let out = '';
  for (let j = pos; j < end; j++) out += fromCharCode(buf[j]);
  return out;
}

function decodeValidatedJs(buf: Uint8Array, start: number, end: number): string {
  const units: number[] = [];
  let out = '';
  let i = start;
  while (i < end) {
    const b0 = buf[i++];
    if (b0 < 0x80) {
      units.push(b0);
    } else if (b0 < 0xe0) {
      units.push(((b0 & 0x1f) << 6) | (buf[i++] & 0x3f));
    } else if (b0 < 0xf0) {
      const b1 = buf[i++] & 0x3f;
      const b2 = buf[i++] & 0x3f;
      units.push(((b0 & 0x0f) << 12) | (b1 << 6) | b2);
    } else {
      const b1 = buf[i++] & 0x3f;
      const b2 = buf[i++] & 0x3f;
      const b3 = buf[i++] & 0x3f;
      let cp = ((b0 & 0x07) << 18) | (b1 << 12) | (b2 << 6) | b3;
      cp -= 0x10000;
      units.push(((cp >>> 10) & 0x3ff) | 0xd800);
      units.push((cp & 0x3ff) | 0xdc00);
    }
    if (units.length >= 4096) {
      out += fromCharCode.apply(null, units);
      units.length = 0;
    }
  }
  if (units.length > 0) out += fromCharCode.apply(null, units);
  return out;
}

/** Validate and decode a MessagePack string span `buf[start..start+len)`. */
export function decodeUtf8String(
  buf: Uint8Array,
  start: number,
  len: number,
  strict: boolean
): string {
  if (len === 0) return '';
  if (len <= 64) {
    const ascii = decodeShortAscii(buf, start, len);
    if (ascii !== null) return ascii;
  }
  const end = start + len;
  if (validateUtf8Span(buf, start, end, strict)) return decodeValidatedJs(buf, start, end);
  if (HAS_BUFFER && Buffer.isBuffer(buf)) return buf.toString('utf8', start, end);
  if (textDecoder) return textDecoder.decode(buf.subarray(start, end));
  return decodeValidatedJs(buf, start, end);
}

/** Decode a fixstr map key (length 0..31) through a bounded 4096-slot validated key cache. */
export function decodeCachedFixstrKey(
  buf: Uint8Array,
  start: number,
  len: number,
  strict: boolean
): string {
  if (len === 0) return '';
  const h =
    (Math.imul(len, 0x9e3779b1) ^
      (buf[start] << 16) ^
      (buf[start + len - 1] << 8) ^
      buf[start + (len >> 1)]) >>>
    0;
  const hash = (h ^ (h >>> 12)) & KEY_CACHE_MASK;
  const entry = keyCache[hash];
  if (entry !== undefined && entry.len === len) {
    const cached = entry.bytes;
    let match = true;
    for (let i = 0; i < len; i++) {
      if (buf[start + i] !== cached[i]) {
        match = false;
        break;
      }
    }
    if (match) return entry.str;
  }
  const str = decodeUtf8String(buf, start, len, strict);
  // Only cache strict-valid UTF-8 keys so strict and non-strict callers never poison each other.
  if (strict || !/[\uD800-\uDFFF]/.test(str)) {
    const copy = new Uint8Array(len);
    for (let i = 0; i < len; i++) copy[i] = buf[start + i];
    keyCache[hash] = { len, bytes: copy, str };
  }
  return str;
}

/** Write UTF-8 (or WTF-8 for short strings `< 64` units) into `target` at `offset`; return byte count. */
export function writeUtf8Bytes(target: Uint8Array, offset: number, str: string): number {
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
          target[p++] = (c1 >> 12) | 0xe0;
          target[p++] = ((c1 >> 6) & 0x3f) | 0x80;
          target[p++] = (c1 & 0x3f) | 0x80;
        }
      } else {
        target[p++] = (c1 >> 12) | 0xe0;
        target[p++] = ((c1 >> 6) & 0x3f) | 0x80;
        target[p++] = (c1 & 0x3f) | 0x80;
      }
    }
    return p - offset;
  }
  if (HAS_BUFFER && Buffer.isBuffer(target)) {
    const fastWrite = (
      target as Buffer & { utf8Write?: (s: string, offset: number, length: number) => number }
    ).utf8Write;
    return typeof fastWrite === 'function'
      ? fastWrite.call(target, str, offset, target.byteLength - offset)
      : target.write(str, offset, 'utf8');
  }
  if (textEncoder) return textEncoder.encodeInto(str, target.subarray(offset)).written;
  let p = offset;
  for (let i = 0; i < strLen; i++) {
    const c1 = str.charCodeAt(i);
    if (c1 < 0x80) target[p++] = c1;
    else if (c1 < 0x800) {
      target[p++] = (c1 >> 6) | 0xc0;
      target[p++] = (c1 & 0x3f) | 0x80;
    } else {
      target[p++] = (c1 >> 12) | 0xe0;
      target[p++] = ((c1 >> 6) & 0x3f) | 0x80;
      target[p++] = (c1 & 0x3f) | 0x80;
    }
  }
  return p - offset;
}
