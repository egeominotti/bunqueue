/**
 * Single-pass flat iterative validator for JSON-safe MessagePack `job.data` byte spans.
 *
 * Accepts ONLY the strict pure-JSON MessagePack opcode subset (nil, bool, 8/16/32-bit ints,
 * float32/64, valid UTF-8/WTF-8 strings, arrays, string-keyed maps, and fixext1 `0x00`
 * undefined) within `MAX_FAST_RAW_DATA_BYTES` (`1.4 MB`). Because the maximum JSON expansion
 * across this subset is strictly <= 6x (`\u0000` control escapes), any accepted span is
 * guaranteed to satisfy `JSON.stringify(data).length <= 8.4 MB < 10 MB` without throwing.
 *
 * Any non-fast-path value (`BigInt`, `bin`/`Uint8Array`, `Date`/other ext, non-string map
 * keys, `> 1.4 MB`, or malformed bytes) returns `false` so the caller rewinds and runs the
 * standard single-pass decoder + `validateJobData` for 100% identical behavior and errors.
 */

import { type DecoderState, MAX_MSGPACK_DEPTH } from './decode';
import { validateUtf8Span } from './utf8';

/** Worst-case 6x JSON escape expansion: `1_400_000 * 6 + 2 = 8,400,002 < 10,485,760`. */
export const MAX_FAST_RAW_DATA_BYTES = 1_400_000;

// Non-reentrant static container stacks (`tryScanJsonSafeMsgpack` never invokes user JS).
const STACK_CAP = MAX_MSGPACK_DEPTH + 4;
const stackRem = new Int32Array(STACK_CAP);
const stackIsMap = new Uint8Array(STACK_CAP);

function validateStrTail(
  buf: Uint8Array,
  pos: number,
  strEnd: number,
  strictUtf8: boolean
): boolean {
  try {
    validateUtf8Span(buf, pos, strEnd, strictUtf8);
    return true;
  } catch {
    return false;
  }
}

/**
 * Advance `s.pos` past one complete MessagePack value if it is strictly JSON-safe and
 * finishes at or before `maxEnd`. On `false`, caller MUST restore `s.pos` and fall back.
 */
export function tryScanJsonSafeMsgpack(s: DecoderState, depth: number, maxEnd: number): boolean {
  const buf = s.buf;
  const strictUtf8 = s.strictUtf8;
  let pos = s.pos;

  stackRem[0] = 1;
  stackIsMap[0] = 0;
  let sp = 1;

  while (sp > 0) {
    const top = sp - 1;
    const rem = stackRem[top];
    if (rem === 0) {
      sp = top;
      continue;
    }
    stackRem[top] = rem - 1;

    // Even remaining count on a map frame means a string map key is required next.
    if (stackIsMap[top] === 1 && (rem & 1) === 0) {
      if (pos >= maxEnd) return false;
      const kb = buf[pos++];
      let kLen: number;
      if (kb >= 0xa0 && kb <= 0xbf) {
        kLen = kb & 0x1f;
      } else if (kb === 0xd9) {
        if (pos >= maxEnd) return false;
        kLen = buf[pos++];
      } else if (kb === 0xda) {
        if (2 > maxEnd - pos) return false;
        kLen = (buf[pos] << 8) | buf[pos + 1];
        pos += 2;
      } else if (kb === 0xdb) {
        if (4 > maxEnd - pos) return false;
        kLen = ((buf[pos] << 24) | (buf[pos + 1] << 16) | (buf[pos + 2] << 8) | buf[pos + 3]) >>> 0;
        pos += 4;
      } else {
        return false;
      }
      if (kLen > maxEnd - pos) return false;
      const kEnd = pos + kLen;
      const kEnd4 = kEnd - 3;
      while (
        pos < kEnd4 &&
        ((buf[pos] | buf[pos + 1] | buf[pos + 2] | buf[pos + 3]) & 0x80) === 0
      ) {
        pos += 4;
      }
      while (pos < kEnd && buf[pos] < 0x80) pos++;
      if (pos < kEnd) {
        if (!validateStrTail(buf, pos, kEnd, strictUtf8)) return false;
        pos = kEnd;
      }
      continue;
    }

    if (pos >= maxEnd) return false;
    const byte = buf[pos++];

    if (byte <= 0x7f || byte >= 0xe0) continue;

    if (byte >= 0xa0 && byte <= 0xbf) {
      const len = byte & 0x1f;
      if (len > maxEnd - pos) return false;
      const strEnd = pos + len;
      const end4 = strEnd - 3;
      while (pos < end4 && ((buf[pos] | buf[pos + 1] | buf[pos + 2] | buf[pos + 3]) & 0x80) === 0) {
        pos += 4;
      }
      while (pos < strEnd && buf[pos] < 0x80) pos++;
      if (pos < strEnd) {
        if (!validateStrTail(buf, pos, strEnd, strictUtf8)) return false;
        pos = strEnd;
      }
      continue;
    }

    if (byte >= 0x80 && byte <= 0x8f) {
      const count = byte & 0x0f;
      if (count === 0) continue;
      if (count * 2 > maxEnd - pos || depth + sp - 1 >= MAX_MSGPACK_DEPTH) return false;
      stackRem[sp] = count * 2;
      stackIsMap[sp] = 1;
      sp++;
      continue;
    }

    if (byte >= 0x90 && byte <= 0x9f) {
      const count = byte & 0x0f;
      if (count === 0) continue;
      if (count > maxEnd - pos || depth + sp - 1 >= MAX_MSGPACK_DEPTH) return false;
      stackRem[sp] = count;
      stackIsMap[sp] = 0;
      sp++;
      continue;
    }

    switch (byte) {
      case 0xc0:
      case 0xc2:
      case 0xc3:
        break;
      case 0xcc:
      case 0xd0:
        if (1 > maxEnd - pos) return false;
        pos += 1;
        break;
      case 0xcd:
      case 0xd1:
        if (2 > maxEnd - pos) return false;
        pos += 2;
        break;
      case 0xca:
      case 0xce:
      case 0xd2:
        if (4 > maxEnd - pos) return false;
        pos += 4;
        break;
      case 0xcb:
        if (8 > maxEnd - pos) return false;
        pos += 8;
        break;
      case 0xd4:
        // Only fixext1 type 0x00 (`undefined`); all other extensions rewind to normal decode.
        if (2 > maxEnd - pos || buf[pos] !== 0x00) return false;
        pos += 2;
        break;
      case 0xd9:
      case 0xda:
      case 0xdb: {
        let len: number;
        if (byte === 0xd9) {
          if (pos >= maxEnd) return false;
          len = buf[pos++];
        } else if (byte === 0xda) {
          if (2 > maxEnd - pos) return false;
          len = (buf[pos] << 8) | buf[pos + 1];
          pos += 2;
        } else {
          if (4 > maxEnd - pos) return false;
          len =
            ((buf[pos] << 24) | (buf[pos + 1] << 16) | (buf[pos + 2] << 8) | buf[pos + 3]) >>> 0;
          pos += 4;
        }
        if (len > maxEnd - pos) return false;
        const strEnd = pos + len;
        const end4 = strEnd - 3;
        while (
          pos < end4 &&
          ((buf[pos] | buf[pos + 1] | buf[pos + 2] | buf[pos + 3]) & 0x80) === 0
        ) {
          pos += 4;
        }
        while (pos < strEnd && buf[pos] < 0x80) pos++;
        if (pos < strEnd) {
          if (!validateStrTail(buf, pos, strEnd, strictUtf8)) return false;
          pos = strEnd;
        }
        break;
      }
      case 0xdc:
      case 0xdd: {
        let count: number;
        if (byte === 0xdc) {
          if (2 > maxEnd - pos) return false;
          count = (buf[pos] << 8) | buf[pos + 1];
          pos += 2;
        } else {
          if (4 > maxEnd - pos) return false;
          count =
            ((buf[pos] << 24) | (buf[pos + 1] << 16) | (buf[pos + 2] << 8) | buf[pos + 3]) >>> 0;
          pos += 4;
        }
        if (count === 0) break;
        if (count > maxEnd - pos || depth + sp - 1 >= MAX_MSGPACK_DEPTH) return false;
        stackRem[sp] = count;
        stackIsMap[sp] = 0;
        sp++;
        break;
      }
      case 0xde:
      case 0xdf: {
        let count: number;
        if (byte === 0xde) {
          if (2 > maxEnd - pos) return false;
          count = (buf[pos] << 8) | buf[pos + 1];
          pos += 2;
        } else {
          if (4 > maxEnd - pos) return false;
          count =
            ((buf[pos] << 24) | (buf[pos + 1] << 16) | (buf[pos + 2] << 8) | buf[pos + 3]) >>> 0;
          pos += 4;
        }
        if (count === 0) break;
        if (count * 2 > maxEnd - pos || depth + sp - 1 >= MAX_MSGPACK_DEPTH) return false;
        stackRem[sp] = count * 2;
        stackIsMap[sp] = 1;
        sp++;
        break;
      }
      default:
        return false;
    }
  }

  s.pos = pos;
  return true;
}
