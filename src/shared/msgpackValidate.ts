/**
 * Iterative O(N) MessagePack frame pre-validator.
 *
 * Runs before `msgpackr` decodes untrusted wire frames so malformed or adversarial
 * headers cannot trigger upfront multi-hundred-MB `new Array(length)` allocations,
 * deep recursion stack overflows, `structuredClone` cyclic/DAG bombs (`0x69`/`0x70`),
 * `recordDefinition` JIT/state mutation (`0x72`), `bundledStrings` jumps (`0x62`),
 * oversized BigInt extensions (`0x42`), or unvalidated trailing bytes.
 */

const MAX_MSGPACK_DEPTH = 128;
const MAX_EXT_BIGINT_BYTES = 32;

// Disallowed msgpackr extensions: bundledStrings (0x62), structuredClone (0x69/0x70), recordDefinition (0x72)
const BANNED_EXT_TYPES = new Set([0x62, 0x69, 0x70, 0x72]);
// msgpackr extensions whose decoder reads the immediately following MessagePack value in-stream:
// Error (0x65), Set (0x73), RegExp (0x78)
const TRAILING_VALUE_EXT_TYPES = new Set([0x65, 0x73, 0x78]);

function readUint16(buf: Uint8Array, pos: number): number {
  return (buf[pos] << 8) | buf[pos + 1];
}

function readUint32(buf: Uint8Array, pos: number): number {
  return ((buf[pos] << 24) | (buf[pos + 1] << 16) | (buf[pos + 2] << 8) | buf[pos + 3]) >>> 0;
}

function popCompleted(slots: number[]): void {
  while (slots.length > 0 && slots[slots.length - 1] === 0) {
    slots.pop();
  }
}

/**
 * Validate UTF-8 / WTF-8 string bytes over `buf[start..start+len)` with an unrolled 4-byte
 * ASCII fast-path so `msgpackr`'s `readStringJS` cannot over-read past `end` or decode
 * malformed sequences (lone continuations, overlongs, bad continuations, > U+10FFFF).
 * Permits 3-byte WTF-8 surrogates (`0xED 0xA0..0xBF 0x80..0xBF`) emitted by `msgpackr` for
 * JS strings with unpaired UTF-16 code units so encode->decode roundtrips stay intact.
 */
function validateStringBytes(buf: Uint8Array, start: number, len: number): void {
  const end = start + len;
  const end4 = end - 3;
  let i = start;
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
      const ok =
        (b2 & 0xc0) === 0x80 &&
        ((b0 === 0xe0 && b1 >= 0xa0 && b1 <= 0xbf) || (b0 !== 0xe0 && (b1 & 0xc0) === 0x80));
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

function validateSpan(buf: Uint8Array, start: number, end: number, baseDepth: number): void {
  if (start >= end) throw new Error('Empty MessagePack payload');
  const slots: number[] = [1];
  let pos = start;

  while (slots.length > 0) {
    if (pos >= end) throw new Error('Truncated MessagePack payload');

    slots[slots.length - 1]--;

    const byte = buf[pos++];

    if (byte <= 0x7f || byte >= 0xe0 || byte === 0xc0 || byte === 0xc2 || byte === 0xc3) {
      popCompleted(slots);
      continue;
    }
    if (byte === 0xc1) throw new Error('Invalid MessagePack opcode 0xc1');

    // fixmap (0x80..0x8f)
    if (byte >= 0x80 && byte <= 0x8f) {
      const count = byte & 0x0f;
      if (count > 0) {
        if (count * 2 > end - pos) throw new Error('MessagePack map length exceeds frame bytes');
        if (baseDepth + slots.length >= MAX_MSGPACK_DEPTH) {
          throw new Error('MessagePack nesting depth exceeded');
        }
        slots.push(count * 2);
      } else {
        popCompleted(slots);
      }
      continue;
    }

    // fixarray (0x90..0x9f)
    if (byte >= 0x90 && byte <= 0x9f) {
      const count = byte & 0x0f;
      if (count > 0) {
        if (count > end - pos) throw new Error('MessagePack array length exceeds frame bytes');
        if (baseDepth + slots.length >= MAX_MSGPACK_DEPTH) {
          throw new Error('MessagePack nesting depth exceeded');
        }
        slots.push(count);
      } else {
        popCompleted(slots);
      }
      continue;
    }

    // fixstr (0xa0..0xbf)
    if (byte >= 0xa0 && byte <= 0xbf) {
      const len = byte & 0x1f;
      if (len > end - pos) throw new Error('Truncated MessagePack fixstr');
      validateStringBytes(buf, pos, len);
      pos += len;
      popCompleted(slots);
      continue;
    }

    // Fixed-width scalars
    if (byte === 0xcc || byte === 0xd0) {
      if (1 > end - pos) throw new Error('Truncated MessagePack 8-bit integer');
      pos += 1;
      popCompleted(slots);
      continue;
    }
    if (byte === 0xcd || byte === 0xd1) {
      if (2 > end - pos) throw new Error('Truncated MessagePack 16-bit integer');
      pos += 2;
      popCompleted(slots);
      continue;
    }
    if (byte === 0xca || byte === 0xce || byte === 0xd2) {
      if (4 > end - pos) throw new Error('Truncated MessagePack 32-bit number');
      pos += 4;
      popCompleted(slots);
      continue;
    }
    if (byte === 0xcb || byte === 0xcf || byte === 0xd3) {
      if (8 > end - pos) throw new Error('Truncated MessagePack 64-bit number');
      pos += 8;
      popCompleted(slots);
      continue;
    }

    // bin / str (8, 16, 32) — str payloads must be UTF-8 step-aligned; bin is O(1) skip
    if (byte === 0xc4 || byte === 0xd9) {
      if (1 > end - pos) throw new Error('Truncated MessagePack length');
      const len = buf[pos++];
      if (len > end - pos) throw new Error('MessagePack byte/string length exceeds frame bytes');
      if (byte === 0xd9) validateStringBytes(buf, pos, len);
      pos += len;
      popCompleted(slots);
      continue;
    }
    if (byte === 0xc5 || byte === 0xda) {
      if (2 > end - pos) throw new Error('Truncated MessagePack length');
      const len = readUint16(buf, pos);
      pos += 2;
      if (len > end - pos) throw new Error('MessagePack byte/string length exceeds frame bytes');
      if (byte === 0xda) validateStringBytes(buf, pos, len);
      pos += len;
      popCompleted(slots);
      continue;
    }
    if (byte === 0xc6 || byte === 0xdb) {
      if (4 > end - pos) throw new Error('Truncated MessagePack length');
      const len = readUint32(buf, pos);
      pos += 4;
      if (len > end - pos) throw new Error('MessagePack byte/string length exceeds frame bytes');
      if (byte === 0xdb) validateStringBytes(buf, pos, len);
      pos += len;
      popCompleted(slots);
      continue;
    }

    // array16 / array32
    if (byte === 0xdc || byte === 0xdd) {
      const hdr = byte === 0xdc ? 2 : 4;
      if (hdr > end - pos) throw new Error('Truncated MessagePack array header');
      const count = hdr === 2 ? readUint16(buf, pos) : readUint32(buf, pos);
      pos += hdr;
      if (count > 0) {
        if (count > end - pos) throw new Error('MessagePack array length exceeds frame bytes');
        if (baseDepth + slots.length >= MAX_MSGPACK_DEPTH) {
          throw new Error('MessagePack nesting depth exceeded');
        }
        slots.push(count);
      } else {
        popCompleted(slots);
      }
      continue;
    }

    // map16 / map32
    if (byte === 0xde || byte === 0xdf) {
      const hdr = byte === 0xde ? 2 : 4;
      if (hdr > end - pos) throw new Error('Truncated MessagePack map header');
      const count = hdr === 2 ? readUint16(buf, pos) : readUint32(buf, pos);
      pos += hdr;
      if (count > 0) {
        if (count * 2 > end - pos) throw new Error('MessagePack map length exceeds frame bytes');
        if (baseDepth + slots.length >= MAX_MSGPACK_DEPTH) {
          throw new Error('MessagePack nesting depth exceeded');
        }
        slots.push(count * 2);
      } else {
        popCompleted(slots);
      }
      continue;
    }

    // fixext 1/2/4/8/16 (0xd4..0xd8) and ext 8/16/32 (0xc7..0xc9)
    let extLen: number;
    if (byte >= 0xd4 && byte <= 0xd8) {
      extLen = 1 << (byte - 0xd4);
    } else if (byte === 0xc7) {
      if (1 > end - pos) throw new Error('Truncated MessagePack ext8 header');
      extLen = buf[pos++];
    } else if (byte === 0xc8) {
      if (2 > end - pos) throw new Error('Truncated MessagePack ext16 header');
      extLen = readUint16(buf, pos);
      pos += 2;
    } else if (byte === 0xc9) {
      if (4 > end - pos) throw new Error('Truncated MessagePack ext32 header');
      extLen = readUint32(buf, pos);
      pos += 4;
    } else {
      throw new Error(`Unsupported MessagePack opcode 0x${byte.toString(16)}`);
    }

    if (1 + extLen > end - pos) throw new Error('Truncated MessagePack ext payload');
    const extType = buf[pos++];
    if (BANNED_EXT_TYPES.has(extType)) {
      throw new Error(`Disallowed MessagePack extension 0x${extType.toString(16)}`);
    }
    if (extType === 0x42 && (extLen === 0 || extLen > MAX_EXT_BIGINT_BYTES)) {
      throw new Error('MessagePack BigInt extension has invalid byte size');
    }
    pos += extLen;
    if (TRAILING_VALUE_EXT_TYPES.has(extType)) {
      if (baseDepth + slots.length >= MAX_MSGPACK_DEPTH) {
        throw new Error('MessagePack nesting depth exceeded');
      }
      slots.push(1);
      continue;
    }
    popCompleted(slots);
  }

  if (pos !== end) {
    throw new Error('Trailing bytes after MessagePack payload');
  }
}

/** Validate a MessagePack wire buffer before handing it to `msgpackr`. */
export function validateMessagePackFrame(buffer: Uint8Array): void {
  validateSpan(buffer, 0, buffer.byteLength, 0);
}
