/**
 * Iterative O(N) MessagePack frame validator.
 *
 * Rejects adversarial payloads (deep recursion, upfront multi-hundred-MB array
 * allocations, disallowed extensions, oversized BigInt extensions, malformed
 * UTF-8 sequences, and trailing bytes).
 */

const MAX_MSGPACK_DEPTH = 128;
const MAX_EXT_BIGINT_BYTES = 32;

const u16 = (buf: Uint8Array, pos: number): number => (buf[pos] << 8) | buf[pos + 1];
const u32 = (buf: Uint8Array, pos: number): number =>
  ((buf[pos] << 24) | (buf[pos + 1] << 16) | (buf[pos + 2] << 8) | buf[pos + 3]) >>> 0;
const isCont = (b: number): boolean => (b & 0xc0) === 0x80;

function popCompleted(slots: number[]): void {
  while (slots.length > 0 && slots[slots.length - 1] === 0) slots.pop();
}

/** Validate strict RFC 3629 UTF-8 over `buf[start..start+len)`. */
function validateUtf8(buf: Uint8Array, start: number, len: number): void {
  const end = start + len;
  let i = start;
  while (i < end) {
    const b0 = buf[i];
    if (b0 <= 0x7f) {
      i += 1;
      continue;
    }
    if (b0 >= 0xc2 && b0 <= 0xdf) {
      if (i + 1 >= end || !isCont(buf[i + 1])) {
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
        isCont(b2) &&
        ((b0 === 0xe0 && b1 >= 0xa0 && b1 <= 0xbf) ||
          (b0 === 0xed && b1 >= 0x80 && b1 <= 0x9f) ||
          (b0 !== 0xe0 && b0 !== 0xed && isCont(b1)));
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
        isCont(b2) &&
        isCont(b3) &&
        ((b0 === 0xf0 && b1 >= 0x90 && b1 <= 0xbf) ||
          (b0 === 0xf4 && b1 >= 0x80 && b1 <= 0x8f) ||
          (b0 > 0xf0 && b0 < 0xf4 && isCont(b1)));
      if (!ok) throw new Error('Invalid UTF-8 sequence in MessagePack string');
      i += 4;
      continue;
    }
    throw new Error('Invalid UTF-8 sequence in MessagePack string');
  }
}

function pushContainer(
  slots: number[],
  pending: number,
  count: number,
  minBytes: number,
  rem: number,
  kind: string
): number {
  if (count === 0) {
    popCompleted(slots);
    return pending;
  }
  if (pending + minBytes > rem) throw new Error(`MessagePack ${kind} length exceeds frame bytes`);
  if (slots.length >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
  slots.push(minBytes);
  return pending + minBytes;
}

function validateExt(extType: number, extLen: number): void {
  if (extType === 0x00) {
    if (extLen > 1) throw new Error('MessagePack undefined extension has invalid byte size');
    return;
  }
  if (extType === 0xff) {
    if (extLen !== 4 && extLen !== 8 && extLen !== 12) {
      throw new Error('MessagePack timestamp extension has invalid byte size');
    }
    return;
  }
  if (extType === 0x42) {
    if (extLen === 0 || extLen > MAX_EXT_BIGINT_BYTES) {
      throw new Error('MessagePack BigInt extension has invalid byte size');
    }
    return;
  }
  throw new Error(`Disallowed MessagePack extension 0x${extType.toString(16)}`);
}

/** Validate a MessagePack wire buffer. */
export function validateMessagePackFrame(buf: Uint8Array): void {
  const end = buf.byteLength;
  if (end === 0) throw new Error('Empty MessagePack payload');
  const slots: number[] = [1];
  let pending = 1;
  let pos = 0;

  while (slots.length > 0) {
    if (pos >= end) throw new Error('Truncated MessagePack payload');
    slots[slots.length - 1]--;
    pending--;
    const byte = buf[pos++];

    if (byte <= 0x7f || byte >= 0xe0 || byte === 0xc0 || byte === 0xc2 || byte === 0xc3) {
      popCompleted(slots);
      continue;
    }
    if (byte === 0xc1) throw new Error('Invalid MessagePack opcode 0xc1');

    if (byte >= 0x80 && byte <= 0x8f) {
      const count = byte & 0x0f;
      pending = pushContainer(slots, pending, count, count * 2, end - pos, 'map');
      continue;
    }
    if (byte >= 0x90 && byte <= 0x9f) {
      const count = byte & 0x0f;
      pending = pushContainer(slots, pending, count, count, end - pos, 'array');
      continue;
    }
    if (byte >= 0xa0 && byte <= 0xbf) {
      const len = byte & 0x1f;
      if (len > end - pos) throw new Error('Truncated MessagePack fixstr');
      validateUtf8(buf, pos, len);
      pos += len;
      popCompleted(slots);
      continue;
    }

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

    if (
      byte === 0xc4 ||
      byte === 0xc5 ||
      byte === 0xc6 ||
      byte === 0xd9 ||
      byte === 0xda ||
      byte === 0xdb
    ) {
      const hdr = byte === 0xc4 || byte === 0xd9 ? 1 : byte === 0xc5 || byte === 0xda ? 2 : 4;
      if (hdr > end - pos) throw new Error('Truncated MessagePack length');
      const len = hdr === 1 ? buf[pos] : hdr === 2 ? u16(buf, pos) : u32(buf, pos);
      pos += hdr;
      if (len > end - pos) throw new Error('MessagePack byte/string length exceeds frame bytes');
      if (byte >= 0xd9) validateUtf8(buf, pos, len);
      pos += len;
      popCompleted(slots);
      continue;
    }

    if (byte === 0xdc || byte === 0xdd || byte === 0xde || byte === 0xdf) {
      const hdr = byte === 0xdc || byte === 0xde ? 2 : 4;
      if (hdr > end - pos) throw new Error('Truncated MessagePack container header');
      const count = hdr === 2 ? u16(buf, pos) : u32(buf, pos);
      pos += hdr;
      const isMap = byte === 0xde || byte === 0xdf;
      pending = pushContainer(
        slots,
        pending,
        count,
        isMap ? count * 2 : count,
        end - pos,
        isMap ? 'map' : 'array'
      );
      continue;
    }

    let extLen: number;
    if (byte >= 0xd4 && byte <= 0xd8) {
      extLen = 1 << (byte - 0xd4);
    } else if (byte === 0xc7 || byte === 0xc8 || byte === 0xc9) {
      const hdr = byte === 0xc7 ? 1 : byte === 0xc8 ? 2 : 4;
      if (hdr > end - pos) throw new Error('Truncated MessagePack ext header');
      extLen = hdr === 1 ? buf[pos] : hdr === 2 ? u16(buf, pos) : u32(buf, pos);
      pos += hdr;
    } else {
      throw new Error(`Unsupported MessagePack opcode 0x${byte.toString(16)}`);
    }

    if (1 + extLen > end - pos) throw new Error('Truncated MessagePack ext payload');
    const extType = buf[pos++];
    validateExt(extType, extLen);
    pos += extLen;
    popCompleted(slots);
  }

  if (pos !== end) throw new Error('Trailing bytes after MessagePack payload');
}
