/**
 * Wire framing for the bunqueue TCP protocol: 4-byte big-endian length
 * prefix + msgpack payload. Runtime-neutral (plain Buffer operations).
 */

import { Unpackr } from 'msgpackr';
import { ConnectionClosedError, SerializationError } from './errors.js';
import { validateMessagePackFrame } from './msgpack-validate.js';

export const PROTOCOL_VERSION = 3;
export const MAX_FRAME_SIZE = 64 * 1024 * 1024; // mirror server-side limit
const MAX_ACCUMULATION = 4 + MAX_FRAME_SIZE;
const SHRINK_THRESHOLD = 64 * 1024;
const responseUnpackr = new Unpackr({
  useRecords: false,
  copyBuffers: true,
  mapsAsObjects: true,
});

/** Decode a response frame after iterative DoS/UTF-8 validation with copyBuffers. */
export function decodeFrame(payload: Buffer): unknown {
  validateMessagePackFrame(payload);
  return responseUnpackr.unpack(payload);
}

/** Drop undefined-valued keys without prototype pollution or inherited keys. */
export function compact<T extends Record<string, unknown>>(obj: T): T {
  const out = Object.create(null) as Record<string, unknown>;
  for (const key of Object.keys(obj)) {
    const value = obj[key];
    if (value !== undefined) out[key] = value;
  }
  return out as T;
}

/** Recursively drop undefined-valued plain-object properties without mutating inputs. */
export function compactDeep<T extends Record<string, unknown>>(
  obj: T,
  seen: WeakSet<object> = new WeakSet()
): T {
  if (seen.has(obj)) return obj;
  seen.add(obj);
  const out = Object.create(null) as Record<string, unknown>;
  for (const key of Object.keys(obj)) {
    const value = obj[key];
    if (value === undefined) continue;
    if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
      const proto = Object.getPrototypeOf(value);
      if (proto === Object.prototype || proto === null) {
        out[key] = compactDeep(value as Record<string, unknown>, seen);
        continue;
      }
    }
    out[key] = value;
  }
  seen.delete(obj);
  return out as T;
}

/** Frame a msgpack payload with the 4-byte big-endian length prefix. */
export function frame(payload: Uint8Array): Buffer {
  if (payload.length === 0) {
    throw new SerializationError('frame payload must be non-empty');
  }
  if (payload.length > MAX_FRAME_SIZE) {
    throw new SerializationError(`frame size ${payload.length} exceeds maximum ${MAX_FRAME_SIZE}`);
  }
  const framed = Buffer.allocUnsafe(4 + payload.length);
  framed.writeUInt32BE(payload.length, 0);
  framed.set(payload, 4);
  return framed;
}

/** Validate and stamp the 4-byte big-endian length header onto a pre-reserved frame buffer. */
export function stampFrameHeader(framed: Buffer): Buffer {
  const payloadLen = framed.length - 4;
  if (payloadLen <= 0) {
    throw new SerializationError('frame payload must be non-empty');
  }
  if (payloadLen > MAX_FRAME_SIZE) {
    throw new SerializationError(`frame size ${payloadLen} exceeds maximum ${MAX_FRAME_SIZE}`);
  }
  framed[0] = (payloadLen >>> 24) & 0xff;
  framed[1] = (payloadLen >>> 16) & 0xff;
  framed[2] = (payloadLen >>> 8) & 0xff;
  framed[3] = payloadLen & 0xff;
  return framed;
}

function validateFrameLength(length: number): void {
  if (length === 0) {
    throw new ConnectionClosedError('invalid zero-length frame');
  }
  if (length > MAX_FRAME_SIZE) {
    throw new ConnectionClosedError(`frame size ${length} exceeds maximum`);
  }
}

/**
 * Incremental length-prefixed frame parser with amortized-doubling storage.
 * Copies incomplete tails out of incoming socket slabs and shrinks idle buffers.
 */
export class FrameParser {
  private buf: Buffer = Buffer.alloc(0);
  private start = 0;
  private end = 0;

  addData(data: Buffer): Buffer[] {
    const frames: Buffer[] = [];
    this.forEachFrame(data, (view) => {
      frames.push(Buffer.from(view));
    });
    return frames;
  }

  /**
   * Zero-copy frame iteration for callers that decode synchronously without
   * retaining the slice (e.g. `decodeFrame` with `copyBuffers: true`).
   */
  forEachFrame(data: Buffer, onFrame: (payload: Buffer) => void): void {
    if (data.length === 0) return;
    let offset = 0;

    if (this.end > this.start) {
      offset = this.drainBuffered(data, onFrame);
      if (offset >= data.length) {
        this.maybeShrink();
        return;
      }
    }

    while (data.length - offset >= 4) {
      const length = data.readUInt32BE(offset);
      if (length === 0 || length > MAX_FRAME_SIZE) {
        this.clear();
        validateFrameLength(length);
      }
      if (data.length - offset < 4 + length) break;
      onFrame(data.subarray(offset + 4, offset + 4 + length));
      offset += 4 + length;
    }

    if (offset < data.length) {
      const tailLen = data.length - offset;
      if (tailLen > MAX_ACCUMULATION) {
        this.clear();
        throw new ConnectionClosedError(`frame accumulation ${tailLen} exceeds maximum`);
      }
      this.append(data.subarray(offset));
    } else {
      this.maybeShrink();
    }
  }

  private drainBuffered(data: Buffer, onFrame: (payload: Buffer) => void): number {
    let offset = 0;
    const unread = this.end - this.start;

    if (unread < 4) {
      const headerNeed = 4 - unread;
      if (data.length < headerNeed) {
        this.append(data);
        return data.length;
      }
      this.append(data.subarray(0, headerNeed));
      offset += headerNeed;
    }

    const length = this.buf.readUInt32BE(this.start);
    if (length === 0 || length > MAX_FRAME_SIZE) {
      this.clear();
      validateFrameLength(length);
    }

    const currentUnread = this.end - this.start;
    const need = 4 + length - currentUnread;
    if (data.length - offset < need) {
      const chunk = data.subarray(offset);
      if (currentUnread + chunk.length > MAX_ACCUMULATION) {
        this.clear();
        throw new ConnectionClosedError('frame accumulation exceeds maximum');
      }
      this.append(chunk);
      return data.length;
    }

    if (need > 0) {
      this.append(data.subarray(offset, offset + need));
      offset += need;
    }
    const payload = this.buf.subarray(this.start + 4, this.start + 4 + length);
    this.start = 0;
    this.end = 0;
    onFrame(payload);
    this.maybeShrink();
    return offset;
  }

  private append(chunk: Buffer): void {
    const unread = this.end - this.start;
    const required = unread + chunk.length;
    if (required > MAX_ACCUMULATION) {
      this.clear();
      throw new ConnectionClosedError(`frame accumulation ${required} exceeds maximum`);
    }
    if (this.buf.length - this.end < chunk.length) {
      if (this.start > 0 && this.buf.length >= required) {
        this.buf.copy(this.buf, 0, this.start, this.end);
        this.start = 0;
        this.end = unread;
      } else {
        let cap = this.buf.length === 0 ? 4096 : this.buf.length;
        while (cap < required) cap = Math.min(cap * 2, MAX_ACCUMULATION);
        const next = Buffer.allocUnsafe(cap);
        if (unread > 0) this.buf.copy(next, 0, this.start, this.end);
        this.buf = next;
        this.start = 0;
        this.end = unread;
      }
    }
    chunk.copy(this.buf, this.end);
    this.end += chunk.length;
  }

  private maybeShrink(): void {
    if (this.start === this.end && this.buf.length > SHRINK_THRESHOLD) {
      this.buf = Buffer.alloc(0);
      this.start = 0;
      this.end = 0;
    }
  }

  clear(): void {
    this.buf = Buffer.alloc(0);
    this.start = 0;
    this.end = 0;
  }
}
