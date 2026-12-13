/**
 * High-speed, zero-dependency, runtime-neutral MessagePack encoder.
 *
 * Uses a bounded reusable output slab (`64 KiB` initial, reset when `> 512 KiB`),
 * optional 4-byte reserved frame header, direct `ArrayBufferView`/`ArrayBuffer` -> `bin`
 * writing, re-entrancy isolation, and `MAX_ENCODE_DEPTH = 256` cycle protection.
 */

import { writeI64Be, writeU32Be, writeU64Be } from './ext';
import {
  DETACH_SMALL_SLICE_LIMIT,
  type EncoderState,
  ensureRoom,
  INITIAL_SLAB_BYTES,
  MAX_RETAINED_SLAB_BYTES,
  makeEncoderState,
  MSGPACK_ENCODE,
  type MsgpackEncodeFn,
  writeArrayHeader,
  writeBytes,
  writeDate,
  writeMapHeader,
  writeNumber,
  writeString,
} from './slab';

const MAX_ENCODE_DEPTH = 256;

let shared: EncoderState | null = null;
let sharedActive = false;

function writeArray(s: EncoderState, arr: readonly unknown[], depth: number): void {
  const len = arr.length;
  writeArrayHeader(s, len);
  const nextDepth = depth + 1;
  for (let i = 0; i < len; i++) {
    writeValue(s, arr[i], nextDepth);
  }
}

function writePlainObject(
  s: EncoderState,
  obj: Record<string, unknown>,
  depth: number,
  extraReqId?: string
): void {
  if (s.pos + 1 > s.buf.byteLength) ensureRoom(s, 1);
  const relHeader = s.pos - s.start;
  s.pos += 1;
  let count = 0;
  const nextDepth = depth + 1;
  for (const key in obj) {
    if (!Object.hasOwn(obj, key)) continue;
    if (extraReqId !== undefined && key === 'reqId') continue;
    writeString(s, key);
    writeValue(s, obj[key], nextDepth);
    count++;
  }
  if (extraReqId !== undefined) {
    writeString(s, 'reqId');
    writeString(s, extraReqId);
    count++;
  }
  if (count < 0x10) {
    s.buf[s.start + relHeader] = 0x80 | count;
  } else if (count <= 0xffff) {
    if (s.pos + 2 > s.buf.byteLength) ensureRoom(s, 2);
    const bodyStart = s.start + relHeader + 1;
    s.buf.copyWithin(bodyStart + 2, bodyStart, s.pos);
    s.pos += 2;
    const h = s.start + relHeader;
    s.buf[h] = 0xde;
    s.buf[h + 1] = count >>> 8;
    s.buf[h + 2] = count & 0xff;
  } else {
    if (s.pos + 4 > s.buf.byteLength) ensureRoom(s, 4);
    const bodyStart = s.start + relHeader + 1;
    s.buf.copyWithin(bodyStart + 4, bodyStart, s.pos);
    s.pos += 4;
    const h = s.start + relHeader;
    s.buf[h] = 0xdf;
    writeU32Be(s.buf, h + 1, count);
  }
}

function writeObject(s: EncoderState, obj: Record<string, unknown>, depth: number): void {
  if (Array.isArray(obj)) {
    writeArray(s, obj as unknown as readonly unknown[], depth);
    return;
  }
  if (obj.constructor === Object) {
    writePlainObject(s, obj, depth);
    return;
  }
  if (ArrayBuffer.isView(obj)) {
    writeBytes(
      s,
      obj instanceof Uint8Array ? obj : new Uint8Array(obj.buffer, obj.byteOffset, obj.byteLength)
    );
    return;
  }
  if (obj instanceof Date) {
    writeDate(s, obj);
    return;
  }
  if (obj instanceof ArrayBuffer) {
    writeBytes(s, new Uint8Array(obj));
    return;
  }
  if (obj instanceof Map) {
    writeMapHeader(s, obj.size);
    const nextDepth = depth + 1;
    for (const [k, v] of obj) {
      writeValue(s, k, nextDepth);
      writeValue(s, v, nextDepth);
    }
    return;
  }
  if (obj instanceof Set) {
    writeArrayHeader(s, obj.size);
    const nextDepth = depth + 1;
    for (const item of obj) writeValue(s, item, nextDepth);
    return;
  }
  if (obj instanceof Error) {
    if (s.pos + 1 > s.buf.byteLength) ensureRoom(s, 1);
    s.buf[s.pos++] = 0x93;
    const nextDepth = depth + 1;
    writeValue(s, obj.name, nextDepth);
    writeValue(s, obj.message, nextDepth);
    writeValue(s, obj.cause, nextDepth);
    return;
  }
  if (obj instanceof RegExp) {
    if (s.pos + 1 > s.buf.byteLength) ensureRoom(s, 1);
    s.buf[s.pos++] = 0x92;
    writeString(s, obj.source);
    writeString(s, obj.flags);
    return;
  }
  const directEncode = (obj as { [MSGPACK_ENCODE]?: MsgpackEncodeFn })[MSGPACK_ENCODE];
  if (typeof directEncode === 'function') {
    directEncode.call(obj, s, writeValue, depth);
    return;
  }
  const toJson = obj.toJSON;
  if (typeof toJson === 'function') {
    const json = toJson.call(obj);
    if (json !== obj) {
      writeValue(s, json, depth + 1);
      return;
    }
  }
  writePlainObject(s, obj, depth);
}

function writeValue(s: EncoderState, value: unknown, depth: number): void {
  if (depth > MAX_ENCODE_DEPTH) {
    throw new RangeError('Maximum call stack size exceeded');
  }
  const t = typeof value;
  if (t === 'string') {
    writeString(s, value as string);
    return;
  }
  if (t === 'number') {
    writeNumber(s, value as number);
    return;
  }
  if (t === 'boolean') {
    if (s.pos + 1 > s.buf.byteLength) ensureRoom(s, 1);
    s.buf[s.pos++] = value ? 0xc3 : 0xc2;
    return;
  }
  if (value === null) {
    if (s.pos + 1 > s.buf.byteLength) ensureRoom(s, 1);
    s.buf[s.pos++] = 0xc0;
    return;
  }
  if (t === 'undefined' || t === 'function') {
    if (s.pos + 3 > s.buf.byteLength) ensureRoom(s, 3);
    s.buf[s.pos++] = 0xd4;
    s.buf[s.pos++] = 0x00;
    s.buf[s.pos++] = 0x00;
    return;
  }
  if (t === 'bigint') {
    if (s.strictClient) {
      throw new TypeError('Cannot serialize BigInt values in TCP protocol commands');
    }
    const bi = value as bigint;
    if (bi >= -0x8000000000000000n && bi <= 0x7fffffffffffffffn) {
      if (s.pos + 9 > s.buf.byteLength) ensureRoom(s, 9);
      s.buf[s.pos++] = 0xd3;
      writeI64Be(s.buf, s.pos, bi);
      s.pos += 8;
    } else if (bi >= 0n && bi <= 0xffffffffffffffffn) {
      if (s.pos + 9 > s.buf.byteLength) ensureRoom(s, 9);
      s.buf[s.pos++] = 0xcf;
      writeU64Be(s.buf, s.pos, bi);
      s.pos += 8;
    } else {
      throw new RangeError(`${bi} was too large to fit in MessagePack 64-bit integer format`);
    }
    return;
  }
  if (t === 'object') {
    writeObject(s, value as Record<string, unknown>, depth);
    return;
  }
  if (s.strictClient && t === 'symbol') {
    throw new TypeError('Cannot serialize Symbol values in TCP protocol commands');
  }
  throw new TypeError(`Unsupported MessagePack value type: ${t}`);
}

function runEncode(
  value: unknown,
  frameHeader: boolean,
  strictClient = false,
  maxPayloadBytes = 0,
  extraReqId?: string
): Uint8Array {
  const useShared = !sharedActive;
  let state: EncoderState;
  if (useShared) {
    sharedActive = true;
    if (!shared || shared.buf.byteLength - shared.pos < 2048) {
      shared = makeEncoderState(INITIAL_SLAB_BYTES);
    } else {
      shared.pos = (shared.pos + 7) & 0x7ffffff8;
    }
    state = shared;
  } else {
    state = makeEncoderState(INITIAL_SLAB_BYTES);
  }

  state.start = state.pos;
  state.strictClient = strictClient;
  state.limit = maxPayloadBytes > 0 ? (frameHeader ? maxPayloadBytes + 4 : maxPayloadBytes) : 0;
  if (frameHeader) {
    ensureRoom(state, 4);
    state.pos += 4;
  }

  try {
    if (extraReqId !== undefined && value !== null && typeof value === 'object') {
      writePlainObject(state, value as Record<string, unknown>, 0, extraReqId);
    } else {
      writeValue(state, value, 0);
    }
    const out = state.buf.subarray(state.start, state.pos);
    if (frameHeader) {
      const payloadLen = out.byteLength - 4;
      if (maxPayloadBytes > 0 && payloadLen > maxPayloadBytes) {
        throw new RangeError(`Frame size ${payloadLen} bytes exceeds maximum ${maxPayloadBytes}`);
      }
      out[0] = (payloadLen >>> 24) & 0xff;
      out[1] = (payloadLen >>> 16) & 0xff;
      out[2] = (payloadLen >>> 8) & 0xff;
      out[3] = payloadLen & 0xff;
    }
    if (useShared && state.buf.byteLength > MAX_RETAINED_SLAB_BYTES) {
      shared = null;
      return out.byteLength <= DETACH_SMALL_SLICE_LIMIT
        ? Uint8Array.prototype.slice.call(out)
        : out;
    }
    return out;
  } catch (error) {
    if (useShared) shared = null;
    throw error;
  } finally {
    state.strictClient = false;
    state.limit = 0;
    if (useShared) sharedActive = false;
  }
}

/** Encode a JavaScript value as standard MessagePack. */
export function encodeNativeMessagePack(value: unknown): Uint8Array {
  return runEncode(value, false);
}

/** Encode directly into a 4-byte big-endian length-prefixed wire frame with zero extra copy. */
export function encodeFramedNativeMessagePack(value: unknown): Uint8Array {
  return runEncode(value, true);
}

/** Single-pass client TCP frame encode enforcing BigInt/Symbol rejection and `maxPayloadBytes`. */
export function encodeFramedClientNativeMessagePack(
  value: unknown,
  maxPayloadBytes: number,
  extraReqId?: string
): Uint8Array {
  return runEncode(value, true, true, maxPayloadBytes, extraReqId);
}
