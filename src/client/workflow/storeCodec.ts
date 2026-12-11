/**
 * Zero-dependency MessagePack structuredClone codec shared by the workflow store
 * (SQLite + PostgreSQL) and its signal coordinator.
 *
 * Emits a 3-byte fixext1 header (`0xd4 0x76 0x01`) for native v1 blobs and
 * automatically decodes pre-existing legacy `msgpackr` blobs via `storeCodecLegacy.ts`.
 */

import {
  encodeBigIntExtBytes,
  typedArrayExtCode,
  writeI64Be,
  writeU32Be,
  writeU64Be,
} from '../../shared/msgpack/ext';
import {
  DETACH_SMALL_SLICE_LIMIT,
  type EncoderState,
  ensureRoom,
  INITIAL_SLAB_BYTES,
  MAX_RETAINED_SLAB_BYTES,
  makeEncoderState,
  writeArrayHeader,
  writeBytes,
  writeDate,
  writeExtHeader,
  writeMapHeader,
  writeNumber,
  writeString,
} from '../../shared/msgpack/slab';
import { decodeLegacyWorkflowBlob, decodeWorkflowStream } from './storeCodecLegacy';

const V1_TAG_TYPE = 0x76;
const V1_VERSION = 0x01;
const HEADER_LEN = 3;
const MAX_WF_ENCODE_DEPTH = 256;

interface RefRecord {
  offset: number;
  id: number;
}

interface WfEncodeCtx {
  readonly state: EncoderState;
  readonly refs: Map<object, RefRecord>;
  idsToInsert: RefRecord[] | null;
  nextId: number;
}

let sharedSlab: EncoderState | null = null;
let sharedActive = false;

function writeTag3(s: EncoderState, type: number): void {
  ensureRoom(s, 3);
  s.buf[s.pos++] = 0xd4;
  s.buf[s.pos++] = type;
  s.buf[s.pos++] = 0x00;
}

function writeTypedExt(s: EncoderState, code: number, raw: Uint8Array): void {
  writeExtHeader(s, 0x74, raw.byteLength + 1);
  s.buf[s.pos++] = code;
  s.buf.set(raw, s.pos);
  s.pos += raw.byteLength;
}

function writePlainObject(ctx: WfEncodeCtx, obj: Record<string, unknown>, depth: number): void {
  const s = ctx.state;
  ensureRoom(s, 3);
  const relHeader = s.pos - s.start;
  s.buf[s.pos++] = 0xde;
  s.pos += 2;
  let count = 0;
  const nextDepth = depth + 1;
  for (const key in obj) {
    if (!Object.hasOwn(obj, key)) continue;
    writeString(s, key);
    writeWfValue(ctx, obj[key], nextDepth);
    count++;
  }
  const hdrPos = s.start + relHeader;
  if (count <= 0xffff) {
    s.buf[hdrPos + 1] = count >>> 8;
    s.buf[hdrPos + 2] = count & 0xff;
    return;
  }
  ensureRoom(s, 2);
  const bodyStart = s.start + relHeader + 3;
  s.buf.copyWithin(bodyStart + 2, bodyStart, s.pos);
  s.pos += 2;
  const h = s.start + relHeader;
  s.buf[h] = 0xdf;
  writeU32Be(s.buf, h + 1, count);
  const bodyRelPayload = relHeader - HEADER_LEN + 3;
  for (const rec of ctx.refs.values()) {
    if (rec.offset >= bodyRelPayload) rec.offset += 2;
  }
}

function writeWfObject(ctx: WfEncodeCtx, obj: object, depth: number): void {
  const s = ctx.state;
  const existing = ctx.refs.get(obj);
  if (existing !== undefined) {
    if (existing.id === 0) {
      existing.id = ++ctx.nextId;
      (ctx.idsToInsert ??= []).push(existing);
    }
    ensureRoom(s, 6);
    s.buf[s.pos++] = 0xd6;
    s.buf[s.pos++] = 0x70;
    writeU32Be(s.buf, s.pos, existing.id);
    s.pos += 4;
    return;
  }
  ctx.refs.set(obj, { offset: s.pos - (s.start + HEADER_LEN), id: 0 });

  const nextDepth = depth + 1;
  if (Array.isArray(obj)) {
    const arr = obj as readonly unknown[];
    writeArrayHeader(s, arr.length);
    for (let i = 0; i < arr.length; i++) writeWfValue(ctx, arr[i], nextDepth);
    return;
  }
  if ((obj as { constructor?: unknown }).constructor === Object) {
    return writePlainObject(ctx, obj as Record<string, unknown>, depth);
  }
  if (obj instanceof Date) return writeDate(s, obj);
  if (obj instanceof Map) {
    writeTag3(s, 0x6d);
    writeMapHeader(s, obj.size);
    for (const [k, v] of obj) {
      writeWfValue(ctx, k, nextDepth);
      writeWfValue(ctx, v, nextDepth);
    }
    return;
  }
  if (obj instanceof Set) {
    writeTag3(s, 0x73);
    const items = Array.from(obj);
    writeArrayHeader(s, items.length);
    for (let i = 0; i < items.length; i++) writeWfValue(ctx, items[i], nextDepth);
    return;
  }
  if (obj instanceof RegExp) {
    writeTag3(s, 0x78);
    ensureRoom(s, 1);
    s.buf[s.pos++] = 0x92;
    writeString(s, obj.source);
    writeString(s, obj.flags);
    return;
  }
  if (obj instanceof Error) {
    writeTag3(s, 0x65);
    ensureRoom(s, 1);
    s.buf[s.pos++] = 0x93;
    writeString(s, obj.name);
    writeString(s, obj.message);
    writeWfValue(ctx, obj.cause, nextDepth);
    return;
  }
  if (ArrayBuffer.isView(obj)) {
    if (obj.constructor === Uint8Array || (typeof Buffer !== 'undefined' && Buffer.isBuffer(obj))) {
      return writeBytes(s, obj as Uint8Array);
    }
    const code = typedArrayExtCode(obj);
    const bytes = new Uint8Array(obj.buffer, obj.byteOffset, obj.byteLength);
    return code >= 0 ? writeTypedExt(s, code, bytes) : writeBytes(s, bytes);
  }
  if (obj instanceof ArrayBuffer) return writeTypedExt(s, 16, new Uint8Array(obj));
  const toJson = (obj as { toJSON?: unknown }).toJSON;
  if (typeof toJson === 'function') {
    const json = toJson.call(obj);
    if (json !== obj) return writeWfValue(ctx, json, nextDepth);
  }
  writePlainObject(ctx, obj as Record<string, unknown>, depth);
}

function writeWfValue(ctx: WfEncodeCtx, value: unknown, depth: number): void {
  if (depth > MAX_WF_ENCODE_DEPTH) throw new RangeError('Maximum call stack size exceeded');
  const s = ctx.state;
  const t = typeof value;
  if (t === 'string') return writeString(s, value as string);
  if (t === 'number') return writeNumber(s, value as number);
  if (t === 'boolean') {
    ensureRoom(s, 1);
    s.buf[s.pos++] = value ? 0xc3 : 0xc2;
    return;
  }
  if (value === null) {
    ensureRoom(s, 1);
    s.buf[s.pos++] = 0xc0;
    return;
  }
  if (t === 'undefined' || t === 'function') return writeTag3(s, 0x00);
  if (t === 'bigint') {
    const bi = value as bigint;
    if (bi >= -0x8000000000000000n && bi <= 0x7fffffffffffffffn) {
      ensureRoom(s, 9);
      s.buf[s.pos++] = 0xd3;
      writeI64Be(s.buf, s.pos, bi);
      s.pos += 8;
    } else if (bi >= 0n && bi <= 0xffffffffffffffffn) {
      ensureRoom(s, 9);
      s.buf[s.pos++] = 0xcf;
      writeU64Be(s.buf, s.pos, bi);
      s.pos += 8;
    } else {
      const bytes = encodeBigIntExtBytes(bi);
      writeExtHeader(s, 0x42, bytes.byteLength);
      s.buf.set(bytes, s.pos);
      s.pos += bytes.byteLength;
    }
    return;
  }
  if (t === 'object') return writeWfObject(ctx, value as object, depth);
  throw new TypeError(`Unsupported workflow value type: ${t}`);
}

function spliceRefIds(s: EncoderState, ids: RefRecord[]): Uint8Array {
  ids.sort((a, b) => a.offset - b.offset);
  const extra = ids.length * 6;
  ensureRoom(s, extra);
  const oldPayloadLen = s.pos - (s.start + HEADER_LEN);
  s.pos += extra;
  const slice = s.buf.subarray(s.start, s.pos);
  let shift = extra;
  let lastEnd = HEADER_LEN + oldPayloadLen;
  for (let i = ids.length - 1; i >= 0; i--) {
    const rec = ids[i];
    const insertAt = HEADER_LEN + rec.offset;
    slice.copyWithin(insertAt + shift, insertAt, lastEnd);
    shift -= 6;
    let p = insertAt + shift;
    slice[p++] = 0xd6;
    slice[p++] = 0x69;
    slice[p++] = (rec.id >>> 24) & 0xff;
    slice[p++] = (rec.id >>> 16) & 0xff;
    slice[p++] = (rec.id >>> 8) & 0xff;
    slice[p++] = rec.id & 0xff;
    lastEnd = insertAt;
  }
  return slice;
}

export function pack(data: unknown): Uint8Array {
  const useShared = !sharedActive;
  let state: EncoderState;
  if (useShared) {
    sharedActive = true;
    if (!sharedSlab || sharedSlab.buf.byteLength - sharedSlab.pos < 2048) {
      sharedSlab = makeEncoderState(INITIAL_SLAB_BYTES);
    } else {
      sharedSlab.pos = (sharedSlab.pos + 7) & 0x7ffffff8;
    }
    state = sharedSlab;
  } else {
    state = makeEncoderState(INITIAL_SLAB_BYTES);
  }

  state.start = state.pos;
  ensureRoom(state, HEADER_LEN);
  state.buf[state.pos++] = 0xd4;
  state.buf[state.pos++] = V1_TAG_TYPE;
  state.buf[state.pos++] = V1_VERSION;

  const ctx: WfEncodeCtx = { state, refs: new Map(), idsToInsert: null, nextId: 0 };
  try {
    writeWfValue(ctx, data, 0);
    const out = ctx.idsToInsert
      ? spliceRefIds(state, ctx.idsToInsert)
      : state.buf.subarray(state.start, state.pos);
    if (useShared && state.buf.byteLength > MAX_RETAINED_SLAB_BYTES) {
      sharedSlab = null;
      return out.byteLength <= DETACH_SMALL_SLICE_LIMIT
        ? Uint8Array.prototype.slice.call(out)
        : out;
    }
    return out;
  } catch (error) {
    if (useShared) sharedSlab = null;
    throw error;
  } finally {
    if (useShared) sharedActive = false;
  }
}

export function unpack(buf: Uint8Array | null | undefined): unknown {
  if (!buf) return null;
  if (
    buf.byteLength >= HEADER_LEN &&
    buf[0] === 0xd4 &&
    buf[1] === V1_TAG_TYPE &&
    buf[2] === V1_VERSION
  ) {
    return decodeWorkflowStream(buf, HEADER_LEN, false);
  }
  return decodeLegacyWorkflowBlob(buf);
}
