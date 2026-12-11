/**
 * Workflow structuredClone decoder supporting both native v1 blobs (`0xd4 0x76 0x01`)
 * and legacy `msgpackr` (`{ structuredClone: true }`) blobs with `0x72` record tables,
 * `0x40..0x7f` record instances, and `0x69`/`0x70` shared/cyclic object references.
 */

import {
  constructErrorFromTuple,
  decodeBigIntExt,
  decodeTimestampExt,
  decodeTypedArrayExt,
} from '../../shared/msgpack/ext';
import { decodeCachedFixstrKey, decodeUtf8String } from '../../shared/msgpack/utf8';
import { resolveRefTarget, setSafeOwn, type WfDecoderState } from './storeCodecRefs';

const MAX_WF_DEPTH = 256;

const req = (s: WfDecoderState, n: number): void => {
  if (n > s.end - s.pos) throw new Error('Truncated workflow MessagePack payload');
};
const u8 = (s: WfDecoderState): number => (req(s, 1), s.buf[s.pos++]);
const u16 = (s: WfDecoderState): number => {
  req(s, 2);
  const v = s.view.getUint16(s.pos);
  s.pos += 2;
  return v;
};
const u32 = (s: WfDecoderState): number => {
  req(s, 4);
  const v = s.view.getUint32(s.pos);
  s.pos += 4;
  return v;
};

function readKey(s: WfDecoderState, depth: number): string {
  if (s.pos >= s.end) throw new Error('Truncated workflow MessagePack payload');
  const b = s.buf[s.pos];
  if (b >= 0xa0 && b <= 0xbf) {
    const len = b & 0x1f;
    s.pos++;
    if (len > s.end - s.pos) throw new Error('Truncated workflow MessagePack fixstr');
    const key = decodeCachedFixstrKey(s.buf, s.pos, len, false);
    s.pos += len;
    return key;
  }
  return String(readVal(s, depth));
}

function readRecordFields(s: WfDecoderState, keys: readonly string[], depth: number): object {
  if (depth >= MAX_WF_DEPTH) throw new Error('Workflow MessagePack nesting depth exceeded');
  const obj: Record<string, unknown> = {};
  const nextDepth = depth + 1;
  for (let i = 0; i < keys.length; i++) setSafeOwn(obj, keys[i], readVal(s, nextDepth));
  return obj;
}

function readMapEntries(s: WfDecoderState, count: number, depth: number): Map<unknown, unknown> {
  if (count * 2 > s.end - s.pos) throw new Error('Workflow MessagePack map exceeds frame');
  if (depth >= MAX_WF_DEPTH) throw new Error('Workflow MessagePack nesting depth exceeded');
  const map = new Map<unknown, unknown>();
  const nextDepth = depth + 1;
  for (let i = 0; i < count; i++) map.set(readVal(s, nextDepth), readVal(s, nextDepth));
  return map;
}

function readMapAsObject(s: WfDecoderState, count: number, depth: number): Record<string, unknown> {
  if (count * 2 > s.end - s.pos) throw new Error('Workflow MessagePack map exceeds frame');
  if (depth >= MAX_WF_DEPTH) throw new Error('Workflow MessagePack nesting depth exceeded');
  const obj: Record<string, unknown> = {};
  const nextDepth = depth + 1;
  for (let i = 0; i < count; i++) setSafeOwn(obj, readKey(s, nextDepth), readVal(s, nextDepth));
  return obj;
}

function readArray(s: WfDecoderState, count: number, depth: number): unknown[] {
  if (count > s.end - s.pos) throw new Error('Workflow MessagePack array exceeds frame');
  if (depth >= MAX_WF_DEPTH) throw new Error('Workflow MessagePack nesting depth exceeded');
  const arr = new Array<unknown>(count);
  const nextDepth = depth + 1;
  for (let i = 0; i < count; i++) arr[i] = readVal(s, nextDepth);
  return arr;
}

function readMapPayload(s: WfDecoderState, depth: number): Map<unknown, unknown> {
  if (s.pos >= s.end) throw new Error('Truncated workflow MessagePack Map payload');
  const b = s.buf[s.pos++];
  const count = b >= 0x80 && b <= 0x8f ? b & 0x0f : b === 0xde ? u16(s) : b === 0xdf ? u32(s) : -1;
  if (count < 0) throw new Error(`Invalid workflow MessagePack Map header 0x${b.toString(16)}`);
  return readMapEntries(s, count, depth);
}

function readExt(s: WfDecoderState, extLen: number, depth: number): unknown {
  if (1 + extLen > s.end - s.pos) throw new Error('Truncated workflow MessagePack ext');
  const extType = s.buf[s.pos++];
  const dataPos = s.pos;
  s.pos += extLen;

  switch (extType) {
    case 0x00:
      return undefined;
    case 0xff:
      return decodeTimestampExt(s.view, dataPos, extLen, false);
    case 0x42:
      return decodeBigIntExt(s.buf, dataPos, extLen);
    case 0x65:
      if (depth >= MAX_WF_DEPTH) throw new Error('Workflow MessagePack nesting depth exceeded');
      return constructErrorFromTuple(readVal(s, depth + 1));
    case 0x73: {
      if (depth >= MAX_WF_DEPTH) throw new Error('Workflow MessagePack nesting depth exceeded');
      const items = readVal(s, depth + 1);
      return new Set(Array.isArray(items) ? items : []);
    }
    case 0x78: {
      if (depth >= MAX_WF_DEPTH) throw new Error('Workflow MessagePack nesting depth exceeded');
      const pair = readVal(s, depth + 1);
      if (!Array.isArray(pair)) throw new Error('Invalid RegExp extension');
      return new RegExp(String(pair[0]), pair[1] !== undefined ? String(pair[1]) : undefined);
    }
    case 0x6d:
      return readMapPayload(s, depth);
    case 0x74:
      return decodeTypedArrayExt(s.buf, dataPos, extLen);
    case 0x69:
      if (extLen !== 4) throw new Error('Invalid workflow reference ID extension');
      if (depth >= MAX_WF_DEPTH) throw new Error('Workflow MessagePack nesting depth exceeded');
      return resolveRefTarget(s, s.view.getUint32(dataPos), () => readVal(s, depth + 1));
    case 0x70: {
      if (extLen !== 4) throw new Error('Invalid workflow pointer extension');
      const id = s.view.getUint32(dataPos);
      const entry = s.refs?.get(id);
      if (!entry) throw new Error(`Unknown workflow reference pointer ${id}`);
      entry.used = true;
      return entry.target;
    }
    case 0x72: {
      if (!s.legacy || !s.structures) throw new Error('Unexpected record definition in v1 blob');
      if (extLen < 1) throw new Error('Invalid workflow record definition');
      if (depth >= MAX_WF_DEPTH) throw new Error('Workflow MessagePack nesting depth exceeded');
      const firstId = s.buf[dataPos] & 0x3f;
      const hasHigh = extLen >= 2;
      const highByte = hasHigh ? s.buf[dataPos + 1] : -1;
      const id = hasHigh
        ? firstId < 32
          ? -((highByte << 5) + firstId)
          : (highByte << 5) + firstId
        : firstId;
      const rawKeys = readVal(s, depth + 1);
      const keys = Array.isArray(rawKeys) ? rawKeys.map((k) => String(k)) : [];
      s.structures.set(id, { keys, highByte });
      return readRecordFields(s, keys, depth);
    }
    default:
      throw new Error(`Unsupported workflow MessagePack extension 0x${extType.toString(16)}`);
  }
}

function readLegacyRecordRef(s: WfDecoderState, byte: number, depth: number): unknown {
  const firstId = byte & 0x3f;
  const def = s.structures?.get(firstId);
  if (!def) return byte;
  if (def.highByte === 0) {
    if (s.pos >= s.end) throw new Error('Truncated 2-byte workflow record reference');
    const hb = s.buf[s.pos++];
    if (hb === 0) return readRecordFields(s, def.keys, depth);
    const fullId = firstId < 32 ? -(firstId + (hb << 5)) : firstId + (hb << 5);
    const resolved = s.structures?.get(fullId);
    if (!resolved) throw new Error(`Record id is not defined for ${fullId}`);
    return readRecordFields(s, resolved.keys, depth);
  }
  return readRecordFields(s, def.keys, depth);
}

function readFixedNum(s: WfDecoderState, byte: number): number | bigint {
  if (byte === 0xcc) return u8(s);
  if (byte === 0xd0) return (req(s, 1), s.view.getInt8(s.pos++));
  if (byte === 0xcd) return u16(s);
  if (byte === 0xd1) {
    req(s, 2);
    const v = s.view.getInt16(s.pos);
    return ((s.pos += 2), v);
  }
  if (byte === 0xce) return u32(s);
  if (byte === 0xd2 || byte === 0xca) {
    req(s, 4);
    const v = byte === 0xd2 ? s.view.getInt32(s.pos) : s.view.getFloat32(s.pos);
    return ((s.pos += 4), v);
  }
  req(s, 8);
  const v =
    byte === 0xcb
      ? s.view.getFloat64(s.pos)
      : byte === 0xcf
        ? s.view.getBigUint64(s.pos)
        : s.view.getBigInt64(s.pos);
  return ((s.pos += 8), v);
}

function readVal(s: WfDecoderState, depth: number): unknown {
  if (s.pos >= s.end) throw new Error('Truncated workflow MessagePack payload');
  const byte = s.buf[s.pos++];

  if (byte <= 0x7f) {
    return s.legacy && byte >= 0x40 ? readLegacyRecordRef(s, byte, depth) : byte;
  }
  if (byte >= 0xe0) return byte - 0x100;
  if (byte >= 0xa0 && byte <= 0xbf) {
    const len = byte & 0x1f;
    if (len > s.end - s.pos) throw new Error('Truncated workflow MessagePack fixstr');
    const str = decodeUtf8String(s.buf, s.pos, len, false);
    s.pos += len;
    return str;
  }
  if (byte >= 0x80 && byte <= 0x8f) {
    return s.legacy
      ? readMapEntries(s, byte & 0x0f, depth)
      : readMapAsObject(s, byte & 0x0f, depth);
  }
  if (byte >= 0x90 && byte <= 0x9f) return readArray(s, byte & 0x0f, depth);
  if (byte >= 0xd4 && byte <= 0xd8) return readExt(s, 1 << (byte - 0xd4), depth);
  if (byte >= 0xca && byte <= 0xd3) return readFixedNum(s, byte);

  switch (byte) {
    case 0xc0:
      return null;
    case 0xc1:
      throw new Error('Invalid MessagePack opcode 0xc1');
    case 0xc2:
      return false;
    case 0xc3:
      return true;
    case 0xc4:
    case 0xc5:
    case 0xc6: {
      const len = byte === 0xc4 ? u8(s) : byte === 0xc5 ? u16(s) : u32(s);
      if (len > s.end - s.pos) throw new Error('Truncated binary payload');
      const out = Uint8Array.prototype.slice.call(s.buf, s.pos, s.pos + len);
      s.pos += len;
      return out;
    }
    case 0xc7:
      return readExt(s, u8(s), depth);
    case 0xc8:
      return readExt(s, u16(s), depth);
    case 0xc9:
      return readExt(s, u32(s), depth);
    case 0xd9:
    case 0xda:
    case 0xdb: {
      const len = byte === 0xd9 ? u8(s) : byte === 0xda ? u16(s) : u32(s);
      if (len > s.end - s.pos) throw new Error('Truncated string payload');
      const str = decodeUtf8String(s.buf, s.pos, len, false);
      s.pos += len;
      return str;
    }
    case 0xdc:
      return readArray(s, u16(s), depth);
    case 0xdd:
      return readArray(s, u32(s), depth);
    case 0xde:
    case 0xdf: {
      const count = byte === 0xde ? u16(s) : u32(s);
      return s.legacy ? readMapEntries(s, count, depth) : readMapAsObject(s, count, depth);
    }
    default:
      throw new Error(`Unsupported workflow MessagePack opcode 0x${byte.toString(16)}`);
  }
}

/** Decode either a native v1 workflow blob (`legacy=false`) or legacy msgpackr blob (`legacy=true`). */
export function decodeWorkflowStream(
  buf: Uint8Array,
  startOffset: number,
  legacy: boolean
): unknown {
  const len = buf.byteLength;
  if (startOffset >= len) throw new Error('Empty workflow MessagePack payload');
  const state: WfDecoderState = {
    buf,
    view: new DataView(buf.buffer, buf.byteOffset, len),
    end: len,
    legacy,
    structures: legacy ? new Map() : null,
    refs: null,
    pos: startOffset,
  };
  const result = readVal(state, 0);
  if (state.pos !== len) throw new Error('Trailing bytes after workflow MessagePack payload');
  return result;
}

/** Decode a pre-existing workflow blob written by msgpackr (`structuredClone: true`). */
export function decodeLegacyWorkflowBlob(buf: Uint8Array): unknown {
  return decodeWorkflowStream(buf, 0, true);
}
