/**
 * Zero-decode TCP command decoder for `PUSH` and `PUSHB` frames.
 *
 * Captures JSON-safe `data` fields as independent owned `RawMsgpackData` slices validated in
 * a single streaming pass, avoiding server-side JS object materialization and `JSON.stringify`
 * while falling back transparently to full `readMsgpackValue` for all other commands and edge cases.
 */

import {
  acquireDecoderState,
  type DecoderState,
  MAX_MSGPACK_DEPTH,
  readMsgpackMapKey,
  readMsgpackU16,
  readMsgpackU32,
  readMsgpackValue,
  releaseDecoderState,
} from './decode';
import { RawMsgpackData } from './rawData';
import { MAX_FAST_RAW_DATA_BYTES, tryScanJsonSafeMsgpack } from './rawScan';

function setSafeMapProperty(obj: Record<string, unknown>, key: string, val: unknown): void {
  if (key === '__proto__') {
    Object.defineProperty(obj, '__proto__', {
      value: val,
      enumerable: true,
      configurable: true,
      writable: true,
    });
  } else obj[key] = val;
}

function readMapCount(s: DecoderState): number {
  if (s.pos >= s.end) return -1;
  const b = s.buf[s.pos];
  if (b >= 0x80 && b <= 0x8f) {
    s.pos++;
    return b & 0x0f;
  }
  if (b === 0xde) {
    s.pos++;
    return readMsgpackU16(s, 'map header');
  }
  if (b === 0xdf) {
    s.pos++;
    return readMsgpackU32(s, 'map header');
  }
  return -1;
}

function readArrayCount(s: DecoderState): number {
  if (s.pos >= s.end) return -1;
  const b = s.buf[s.pos];
  if (b >= 0x90 && b <= 0x9f) {
    s.pos++;
    return b & 0x0f;
  }
  if (b === 0xdc) {
    s.pos++;
    return readMsgpackU16(s, 'array header');
  }
  if (b === 0xdd) {
    s.pos++;
    return readMsgpackU32(s, 'array header');
  }
  return -1;
}

const HAS_BUFFER = typeof Buffer !== 'undefined';

function copyOwnedBytes(buf: Uint8Array, start: number, end: number): Uint8Array {
  const len = end - start;
  const out = new Uint8Array(len);
  if (len <= 64) {
    for (let i = 0; i < len; i++) out[i] = buf[start + i];
    return out;
  }
  if (HAS_BUFFER && Buffer.isBuffer(buf)) {
    buf.copy(out, 0, start, end);
    return out;
  }
  out.set(buf.subarray(start, end));
  return out;
}

function readRawOrDecodedData(s: DecoderState, depth: number): unknown {
  const start = s.pos;
  const maxEnd = Math.min(s.end, start + MAX_FAST_RAW_DATA_BYTES);
  if (tryScanJsonSafeMsgpack(s, depth, maxEnd)) {
    return new RawMsgpackData(copyOwnedBytes(s.buf, start, s.pos));
  }
  s.pos = start;
  return readMsgpackValue(s, depth);
}

const MAX_BATCH_PREALLOC = 1024;

function readPushBatchItem(s: DecoderState, depth: number): unknown {
  const count = readMapCount(s);
  if (count < 0) return readMsgpackValue(s, depth);
  if (count === 0) return {};
  const needed = count * 2;
  if (needed > s.end - s.pos || s.pending + needed > s.end - s.pos) {
    throw new Error('MessagePack map length exceeds frame bytes');
  }
  if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
  s.pending += needed;
  const nextDepth = depth + 1;
  const obj: Record<string, unknown> = {};
  for (let i = 0; i < count; i++) {
    s.pending--;
    const key = readMsgpackMapKey(s, nextDepth);
    s.pending--;
    const val =
      key === 'data' ? readRawOrDecodedData(s, nextDepth) : readMsgpackValue(s, nextDepth);
    setSafeMapProperty(obj, key, val);
  }
  return obj;
}

function readPushBatchJobs(s: DecoderState, depth: number): unknown {
  const count = readArrayCount(s);
  if (count < 0) return readMsgpackValue(s, depth);
  if (count === 0) return [];
  if (count > s.end - s.pos || s.pending + count > s.end - s.pos) {
    throw new Error('MessagePack array length exceeds frame bytes');
  }
  if (depth >= MAX_MSGPACK_DEPTH) throw new Error('MessagePack nesting depth exceeded');
  s.pending += count;
  const nextDepth = depth + 1;
  if (count <= MAX_BATCH_PREALLOC) {
    const arr = new Array<unknown>(count);
    for (let i = 0; i < count; i++) {
      s.pending--;
      arr[i] = readPushBatchItem(s, nextDepth);
    }
    return arr;
  }
  const arr: unknown[] = [];
  for (let i = 0; i < count; i++) {
    s.pending--;
    arr.push(readPushBatchItem(s, nextDepth));
  }
  return arr;
}

function readCommandMap(s: DecoderState, count: number): Record<string, unknown> {
  if (count === 0) return {};
  const needed = count * 2;
  if (needed > s.end - s.pos || s.pending + needed > s.end - s.pos) {
    throw new Error('MessagePack map length exceeds frame bytes');
  }
  s.pending += needed;
  const obj: Record<string, unknown> = {};
  // 0 = other, 1 = PUSH, 2 = PUSHB
  let mode = 0;
  let hasRawData = false;
  let hasRawBatch = false;
  for (let i = 0; i < count; i++) {
    s.pending--;
    const key = readMsgpackMapKey(s, 1);
    s.pending--;
    let val: unknown;
    if (key === 'cmd') {
      val = readMsgpackValue(s, 1);
      mode = val === 'PUSH' ? 1 : val === 'PUSHB' ? 2 : 0;
    } else if (mode === 1 && key === 'data') {
      val = readRawOrDecodedData(s, 1);
      if (val instanceof RawMsgpackData) hasRawData = true;
    } else if (mode === 2 && key === 'jobs') {
      val = readPushBatchJobs(s, 1);
      hasRawBatch = true;
    } else {
      val = readMsgpackValue(s, 1);
    }
    setSafeMapProperty(obj, key, val);
  }
  // Duplicate `cmd` keys (last-key-wins) must never leave RawMsgpackData on a non-PUSH/PUSHB command.
  if (hasRawData && mode !== 1 && obj.data instanceof RawMsgpackData) {
    obj.data = obj.data.decode();
  }
  if (hasRawBatch && mode !== 2 && Array.isArray(obj.jobs)) {
    for (let i = 0; i < obj.jobs.length; i++) {
      const item = obj.jobs[i];
      if (
        item &&
        typeof item === 'object' &&
        (item as { data?: unknown }).data instanceof RawMsgpackData
      ) {
        (item as { data: unknown }).data = (item as { data: RawMsgpackData }).data.decode();
      }
    }
  }
  return obj;
}

/** Decode a TCP command frame span `[start, end)`, keeping JSON-safe PUSH/PUSHB `data` as `RawMsgpackData`. */
export function decodeTcpCommandSpan<T = unknown>(
  buffer: Uint8Array,
  start: number,
  end: number
): T {
  const state = acquireDecoderState(buffer, false, start, end);
  try {
    const count = readMapCount(state);
    const result = count >= 0 ? readCommandMap(state, count) : readMsgpackValue(state, 0);
    if (state.pos !== state.end) throw new Error('Trailing bytes after MessagePack payload');
    return result as T;
  } finally {
    releaseDecoderState(state);
  }
}

/** Decode a TCP command frame, keeping JSON-safe PUSH/PUSHB `data` as `RawMsgpackData`. */
export function decodeTcpCommand<T = unknown>(buffer: Uint8Array): T {
  return decodeTcpCommandSpan<T>(buffer, 0, buffer.byteLength);
}
