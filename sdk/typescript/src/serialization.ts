/** Single-pass validated command serialization for the bunqueue wire protocol. */

import type { Command } from './connection-types.js';
import { SerializationError } from './errors.js';
import { MAX_FRAME_SIZE, stampFrameHeader } from './frame.js';
import {
  patchMapHeader,
  resetEncoderSlab,
  runWithReservedSlab,
  writeContainerHeader,
} from './msgpack-encode.js';
import { ensure, type Slab, writeBin, writeDate, writeNum, writeStr } from './msgpack-slab.js';

const MAX_WIRE_NODES = 500_000;
const MAX_WIRE_BYTES = MAX_FRAME_SIZE;
const MAX_WIRE_DEPTH = 256;

interface TraversalState {
  readonly ancestorStack: object[];
  budgetNodes: number;
  budgetBytes: number;
}

// Reuse traversal state on non-reentrant calls; isolate if a Proxy/hook re-enters.
const sharedState: TraversalState = { ancestorStack: [], budgetNodes: 0, budgetBytes: 0 };
let sharedActive = false;

function invalid(reason: string): never {
  throw new SerializationError(`cannot serialize command as MessagePack: ${reason}`);
}

const tagOf = (value: unknown): string => Object.prototype.toString.call(value);

function chargeNode(state: TraversalState, bytes = 0): void {
  if (++state.budgetNodes > MAX_WIRE_NODES) invalid('payload exceeds maximum node budget');
  if (bytes > 0) {
    state.budgetBytes += bytes;
    if (state.budgetBytes > MAX_WIRE_BYTES) invalid('payload exceeds maximum byte budget');
  }
}

function pushAncestor(state: TraversalState, objectValue: object): void {
  const stack = state.ancestorStack;
  for (let i = 0; i < stack.length; i++) {
    if (stack[i] === objectValue) invalid('cyclic structures are unsupported');
  }
  stack.push(objectValue);
}

function writeValidatedValue(s: Slab, value: unknown, depth: number, state: TraversalState): void {
  if (depth > MAX_WIRE_DEPTH) invalid('payload exceeds maximum nesting depth');
  const t = typeof value;
  if (t === 'string') {
    chargeNode(state, (value as string).length);
    writeStr(s, value as string);
    return;
  }
  if (t === 'number') {
    if (!Number.isFinite(value as number)) invalid('numbers must be finite');
    chargeNode(state, 8);
    writeNum(s, value as number);
    return;
  }
  if (value === null) {
    chargeNode(state);
    if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
    s.buf[s.pos++] = 0xc0;
    return;
  }
  if (t === 'boolean') {
    chargeNode(state);
    if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
    s.buf[s.pos++] = value ? 0xc3 : 0xc2;
    return;
  }
  if (t !== 'object') {
    if (t === 'bigint') invalid('BigInt is not JavaScript-safe on the broker');
    if (t === 'undefined') invalid('nested undefined values are not portable');
    if (t === 'symbol' || t === 'function') invalid(`${t} values are unsupported`);
    invalid('unsupported value');
  }

  const objectValue = value as object;
  if (Array.isArray(value)) {
    chargeNode(state);
    const length = value.length;
    if (length > MAX_WIRE_NODES - state.budgetNodes) invalid('payload exceeds maximum node budget');
    pushAncestor(state, objectValue);
    writeContainerHeader(s, length, 0x90, 0xdc, 0xdd);
    const nextDepth = depth + 1;
    for (let i = 0; i < length; i++) {
      const descriptor = Object.getOwnPropertyDescriptor(value, i);
      if (!descriptor) invalid('nested undefined values are not portable');
      if (!('value' in descriptor)) invalid('accessor properties are unsupported');
      writeValidatedValue(s, descriptor.value, nextDepth, state);
    }
    state.ancestorStack.pop();
    return;
  }

  const proto = Object.getPrototypeOf(objectValue);
  if (proto === Object.prototype || proto === null)
    return writeValidatedPlainObject(s, objectValue, depth, state);

  if (ArrayBuffer.isView(value)) {
    chargeNode(state, value.byteLength);
    return writeBin(
      s,
      value instanceof Uint8Array && proto === Uint8Array.prototype
        ? value
        : new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
    );
  }
  if (value instanceof Date) return writeCheckedDate(s, value, false, state);
  if (value instanceof ArrayBuffer) {
    chargeNode(state, value.byteLength);
    return writeBin(s, new Uint8Array(value));
  }
  if (value instanceof Map) return writeValidatedMap(s, value, depth, state);

  const tag = tagOf(value);
  if (tag === '[object Date]') return writeCheckedDate(s, value as Date, true, state);
  if (tag === '[object ArrayBuffer]') {
    chargeNode(state, (value as ArrayBuffer).byteLength);
    return writeBin(s, new Uint8Array(value as ArrayBuffer));
  }
  if (tag === '[object Map]')
    return writeValidatedMap(s, value as Map<unknown, unknown>, depth, state);
  if (Object.getPrototypeOf(proto) === null && tag === '[object Object]')
    return writeValidatedPlainObject(s, objectValue, depth, state);
  invalid('only plain objects, arrays, maps, dates, and binary values are supported');
}

function writeCheckedDate(s: Slab, value: Date, clone: boolean, state: TraversalState): void {
  const time = Date.prototype.getTime.call(value);
  if (!Number.isFinite(time)) invalid('invalid Date');
  chargeNode(state, 8);
  writeDate(s, clone ? new Date(time) : value);
}

function writeValidatedMap(
  s: Slab,
  value: Map<unknown, unknown>,
  depth: number,
  state: TraversalState
): void {
  chargeNode(state);
  pushAncestor(state, value);
  if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
  const relHdr = s.pos - s.start;
  s.pos += 1;
  let count = 0;
  const nextDepth = depth + 1;
  for (const [key, entry] of Map.prototype.entries.call(value)) {
    if (typeof key !== 'string') invalid('map keys must be strings');
    chargeNode(state, key.length);
    writeStr(s, key);
    writeValidatedValue(s, entry, nextDepth, state);
    count++;
  }
  patchMapHeader(s, relHdr, count);
  state.ancestorStack.pop();
}

function writeValidatedPlainObject(
  s: Slab,
  objectValue: object,
  depth: number,
  state: TraversalState
): void {
  chargeNode(state);
  pushAncestor(state, objectValue);
  if (Object.getOwnPropertySymbols(objectValue).length > 0) {
    invalid('symbol object keys are unsupported');
  }
  const keys = Object.keys(objectValue);
  writeContainerHeader(s, keys.length, 0x80, 0xde, 0xdf);
  const nextDepth = depth + 1;
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    const descriptor = Object.getOwnPropertyDescriptor(objectValue, key);
    if (!descriptor || !('value' in descriptor)) invalid('accessor properties are unsupported');
    chargeNode(state, key.length);
    writeStr(s, key);
    writeValidatedValue(s, descriptor.value, nextDepth, state);
  }
  state.ancestorStack.pop();
}

function writeValidatedCommand(s: Slab, command: Command, reqId: string): void {
  const useShared = !sharedActive;
  const state: TraversalState = useShared
    ? sharedState
    : { ancestorStack: [], budgetNodes: 1, budgetBytes: 0 };
  if (useShared) {
    sharedActive = true;
    state.budgetNodes = 1;
    state.budgetBytes = 0;
    state.ancestorStack.length = 0;
  }
  state.ancestorStack.push(command);
  try {
    if (Object.getOwnPropertySymbols(command).length > 0) {
      invalid('symbol command keys are unsupported');
    }
    if (s.pos + 1 > s.buf.byteLength) ensure(s, 1);
    const relHdr = s.pos - s.start;
    s.pos += 1;
    let count = 0;
    const keys = Object.keys(command);
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i];
      const descriptor = Object.getOwnPropertyDescriptor(command, key);
      if (!descriptor || !('value' in descriptor)) {
        invalid('accessor command properties are unsupported');
      }
      if (descriptor.value === undefined) continue;
      chargeNode(state, key.length);
      if (key === 'reqId') {
        const relMark = s.pos - s.start;
        writeValidatedValue(s, descriptor.value, 1, state);
        s.pos = s.start + relMark;
        continue;
      }
      writeStr(s, key);
      writeValidatedValue(s, descriptor.value, 1, state);
      count++;
    }
    chargeNode(state, 5 + reqId.length);
    writeStr(s, 'reqId');
    writeStr(s, reqId);
    patchMapHeader(s, relHdr, count + 1);
  } finally {
    state.ancestorStack.length = 0;
    if (useShared) sharedActive = false;
  }
}

/** Validate, encode, and frame a command in a single pass before occupying an in-flight slot. */
export function serializeCommand(command: Command, reqId: string): Buffer {
  try {
    return stampFrameHeader(
      runWithReservedSlab((s) => writeValidatedCommand(s, command, reqId), true)
    );
  } catch (error) {
    resetEncoderSlab();
    if (error instanceof SerializationError) throw error;
    throw new SerializationError('cannot serialize command as MessagePack', { cause: error });
  }
}
