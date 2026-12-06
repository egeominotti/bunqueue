/** Safe command serialization for the bunqueue wire protocol. */

import { Packr, RESERVE_START_SPACE } from 'msgpackr';
import type { Command } from './connection-types.js';
import { SerializationError } from './errors.js';
import { MAX_FRAME_SIZE, stampFrameHeader } from './frame.js';

const framedPackr = new Packr({ useRecords: false });
const RESERVE_FRAME_HEADER = RESERVE_START_SPACE | 4;
const MAX_RETAINED_PACKR_SLAB = 512 * 1024;
const resetPackrSlab = () => framedPackr.useBuffer(Buffer.from(new ArrayBuffer(8 * 1024)));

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

function normalizeWireValue(value: unknown, depth: number, state: TraversalState): unknown {
  if (depth > MAX_WIRE_DEPTH) invalid('payload exceeds maximum nesting depth');
  if (typeof value === 'string') {
    chargeNode(state, value.length);
    return value;
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) invalid('numbers must be finite');
    chargeNode(state, 8);
    return value;
  }
  if (value === null || typeof value === 'boolean') {
    chargeNode(state);
    return value;
  }
  if (typeof value !== 'object') {
    if (typeof value === 'bigint') invalid('BigInt is not JavaScript-safe on the broker');
    if (typeof value === 'undefined') invalid('nested undefined values are not portable');
    if (typeof value === 'symbol' || typeof value === 'function') {
      invalid(`${typeof value} values are unsupported`);
    }
    invalid('unsupported value');
  }
  const objectValue = value as object;

  // Fast path 1: Array (skips Date/ArrayBuffer/View/Map and all tagOf calls)
  if (Array.isArray(value)) {
    chargeNode(state);
    const length = value.length;
    if (length > MAX_WIRE_NODES - state.budgetNodes) invalid('payload exceeds maximum node budget');
    pushAncestor(state, objectValue);
    let out: unknown[] | null = null;
    for (let i = 0; i < length; i++) {
      const descriptor = Object.getOwnPropertyDescriptor(value, i);
      if (!descriptor) invalid('nested undefined values are not portable');
      if (!('value' in descriptor)) invalid('accessor properties are unsupported');
      const raw = descriptor.value;
      const next = normalizeWireValue(raw, depth + 1, state);
      if (out !== null) {
        out[i] = next;
      } else if (next !== raw) {
        out = new Array<unknown>(length);
        for (let j = 0; j < i; j++) out[j] = value[j];
        out[i] = next;
      }
    }
    state.ancestorStack.pop();
    return out ?? value;
  }

  // Fast path 2: Same-realm plain object or null-prototype object
  const proto = Object.getPrototypeOf(objectValue);
  if (proto === Object.prototype || proto === null) {
    return normalizePlainObject(objectValue, false, depth, state);
  }

  // Built-ins & cross-realm objects (cold path: compute tagOf at most once)
  if (ArrayBuffer.isView(value)) {
    chargeNode(state, value.byteLength);
    if (value instanceof Uint8Array && proto === Uint8Array.prototype) return value;
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  if (value instanceof Date) {
    const time = Date.prototype.getTime.call(value);
    if (!Number.isFinite(time)) invalid('invalid Date');
    chargeNode(state, 8);
    return value;
  }
  if (value instanceof ArrayBuffer) {
    chargeNode(state, value.byteLength);
    return value;
  }
  if (value instanceof Map) {
    return normalizeMap(value, depth, state);
  }

  const tag = tagOf(value);
  if (tag === '[object Date]') {
    const time = Date.prototype.getTime.call(value);
    if (!Number.isFinite(time)) invalid('invalid Date');
    chargeNode(state, 8);
    return new Date(time);
  }
  if (tag === '[object ArrayBuffer]') {
    const byteLength = (value as ArrayBuffer).byteLength;
    chargeNode(state, byteLength);
    return new Uint8Array(value as ArrayBuffer);
  }
  if (tag === '[object Map]') {
    return normalizeMap(value as Map<unknown, unknown>, depth, state);
  }
  if (Object.getPrototypeOf(proto) === null && tag === '[object Object]') {
    return normalizePlainObject(objectValue, true, depth, state);
  }
  invalid('only plain objects, arrays, maps, dates, and binary values are supported');
}

function normalizeMap(
  value: Map<unknown, unknown>,
  depth: number,
  state: TraversalState
): Map<string, unknown> {
  chargeNode(state);
  pushAncestor(state, value);
  const normalized = new Map<string, unknown>();
  for (const [key, entry] of Map.prototype.entries.call(value)) {
    if (typeof key !== 'string') invalid('map keys must be strings');
    chargeNode(state, key.length);
    normalized.set(key, normalizeWireValue(entry, depth + 1, state));
  }
  state.ancestorStack.pop();
  return normalized;
}

function normalizePlainObject(
  objectValue: object,
  forceClone: boolean,
  depth: number,
  state: TraversalState
): object {
  chargeNode(state);
  pushAncestor(state, objectValue);
  if (Object.getOwnPropertySymbols(objectValue).length > 0) {
    invalid('symbol object keys are unsupported');
  }
  const keys = Object.keys(objectValue);
  let out: Record<string, unknown> | null = forceClone
    ? (Object.create(null) as Record<string, unknown>)
    : null;
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    const descriptor = Object.getOwnPropertyDescriptor(objectValue, key);
    if (!descriptor || !('value' in descriptor)) invalid('accessor properties are unsupported');
    chargeNode(state, key.length);
    const raw = descriptor.value;
    const next = normalizeWireValue(raw, depth + 1, state);
    if (out !== null) {
      out[key] = next;
    } else if (key === '__proto__' || next !== raw) {
      out = Object.create(null) as Record<string, unknown>;
      for (let j = 0; j < i; j++) out[keys[j]] = (objectValue as Record<string, unknown>)[keys[j]];
      out[key] = next;
    }
  }
  state.ancestorStack.pop();
  return out ?? objectValue;
}

function prepareCommand(command: Command, reqId: string): Record<string, unknown> {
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
    const envelope = Object.create(null) as Record<string, unknown>;
    const keys = Object.keys(command);
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i];
      const descriptor = Object.getOwnPropertyDescriptor(command, key);
      if (!descriptor || !('value' in descriptor))
        invalid('accessor command properties are unsupported');
      if (descriptor.value === undefined) continue;
      chargeNode(state, key.length);
      envelope[key] = normalizeWireValue(descriptor.value, 1, state);
    }
    chargeNode(state, 5 + reqId.length);
    envelope.reqId = reqId;
    return envelope;
  } finally {
    state.ancestorStack.length = 0;
    if (useShared) sharedActive = false;
  }
}

/** Encode and frame a command before it occupies an in-flight request slot. */
export function serializeCommand(command: Command, reqId: string): Buffer {
  let packing = false;
  try {
    const prepared = prepareCommand(command, reqId);
    packing = true;
    const framed = stampFrameHeader(framedPackr.pack(prepared, RESERVE_FRAME_HEADER));
    if (framed.buffer.byteLength > MAX_RETAINED_PACKR_SLAB) {
      resetPackrSlab();
      return framed.byteLength <= 64 * 1024 ? Buffer.from(framed) : framed;
    }
    return framed;
  } catch (error) {
    if (packing) resetPackrSlab();
    if (error instanceof SerializationError) throw error;
    throw new SerializationError('cannot serialize command as MessagePack', { cause: error });
  }
}
