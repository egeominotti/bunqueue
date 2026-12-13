import { MAX_FRAME_SIZE } from '../../../infrastructure/server/protocol/frameParser';
import { encodeFramedClientMessagePack } from '../../../shared/msgpack';
import { SerializationError } from '../../errors';

const MAX_GUARD_DEPTH = 256;

function addBudget(used: number, bytes: number): number {
  const next = used + bytes;
  if (next > MAX_FRAME_SIZE) {
    throw new SerializationError(`Frame size exceeds maximum ${MAX_FRAME_SIZE} bytes`);
  }
  return next;
}

function minStrBytes(str: string): number {
  const len = str.length;
  return len + (len < 32 ? 1 : len < 256 ? 2 : len < 65_536 ? 3 : 5);
}

function minBinBytes(byteLength: number): number {
  return byteLength + (byteLength < 256 ? 2 : byteLength < 65_536 ? 3 : 5);
}

function minContainerHeader(len: number): number {
  return len < 16 ? 1 : len < 65_536 ? 3 : 5;
}

/**
 * Validate a value before encoding an outbound client TCP frame and return a
 * strict lower bound on its encoded byte length (zero heap allocations).
 */
function validateValue(value: unknown, depth: number, used: number): number {
  const t = typeof value;
  if (t === 'string') {
    if ((value as string).length >= MAX_FRAME_SIZE) {
      throw new SerializationError(
        `String length ${(value as string).length} exceeds maximum frame size ${MAX_FRAME_SIZE}`
      );
    }
    return addBudget(used, minStrBytes(value as string));
  }
  if (t === 'number' || t === 'boolean' || value === null) {
    return addBudget(used, 1);
  }
  if (t === 'undefined' || t === 'function') {
    return addBudget(used, 3);
  }
  if (t === 'bigint') {
    throw new SerializationError('Cannot serialize BigInt values in TCP protocol commands');
  }
  if (t === 'symbol') {
    throw new SerializationError('Cannot serialize Symbol values in TCP protocol commands');
  }
  if (t !== 'object') {
    throw new SerializationError(`Unsupported value type in TCP protocol commands: ${t}`);
  }
  if (depth > MAX_GUARD_DEPTH) {
    throw new SerializationError('Maximum call stack size exceeded');
  }

  const obj = value as Record<string, unknown>;
  if (Array.isArray(obj)) {
    const nextDepth = depth + 1;
    let next = addBudget(used, minContainerHeader(obj.length));
    for (let i = 0; i < obj.length; i++) {
      next = validateValue(obj[i], nextDepth, next);
    }
    return next;
  }
  if (obj.constructor === Object) {
    const nextDepth = depth + 1;
    let next = addBudget(used, 1);
    for (const key in obj) {
      if (!Object.hasOwn(obj, key)) continue;
      next = addBudget(next, minStrBytes(key));
      next = validateValue(obj[key], nextDepth, next);
    }
    return next;
  }
  if (ArrayBuffer.isView(obj)) {
    if (obj.byteLength >= MAX_FRAME_SIZE) {
      throw new SerializationError(
        `Binary payload ${obj.byteLength} bytes exceeds maximum frame size ${MAX_FRAME_SIZE}`
      );
    }
    return addBudget(used, minBinBytes(obj.byteLength));
  }
  if (obj instanceof Date) {
    return addBudget(used, 6);
  }
  if (obj instanceof RegExp) {
    return addBudget(used, 1 + minStrBytes(obj.source) + minStrBytes(obj.flags));
  }
  if (obj instanceof ArrayBuffer) {
    if (obj.byteLength >= MAX_FRAME_SIZE) {
      throw new SerializationError(
        `Binary payload ${obj.byteLength} bytes exceeds maximum frame size ${MAX_FRAME_SIZE}`
      );
    }
    return addBudget(used, minBinBytes(obj.byteLength));
  }
  if (obj instanceof Map) {
    const nextDepth = depth + 1;
    let next = addBudget(used, minContainerHeader(obj.size));
    for (const [k, v] of obj) {
      next = validateValue(k, nextDepth, next);
      next = validateValue(v, nextDepth, next);
    }
    return next;
  }
  if (obj instanceof Set) {
    const nextDepth = depth + 1;
    let next = addBudget(used, minContainerHeader(obj.size));
    for (const item of obj) {
      next = validateValue(item, nextDepth, next);
    }
    return next;
  }
  if (obj instanceof Error) {
    const nextDepth = depth + 1;
    let next = addBudget(used, 1);
    next = validateValue(obj.name, nextDepth, next);
    next = validateValue(obj.message, nextDepth, next);
    return validateValue(obj.cause, nextDepth, next);
  }
  const toJson = obj.toJSON;
  if (typeof toJson === 'function') {
    const json = toJson.call(obj);
    if (json !== obj) {
      return validateValue(json, depth + 1, used);
    }
  }
  const nextDepth = depth + 1;
  let next = addBudget(used, 1);
  for (const key in obj) {
    if (!Object.hasOwn(obj, key)) continue;
    next = addBudget(next, minStrBytes(key));
    next = validateValue(obj[key], nextDepth, next);
  }
  return next;
}

/**
 * Reject unsupported types (BigInt, Symbol) and payloads whose lower-bound
 * serialized size exceeds `MAX_FRAME_SIZE` before allocating an encode slab.
 */
export function assertClientSerializable(value: unknown, depth = 0): void {
  validateValue(value, depth, 0);
}

/** Validate and encode a client TCP command in a single pass into a 4-byte length-prefixed frame. */
export function encodeClientFrame(
  command: Record<string, unknown>,
  extraReqId?: string
): Uint8Array {
  try {
    const frame = encodeFramedClientMessagePack(command, MAX_FRAME_SIZE, extraReqId);
    const payloadLen = frame.byteLength - 4;
    if (payloadLen <= 0) {
      throw new SerializationError('Frame payload must be non-empty');
    }
    return frame;
  } catch (error) {
    if (error instanceof SerializationError) throw error;
    const message = error instanceof Error ? error.message : String(error);
    throw new SerializationError(message, { cause: error });
  }
}
