/**
 * Core MessagePack facade backed by the zero-dependency native codec (`src/shared/msgpack/`).
 * Portable across Bun, Node 20+, Deno 2+, and Cloudflare Workers.
 */

import {
  decodeNativeMessagePack,
  decodeTcpCommand,
  decodeTcpCommandSpan,
  encodeFramedClientNativeMessagePack,
  encodeFramedNativeMessagePack,
  encodeNativeMessagePack,
  MAX_FAST_RAW_DATA_BYTES,
  RawMsgpackData,
  unwrapRawMsgpackData,
} from './msgpack/index';

export {
  decodeTcpCommand,
  decodeTcpCommandSpan,
  MAX_FAST_RAW_DATA_BYTES,
  RawMsgpackData,
  unwrapRawMsgpackData,
};

/**
 * Encode a value as standard MessagePack. Every ArrayBufferView / ArrayBuffer is
 * written directly as a `bin` of its own bytes (decoded as an owned `Uint8Array`).
 */
export function encodeMessagePack(value: unknown): Uint8Array {
  return encodeNativeMessagePack(value);
}

/** Encode directly into a 4-byte big-endian length-prefixed wire frame without an extra copy. */
export function encodeFramedMessagePack(value: unknown): Uint8Array {
  return encodeFramedNativeMessagePack(value);
}

/** Single-pass client TCP frame encode enforcing BigInt/Symbol rejection and frame-size bounds. */
export function encodeFramedClientMessagePack(
  value: unknown,
  maxPayloadBytes: number,
  extraReqId?: string
): Uint8Array {
  return encodeFramedClientNativeMessagePack(value, maxPayloadBytes, extraReqId);
}

/** Decode a MessagePack buffer in one validated pass, preserving keys such as `__proto__`. */
export function decodeMessagePack<T = unknown>(buffer: Uint8Array): T {
  return decodeNativeMessagePack<T>(buffer, false);
}
