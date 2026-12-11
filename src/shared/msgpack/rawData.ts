/**
 * Owned raw MessagePack byte wrapper for validated JSON-safe TCP `job.data` payloads.
 *
 * Allows `PUSH`/`PUSHB` job data to pass through `CompactJob`, SQLite persistence, and
 * `PULL`/`PULLB` responses without server-side decoding, `JSON.stringify`, or re-encoding,
 * while remaining lazily decodable on demand (`decode()`, `toJSON()`, `unwrapRawMsgpackData`).
 */

import { decodeNativeMessagePack } from './decode';
import { type EncoderState, MSGPACK_ENCODE, writeRaw } from './slab';

const UNSET = Symbol('rawMsgpackDataUnset');

/** Owned, validated JSON-safe MessagePack slice awaiting lazy decode or direct wire pass-through. */
export class RawMsgpackData {
  readonly bytes: Uint8Array;
  private decoded: unknown = UNSET;

  constructor(bytes: Uint8Array) {
    this.bytes = bytes;
  }

  /** Lazily decode the owned MessagePack bytes once and cache the JS value on this wrapper. */
  decode(): unknown {
    if (this.decoded === UNSET) {
      this.decoded = decodeNativeMessagePack(this.bytes, false);
    }
    return this.decoded;
  }

  /** Fallback JSON serialization hook if a wrapper ever reaches `JSON.stringify` directly. */
  toJSON(): unknown {
    return this.decode();
  }

  /** Direct zero-decode pass-through hook for the native MessagePack encoder. */
  [MSGPACK_ENCODE](s: EncoderState): void {
    writeRaw(s, this.bytes);
  }
}

/** Decode a `RawMsgpackData` wrapper if present; pass ordinary JS values through untouched. */
export function unwrapRawMsgpackData(value: unknown): unknown {
  return value instanceof RawMsgpackData ? value.decode() : value;
}
