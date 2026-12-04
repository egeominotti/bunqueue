/** Runtime primitives only: job and scheduling logic stays in the canonical client. */
import { access, unlink } from 'node:fs/promises';
import { createHash, randomFillSync } from 'node:crypto';
import { availableParallelism } from 'node:os';
import { safeTimeout } from '../../../../src/shared/timers.js';
export { ThreadWorker } from './thread-worker.js';

export const hardwareConcurrency = (() => {
  try {
    // The embedded engine sizes shards from this exact runtime value. Host
    // CPU inventory can exceed the quota visible to Bun inside a container.
    return globalThis.navigator
      ? globalThis.navigator.hardwareConcurrency || 4
      : availableParallelism() || 4;
  } catch {
    return 4;
  }
})();

/**
 * `Bun.sleep` for Node.js, with Bun's semantics: a delay above 2^31 - 1 ms, and
 * Infinity, stay pending (a raw setTimeout ran them after about 1 ms) and keep the
 * process alive; NaN, negative and sub-millisecond delays resolve on the next timer
 * tick; a non-number throws a TypeError at once.
 */
export function sleep(ms: number): Promise<void> {
  if (typeof ms !== 'number') throw new TypeError('sleep expects a number (milliseconds)');
  return new Promise((resolve) => {
    // Infinity as the largest finite delay: never due, and, as in Bun, the pending
    // sleep keeps the process alive (safeTimeout arms nothing for Infinity itself).
    const delay = ms !== ms ? 0 : ms === Infinity ? Number.MAX_VALUE : ms;
    safeTimeout(() => resolve(), delay);
  });
}

/**
 * Pool identities need a stable token fingerprint, never the token itself: 64 bits of
 * SHA-256, as wide as `Bun.hash`, so two tokens never share a pool in practice.
 */
export function hash(value: string): bigint {
  return createHash('sha256').update(value).digest().readBigUInt64BE(0);
}

let lastUuidMs = -1;
let uuidSeq = 0;
const HEX: string[] = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, '0'));
const RAND_POOL_SIZE = 4096;
const randPool = new Uint8Array(RAND_POOL_SIZE);
let randOffset = RAND_POOL_SIZE;

/** RFC 9562 UUIDv7, monotonic within the same millisecond (12-bit sequence counter). */
export function uuid(): string {
  let now = Date.now();
  if (now < lastUuidMs) {
    // Clock moved backward: hold last timestamp so IDs stay strictly monotonic.
    now = lastUuidMs;
  }
  if (now === lastUuidMs) {
    uuidSeq = (uuidSeq + 1) & 0x0fff;
    if (uuidSeq === 0) {
      // 12-bit sequence rolled over within 1 ms: advance virtual millisecond.
      now = lastUuidMs + 1;
    }
  } else {
    uuidSeq = 0;
  }
  lastUuidMs = now;

  if (randOffset + 8 > RAND_POOL_SIZE) {
    randomFillSync(randPool);
    randOffset = 0;
  }
  const r = randOffset;
  randOffset += 8;

  const hi = Math.floor(now / 0x10000);
  const lo = now & 0xffff;
  const b0 = (hi >>> 24) & 0xff;
  const b1 = (hi >>> 16) & 0xff;
  const b2 = (hi >>> 8) & 0xff;
  const b3 = hi & 0xff;
  const b4 = (lo >>> 8) & 0xff;
  const b5 = lo & 0xff;
  const b6 = 0x70 | ((uuidSeq >>> 8) & 0x0f);
  const b7 = uuidSeq & 0xff;
  const b8 = 0x80 | (randPool[r] & 0x3f);
  return (
    HEX[b0] +
    HEX[b1] +
    HEX[b2] +
    HEX[b3] +
    '-' +
    HEX[b4] +
    HEX[b5] +
    '-' +
    HEX[b6] +
    HEX[b7] +
    '-' +
    HEX[b8] +
    HEX[randPool[r + 1]] +
    '-' +
    HEX[randPool[r + 2]] +
    HEX[randPool[r + 3]] +
    HEX[randPool[r + 4]] +
    HEX[randPool[r + 5]] +
    HEX[randPool[r + 6]] +
    HEX[randPool[r + 7]]
  );
}

export function file(path: string): { exists(): Promise<boolean>; delete(): Promise<void> } {
  return {
    async exists() {
      try {
        await access(path);
        return true;
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false;
        throw error;
      }
    },
    delete: () => unlink(path),
  };
}
