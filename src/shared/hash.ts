import { createHash, timingSafeEqual } from 'node:crypto';

/**
 * Fast hash functions
 * FNV-1a implementation for consistent hashing
 */

const FNV_PRIME = 0x01000193;
const FNV_OFFSET = 0x811c9dc5;

/**
 * FNV-1a hash function (32-bit)
 * Fast, good distribution for strings
 */
export function fnv1a(str: string): number {
  if (typeof str !== 'string') {
    throw new TypeError('fnv1a input must be a string');
  }
  let hash = FNV_OFFSET;
  for (let i = 0; i < str.length; i++) {
    hash ^= str.charCodeAt(i);
    hash = Math.imul(hash, FNV_PRIME);
  }
  return hash >>> 0; // Convert to unsigned 32-bit
}

/**
 * Calculate optimal shard count based on CPU cores
 * - Must be power of 2 for fast bitwise AND
 * - At least equal to CPU cores for parallelism
 * - Capped at 64 to avoid excessive memory overhead
 */
function calculateShardCount(): number {
  const cores = navigator.hardwareConcurrency || 4; // Fallback to 4 if detection fails

  // Find next power of 2 >= cores, capped at 64
  let shards = 1;
  while (shards < cores && shards < 64) {
    shards *= 2;
  }

  return shards;
}

/**
 * Shard configuration - auto-detected from hardware
 * Uses power of 2 for fast bitwise mask
 */
export const SHARD_COUNT = calculateShardCount();
export const SHARD_MASK = SHARD_COUNT - 1;
export const MAX_SHARD_CACHE_SIZE = 4096;
const MAX_SHARD_CACHE_KEY_LEN = 256;

const shardCache = new Map<string, number>();

export function shardIndex(key: string): number {
  if (typeof key !== 'string') {
    throw new TypeError('fnv1a input must be a string');
  }
  if (key.length > MAX_SHARD_CACHE_KEY_LEN) {
    return fnv1a(key) & SHARD_MASK;
  }
  const cached = shardCache.get(key);
  if (cached !== undefined) return cached;
  const idx = fnv1a(key) & SHARD_MASK;
  if (shardCache.size >= MAX_SHARD_CACHE_SIZE) {
    shardCache.clear();
  }
  shardCache.set(key, idx);
  return idx;
}

/** Current entry count in the bounded `shardIndex` cache (for diagnostics and tests). */
export function getShardCacheSize(): number {
  return shardCache.size;
}

/**
 * Calculate processing shard index from job ID (UUIDv7 string)
 */
export function processingShardIndex(jobId: string): number {
  return fnv1a(jobId) & SHARD_MASK;
}

/**
 * Generate a UUID v7 using Bun's native implementation
 * ~10x faster than manual Math.random() based UUID v4
 */
export function uuid(): string {
  return Bun.randomUUIDv7();
}

/**
 * Constant-time string comparison via fixed-length SHA-256 digests + timingSafeEqual.
 * Eliminates both character- and length-based timing side channels.
 */
export function constantTimeEqual(a: string, b: string): boolean {
  const hashA = createHash('sha256').update(a).digest();
  const hashB = createHash('sha256').update(b).digest();
  return timingSafeEqual(hashA, hashB) && a.length === b.length;
}
