/**
 * Bunqueue Simple Mode — deduplication and debounce defaults merger.
 * Derives dedup ids via `${name}:${serializeDedupData(data)}`, preserving plain
 * JSON compatibility while distinguishing Map, Set and binary views.
 */

import type { JobOptions } from '../types.js';
import type { BunqueueDebounceConfig, BunqueueDeduplicationConfig } from './types.js';

function dedupReplacer(this: Record<string, unknown>, key: string, value: unknown): unknown {
  // Inspect pre-toJSON value so Buffer and Uint8Array produce identical byte keys.
  const raw = this && typeof this === 'object' && key in this ? this[key] : value;
  if (raw instanceof Map) {
    return { __type: 'Map', entries: [...raw.entries()] };
  }
  if (raw instanceof Set) {
    return { __type: 'Set', values: [...raw.values()] };
  }
  if (ArrayBuffer.isView(raw)) {
    return {
      __type: 'Bytes',
      hex: Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength).toString('hex'),
    };
  }
  if (raw instanceof ArrayBuffer) {
    return { __type: 'Bytes', hex: Buffer.from(raw).toString('hex') };
  }
  return value;
}

function serializeDedupData(data: unknown): string {
  if (data === undefined) return '';
  return JSON.stringify(data, dedupReplacer) ?? '';
}

export class DedupDebounceMerger {
  private readonly dedup: BunqueueDeduplicationConfig | null;
  private readonly debounce: BunqueueDebounceConfig | null;

  constructor(dedup: BunqueueDeduplicationConfig | null, debounce: BunqueueDebounceConfig | null) {
    this.dedup = dedup;
    this.debounce = debounce;
  }

  get active(): boolean {
    return this.dedup !== null || this.debounce !== null;
  }

  merge(name: string, opts?: JobOptions, data?: unknown): JobOptions | undefined {
    if (!this.active) return opts;
    const merged: JobOptions = { ...opts };
    if (this.dedup && !merged.deduplication) {
      const dataKey = serializeDedupData(data);
      merged.deduplication = {
        id: `${name}:${dataKey}`,
        ttl: this.dedup.ttl ?? 3600000,
        extend: this.dedup.extend,
        replace: this.dedup.replace,
      };
    }
    if (this.debounce && !merged.debounce) {
      merged.debounce = {
        id: name,
        ttl: this.debounce.ttl,
      };
    }
    return merged;
  }
}
