/**
 * Shared structuredClone reference-graph and safe-property helpers for Workflow blobs.
 */

export interface RecordDef {
  readonly keys: string[];
  readonly highByte: number;
}

export interface RefEntry {
  target: unknown;
  used: boolean;
}

export interface WfDecoderState {
  readonly buf: Uint8Array;
  readonly view: DataView;
  readonly end: number;
  readonly legacy: boolean;
  readonly structures: Map<number, RecordDef> | null;
  refs: Map<number, RefEntry> | null;
  pos: number;
}

export function setSafeOwn(obj: Record<string, unknown>, key: string, val: unknown): void {
  if (key === '__proto__') {
    Object.defineProperty(obj, '__proto__', {
      value: val,
      enumerable: true,
      configurable: true,
      writable: true,
    });
  } else {
    obj[key] = val;
  }
}

export function allocateRefPlaceholder(s: WfDecoderState): unknown {
  if (s.pos >= s.end) return {};
  const token = s.buf[s.pos];
  if ((token >= 0x90 && token <= 0x9f) || token === 0xdc || token === 0xdd) return [];
  if (s.legacy && ((token >= 0x80 && token <= 0x8f) || token === 0xde || token === 0xdf)) {
    return new Map();
  }
  if (token >= 0xd4 && token <= 0xd8 && s.pos + 1 < s.end) {
    const ext = s.buf[s.pos + 1];
    if (ext === 0x73) return new Set();
    if (ext === 0x6d) return new Map();
    if (ext === 0x65) return new Error();
  }
  return {};
}

export function resolveRefTarget(s: WfDecoderState, id: number, readNext: () => unknown): unknown {
  const refs = (s.refs ??= new Map());
  const placeholder = allocateRefPlaceholder(s);
  const entry: RefEntry = { target: placeholder, used: false };
  refs.set(id, entry);
  const actual = readNext();
  if (!entry.used) {
    entry.target = actual;
    return actual;
  }
  if (Array.isArray(placeholder) && Array.isArray(actual)) {
    for (let i = 0; i < actual.length; i++) placeholder.push(actual[i]);
    return placeholder;
  }
  if (placeholder instanceof Map && actual instanceof Map) {
    for (const [k, v] of actual) placeholder.set(k, v);
    return placeholder;
  }
  if (placeholder instanceof Set && actual instanceof Set) {
    for (const v of actual) placeholder.add(v);
    return placeholder;
  }
  if (placeholder instanceof Error && actual instanceof Error) {
    placeholder.name = actual.name;
    placeholder.message = actual.message;
    if (actual.cause !== undefined) placeholder.cause = actual.cause;
    if (actual.stack !== undefined) placeholder.stack = actual.stack;
    return placeholder;
  }
  if (placeholder && typeof placeholder === 'object' && actual && typeof actual === 'object') {
    const targetObj = placeholder as Record<string, unknown>;
    for (const key of Object.keys(actual)) {
      setSafeOwn(targetObj, key, (actual as Record<string, unknown>)[key]);
    }
    return placeholder;
  }
  return actual;
}
