/**
 * Relay topic/pattern grammar validation, matching, and deterministic slicing utilities.
 */

import { MAX_RELAY_INBOX_MAX_LENGTH, RelayError, RelayErrorCode } from '../types/relay';

export const MAX_RELAY_TOPIC_BYTES = 1024;
export const MAX_RELAY_TOPIC_SEGMENTS = 128;
export const MAX_RELAY_ID_LENGTH = 256;

const WHITESPACE_OR_CONTROL_RE = /[\s\u0000-\u001f\u007f-\u009f]/;
const CONTROL_CHAR_RE = /[\u0000-\u001f\u007f-\u009f]/;

/** Exact UTF-8 byte length without Node/Bun/DOM globals. */
export function utf8ByteLength(value: string): number {
  let bytes = 0;
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code <= 0x7f) {
      bytes += 1;
    } else if (code <= 0x7ff) {
      bytes += 2;
    } else if (code >= 0xd800 && code <= 0xdbff && i + 1 < value.length) {
      const next = value.charCodeAt(i + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        i += 1;
      } else {
        bytes += 3;
      }
    } else {
      bytes += 3;
    }
  }
  return bytes;
}

export function validateRelayId(value: string, label = 'id'): void {
  if (typeof value !== 'string' || value.length === 0 || value.trim().length === 0) {
    throw new RelayError(RelayErrorCode.InvalidId, `${label} must be a non-empty string`);
  }
  if (value.length > MAX_RELAY_ID_LENGTH) {
    throw new RelayError(
      RelayErrorCode.InvalidId,
      `${label} exceeds maximum length of ${MAX_RELAY_ID_LENGTH} characters`
    );
  }
  if (CONTROL_CHAR_RE.test(value)) {
    throw new RelayError(RelayErrorCode.InvalidId, `${label} must not contain control characters`);
  }
}

export function validateRelayTopic(topic: string): void {
  if (typeof topic !== 'string' || topic.length === 0) {
    throw new RelayError(RelayErrorCode.InvalidTopic, 'topic must be a non-empty string');
  }
  if (utf8ByteLength(topic) > MAX_RELAY_TOPIC_BYTES) {
    throw new RelayError(
      RelayErrorCode.InvalidTopic,
      `topic exceeds maximum length of ${MAX_RELAY_TOPIC_BYTES} bytes`
    );
  }
  if (topic.startsWith('.') || topic.endsWith('.')) {
    throw new RelayError(RelayErrorCode.InvalidTopic, 'topic must not start or end with "."');
  }
  if (WHITESPACE_OR_CONTROL_RE.test(topic)) {
    throw new RelayError(
      RelayErrorCode.InvalidTopic,
      'topic must not contain whitespace or control characters'
    );
  }
  if (topic.includes('*') || topic.includes('>')) {
    throw new RelayError(
      RelayErrorCode.InvalidTopic,
      'concrete topic must not contain wildcard characters "*" or ">"'
    );
  }
  const segments = topic.split('.');
  if (segments.length > MAX_RELAY_TOPIC_SEGMENTS) {
    throw new RelayError(
      RelayErrorCode.InvalidTopic,
      `topic exceeds maximum of ${MAX_RELAY_TOPIC_SEGMENTS} segments`
    );
  }
  for (const segment of segments) {
    if (segment.length === 0) {
      throw new RelayError(RelayErrorCode.InvalidTopic, 'topic must not contain empty segments');
    }
  }
}

export function validateRelayPattern(pattern: string): void {
  if (typeof pattern !== 'string' || pattern.length === 0) {
    throw new RelayError(RelayErrorCode.InvalidPattern, 'pattern must be a non-empty string');
  }
  if (utf8ByteLength(pattern) > MAX_RELAY_TOPIC_BYTES) {
    throw new RelayError(
      RelayErrorCode.InvalidPattern,
      `pattern exceeds maximum length of ${MAX_RELAY_TOPIC_BYTES} bytes`
    );
  }
  if (pattern.startsWith('.') || pattern.endsWith('.')) {
    throw new RelayError(RelayErrorCode.InvalidPattern, 'pattern must not start or end with "."');
  }
  if (WHITESPACE_OR_CONTROL_RE.test(pattern)) {
    throw new RelayError(
      RelayErrorCode.InvalidPattern,
      'pattern must not contain whitespace or control characters'
    );
  }
  const segments = pattern.split('.');
  if (segments.length > MAX_RELAY_TOPIC_SEGMENTS) {
    throw new RelayError(
      RelayErrorCode.InvalidPattern,
      `pattern exceeds maximum of ${MAX_RELAY_TOPIC_SEGMENTS} segments`
    );
  }
  const lastIndex = segments.length - 1;
  for (let i = 0; i < segments.length; i++) {
    const segment = segments[i];
    if (segment.length === 0) {
      throw new RelayError(
        RelayErrorCode.InvalidPattern,
        'pattern must not contain empty segments'
      );
    }
    if (segment === '*') continue;
    if (segment === '>') {
      if (i !== lastIndex) {
        throw new RelayError(
          RelayErrorCode.InvalidPattern,
          '">" wildcard is only allowed as the final segment'
        );
      }
      continue;
    }
    if (segment.includes('*') || segment.includes('>')) {
      throw new RelayError(
        RelayErrorCode.InvalidPattern,
        `wildcard characters must occupy an entire segment (got "${segment}")`
      );
    }
  }
}

export function isWildcardPattern(pattern: string): boolean {
  return pattern.includes('*') || pattern.includes('>');
}

/**
 * Matches a validated Relay pattern against a concrete topic.
 * - `*` matches exactly 1 non-empty segment.
 * - Trailing `>` matches 1 or more trailing segments (`a.>` matches `a.b` and `a.b.c`, NOT `a`).
 */
export function matchRelayTopic(pattern: string, topic: string): boolean {
  if (!pattern || !topic) return false;
  const pSegs = pattern.split('.');
  const tSegs = topic.split('.');
  for (const seg of tSegs) {
    if (seg.length === 0) return false;
  }
  for (let i = 0; i < pSegs.length; i++) {
    const p = pSegs[i];
    if (p.length === 0) return false;
    if (p === '>') {
      if (i !== pSegs.length - 1) return false;
      return tSegs.length > i;
    }
    if (i >= tSegs.length) return false;
    if (p === '*') continue;
    if (p !== tSegs[i]) return false;
  }
  return pSegs.length === tSegs.length;
}

export function validatePositiveInt(value: number, label: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new RangeError(`${label} must be a positive safe integer`);
  }
  return value;
}

export function validateNonNegativeInt(value: number, label: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${label} must be a non-negative safe integer`);
  }
  return value;
}

export function validateSafeInt(value: number, label: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value)) {
    throw new RangeError(`${label} must be a safe integer`);
  }
  return value;
}

export function validateInboxMaxLength(value: number): number {
  if (
    typeof value !== 'number' ||
    !Number.isSafeInteger(value) ||
    value < 1 ||
    value > MAX_RELAY_INBOX_MAX_LENGTH
  ) {
    throw new RangeError(
      `inboxMaxLength must be a positive safe integer <= ${MAX_RELAY_INBOX_MAX_LENGTH}`
    );
  }
  return value;
}

export function validateRetainMs(retainMs: number): number {
  if (typeof retainMs !== 'number' || !Number.isSafeInteger(retainMs) || retainMs < 0) {
    throw new RangeError('retainMs must be a non-negative safe integer');
  }
  return retainMs;
}

/** Deterministic ASCII/code-unit comparator matching SQLite BINARY and PostgreSQL COLLATE "C". */
export function compareAscii(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Inclusive [start, end] slicing matching Redis/BullMQ conventions (end = -1 means to end). */
export function sliceInclusive<T>(items: readonly T[], start = 0, end = -1): T[] {
  validateSafeInt(start, 'start');
  validateSafeInt(end, 'end');
  const len = items.length;
  if (len === 0) return [];
  const rawStart = start < 0 ? len + start : start;
  const rawEnd = end < 0 ? len + end : end;
  const resolvedStart = Math.max(0, rawStart);
  const resolvedEnd = Math.min(len - 1, rawEnd);
  if (resolvedStart >= len || resolvedEnd < resolvedStart) return [];
  return items.slice(resolvedStart, resolvedEnd + 1);
}
