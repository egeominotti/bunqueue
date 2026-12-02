/**
 * Pure deterministic DLQ error scrubber and root-cause clusterer for `bunqueue top`.
 * Strips terminal control/ANSI sequences and redacts inline secrets before rendering.
 */

import type { DlqClusterRow, RawDlqAttempt, RawDlqRecord } from './types';

const ANSI_ESCAPE_RE =
  /\x1b(?:\][^\x07\x1b]*(?:\x07|\x1b\\|$)|\[[0-?]*[ -/]*[@-~]|[PX^_][^\x1b]*(?:\x1b\\|$)|[@-OQ-WYZ\\])/g;
const CONTROL_CHAR_RE = /[\x00-\x1f\x7f-\x9f]+/g;
const BEARER_RE = /\b(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}\b/gi;
const JWT_RE = /\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b/g;
const SECRET_KV_RE =
  /\b(password|passwd|secret|token|api[_-]?key|authorization|cookie)["']?\s*([=:])\s*(?:"[^"]*"|'[^']*'|[^\s,;'"&}]+)/gi;
const PROVIDER_KEY_RE = /\b(?:sk|pk|rk)_(?:live|test)_[A-Za-z0-9]{8,}\b/g;
const EMAIL_RE = /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/g;

const UUID_RE = /\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi;
const ISO_TS_RE = /\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?\b/g;
const IPV4_RE = /\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b/g;
const REQ_ID_RE = /\b(req|txn|evt|ch|cus|sub|job|trace)_[A-Za-z0-9]{6,}\b/gi;
const LONG_HEX_RE = /\b(?:0x)?[0-9a-f]{12,}\b/gi;
const NUMBER_RE = /\b\d+(?:\.\d+)?\b/g;

const MAX_SAMPLE_IDS = 5;
const MAX_ERROR_LEN = 180;

/** Remove terminal escape sequences, control characters, and inline secrets/PII. */
export function scrubTerminalText(input: string): string {
  return input
    .replace(ANSI_ESCAPE_RE, '')
    .replace(CONTROL_CHAR_RE, ' ')
    .replace(BEARER_RE, '$1[REDACTED]')
    .replace(JWT_RE, '[REDACTED]')
    .replace(SECRET_KV_RE, '$1$2[REDACTED]')
    .replace(PROVIDER_KEY_RE, '[REDACTED]')
    .replace(EMAIL_RE, '<email>')
    .replace(/\s+/g, ' ')
    .trim();
}

/** Remove ANSI/control chars from short identifiers (queue/worker/cron/job IDs). */
export function safeLabel(input: string): string {
  return input.replace(ANSI_ESCAPE_RE, '').replace(CONTROL_CHAR_RE, ' ').trim();
}

/** Normalize dynamic tokens in an error message for deterministic clustering. */
export function normalizeDlqError(reason: string, error: string | null): string {
  const firstLine = (error ?? '').split(/\r?\n/, 1)[0] ?? '';
  const scrubbed = scrubTerminalText(firstLine);
  if (!scrubbed) return `(${safeLabel(reason) || 'unknown'})`;
  const normalized = scrubbed
    .replace(UUID_RE, '<uuid>')
    .replace(ISO_TS_RE, '<ts>')
    .replace(IPV4_RE, '<ip>')
    .replace(REQ_ID_RE, '$1_<id>')
    .replace(LONG_HEX_RE, '<hex>')
    .replace(NUMBER_RE, '<num>');
  return normalized.length > MAX_ERROR_LEN
    ? `${normalized.slice(0, MAX_ERROR_LEN - 1)}…`
    : normalized;
}

function summarizeAttemptPattern(
  attempts: readonly RawDlqAttempt[],
  fallbackReason: string
): string {
  if (attempts.length === 0) return safeLabel(fallbackReason) || 'unknown';
  const compact = attempts
    .slice(-4)
    .map((a) => safeLabel(a.reason) || 'unknown')
    .join(' → ');
  return attempts.length > 4 ? `… → ${compact}` : compact;
}

interface MutableCluster {
  readonly fingerprint: string;
  readonly normalizedError: string;
  count: number;
  readonly reasons: Record<string, number>;
  firstSeen: number;
  lastSeen: number;
  readonly sampleJobIds: string[];
  readonly attemptCounts: Map<string, number>;
}

/** Group DLQ entries into deterministic root-cause clusters sorted descending by volume. */
export function clusterDlqForTop(entries: readonly RawDlqRecord[]): DlqClusterRow[] {
  const total = entries.length;
  if (total === 0) return [];

  const buckets = new Map<string, MutableCluster>();

  for (const entry of entries) {
    const reason = safeLabel(entry.reason) || 'unknown';
    const normalizedError = normalizeDlqError(reason, entry.error);
    const fingerprint = `${reason}::${normalizedError}`;

    let bucket = buckets.get(fingerprint);
    if (!bucket) {
      bucket = {
        fingerprint,
        normalizedError,
        count: 0,
        reasons: Object.create(null) as Record<string, number>,
        firstSeen: entry.enteredAt,
        lastSeen: entry.enteredAt,
        sampleJobIds: [],
        attemptCounts: new Map(),
      };
      buckets.set(fingerprint, bucket);
    }

    bucket.count += 1;
    bucket.reasons[reason] = (bucket.reasons[reason] ?? 0) + 1;
    if (entry.enteredAt < bucket.firstSeen) bucket.firstSeen = entry.enteredAt;
    if (entry.enteredAt > bucket.lastSeen) bucket.lastSeen = entry.enteredAt;
    if (bucket.sampleJobIds.length < MAX_SAMPLE_IDS) {
      const cleanId = safeLabel(entry.jobId);
      if (cleanId && !bucket.sampleJobIds.includes(cleanId)) {
        bucket.sampleJobIds.push(cleanId);
      }
    }

    const pattern = summarizeAttemptPattern(entry.attempts, reason);
    bucket.attemptCounts.set(pattern, (bucket.attemptCounts.get(pattern) ?? 0) + 1);
  }

  return [...buckets.values()]
    .sort((a, b) => b.count - a.count || a.normalizedError.localeCompare(b.normalizedError))
    .map((bucket) => {
      let primaryReason = 'unknown';
      let primaryCount = -1;
      for (const [reason, count] of Object.entries(bucket.reasons)) {
        if (count > primaryCount) {
          primaryCount = count;
          primaryReason = reason;
        }
      }
      let topPattern = primaryReason;
      let topPatternCount = -1;
      for (const [pattern, count] of bucket.attemptCounts) {
        if (count > topPatternCount) {
          topPatternCount = count;
          topPattern = pattern;
        }
      }
      return {
        fingerprint: bucket.fingerprint,
        normalizedError: bucket.normalizedError,
        count: bucket.count,
        share: bucket.count / total,
        primaryReason,
        reasons: bucket.reasons,
        firstSeen: bucket.firstSeen,
        lastSeen: bucket.lastSeen,
        sampleJobIds: bucket.sampleJobIds,
        attemptPattern: topPattern,
      };
    });
}
