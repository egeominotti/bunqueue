/** Maximum accepted byte/char length for serialized trace context metadata. */
const MAX_TELEMETRY_METADATA_LENGTH = 16_384;

/** Domain-level persisted telemetry options attached to a job. */
export interface JobTelemetryOptions {
  readonly metadata?: string;
  readonly omitContext?: boolean;
}

/**
 * Validate and normalize incoming `telemetry` job options safely without rejecting
 * callers that pass empty objects or non-standard shapes.
 */
export function sanitizeJobTelemetry(value: unknown): JobTelemetryOptions | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  const raw = value as Record<string, unknown>;
  const metadata =
    typeof raw.metadata === 'string' && raw.metadata.length <= MAX_TELEMETRY_METADATA_LENGTH
      ? raw.metadata
      : undefined;
  const omitContext = typeof raw.omitContext === 'boolean' ? raw.omitContext : undefined;
  if (metadata === undefined && omitContext === undefined) return undefined;
  return {
    ...(metadata !== undefined ? { metadata } : {}),
    ...(omitContext !== undefined ? { omitContext } : {}),
  };
}
