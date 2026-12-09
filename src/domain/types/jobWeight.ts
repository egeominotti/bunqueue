/**
 * Per-job rate-limit weight (cost/TPM) validation and resolution.
 * Default weight is 1 and is omitted from Job records and wire frames.
 */

export const DEFAULT_JOB_WEIGHT = 1;

/** Validate an optional job weight (positive safe integer `1..Number.MAX_SAFE_INTEGER`). */
export function validateJobWeight(value: unknown, prefix = ''): string | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    return `${prefix}weight must be a positive safe integer`;
  }
  return null;
}

/** Throw an Error if `value` is not a valid optional job weight. */
export function assertJobWeight(value: unknown, prefix = ''): void {
  const error = validateJobWeight(value, prefix);
  if (error) throw new Error(error);
}

/** Effective rate-limit cost of a job (defaults to 1 when omitted or invalid). */
export function resolveJobWeight(job: { readonly weight?: number } | null | undefined): number {
  const weight = job?.weight;
  return typeof weight === 'number' && Number.isSafeInteger(weight) && weight > 1 ? weight : 1;
}
