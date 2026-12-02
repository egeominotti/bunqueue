/**
 * Public workflow error classes exported from `bunqueue/workflow`.
 */

/**
 * Throw inside a step handler to fail the step immediately without consuming
 * remaining retry attempts or waiting on retry backoff. Saga compensation still
 * runs normally for prior completed pre-pivot steps.
 */
export class NonRetryableError extends Error {
  readonly nonRetryable = true;

  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'NonRetryableError';
  }
}

export function isNonRetryableError(error: unknown): boolean {
  return (
    error instanceof NonRetryableError ||
    (typeof error === 'object' &&
      error !== null &&
      (error as { nonRetryable?: unknown }).nonRetryable === true)
  );
}
