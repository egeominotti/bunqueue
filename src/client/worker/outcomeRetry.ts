import { LOCK_TIMEOUT_MESSAGES, LockTimeoutError } from '../../shared/lockError';
import { safeTimeout, type SafeTimer } from '../../shared/timers';
import { isTransientError } from '../job-wait/types';
import { isClientClosedError } from '../tcp/errors';
import { isPermanentAckError } from './ackOutcome';
import type { AbortHandleLike } from './lazyAbort';
import type { TcpConnection } from './types';

const OUTCOME_MAX_RETRIES = 10;
const OUTCOME_BASE_DELAY_MS = 100;
const OUTCOME_MAX_DELAY_MS = 2_000;
const OUTCOME_ABANDON_POLL_MS = 50;

const TRANSIENT_OUTCOME_MESSAGES: ReadonlySet<string> = new Set([
  'Internal server error',
  'Storage unavailable',
  'PostgreSQL operation queue is saturated',
  'PostgreSQL queue manager is shutting down',
  'Connection closed',
  'Request timeout',
  'Socket closed',
]);

const TRANSIENT_OUTCOME_PREFIX_RE = /^(?:Connection timeout|Connection error:|Failed to connect)/i;

const TRANSIENT_NETWORK_CODES: ReadonlySet<string> = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'EPIPE',
  'ETIMEDOUT',
  'EHOSTUNREACH',
  'ENETUNREACH',
]);

export interface OutcomeRetryOptions {
  shouldAbandonOutcome?: () => boolean;
  abortController?: AbortController | AbortHandleLike;
}

export type OutcomeSendResult =
  { abandoned: true } | { abandoned: false; response: Record<string, unknown> };

/** Identify an outcome that lost its processing generation before completion. */
export function isJobNotFoundError(err: Error): boolean {
  return err.message.includes('not found') || err.message.includes('not in processing');
}

function isRetryableOutcomeError(rawError: unknown, error: Error): boolean {
  if (
    isClientClosedError(rawError) ||
    isPermanentAckError(error.message) ||
    isJobNotFoundError(error)
  ) {
    return false;
  }
  if (rawError instanceof LockTimeoutError || isTransientError(error)) return true;
  if (
    TRANSIENT_OUTCOME_MESSAGES.has(error.message) ||
    LOCK_TIMEOUT_MESSAGES.has(error.message) ||
    TRANSIENT_OUTCOME_PREFIX_RE.test(error.message)
  ) {
    return true;
  }
  const code =
    typeof rawError === 'object' && rawError !== null && 'code' in rawError
      ? (rawError as { code?: unknown }).code
      : undefined;
  return typeof code === 'string' && TRANSIENT_NETWORK_CODES.has(code);
}

function sleepSlice(delayMs: number, signal?: AbortSignal): Promise<'timer' | 'abort'> {
  return new Promise<'timer' | 'abort'>((resolve) => {
    let settled = false;
    let timer: SafeTimer | null = null;
    const finish = (reason: 'timer' | 'abort'): void => {
      if (settled) return;
      settled = true;
      timer?.clear();
      timer = null;
      signal?.removeEventListener('abort', onAbort);
      resolve(reason);
    };
    const onAbort = (): void => finish('abort');
    if (signal && !signal.aborted) {
      signal.addEventListener('abort', onAbort, { once: true });
    }
    timer = safeTimeout(() => finish('timer'), delayMs);
  });
}

async function sleepOutcomeRetry(
  delayMs: number,
  shouldAbandon?: () => boolean,
  signal?: AbortSignal
): Promise<boolean> {
  if (shouldAbandon?.()) return false;
  if (delayMs <= 0) return true;
  if (!shouldAbandon) {
    await sleepSlice(delayMs, signal);
    return true;
  }
  const deadline = performance.now() + delayMs;
  while (true) {
    if (shouldAbandon()) return false;
    const remaining = deadline - performance.now();
    if (remaining <= 0) return true;
    const slice = Math.min(remaining, OUTCOME_ABANDON_POLL_MS);
    await sleepSlice(slice, signal);
    if (shouldAbandon()) return false;
    if (slice === remaining) return true;
  }
}

/**
 * Send a TCP job outcome command (`FAIL` / `MoveToDelayed`) with bounded capped
 * exponential-backoff retries on transient broker/transport failures.
 */
export async function sendTcpOutcomeWithRetry(
  tcp: TcpConnection,
  command: Record<string, unknown>,
  fallbackError: string,
  options: OutcomeRetryOptions
): Promise<OutcomeSendResult> {
  const { shouldAbandonOutcome, abortController } = options;
  for (let attempt = 0; attempt <= OUTCOME_MAX_RETRIES; attempt++) {
    if (shouldAbandonOutcome?.()) return { abandoned: true };
    try {
      const response = await tcp.send(command);
      if (response.ok !== true) {
        throw new Error(typeof response.error === 'string' ? response.error : fallbackError);
      }
      return { abandoned: false, response };
    } catch (err) {
      if (shouldAbandonOutcome?.()) return { abandoned: true };
      const error = err instanceof Error ? err : new Error(String(err));
      if (!isRetryableOutcomeError(err, error) || attempt >= OUTCOME_MAX_RETRIES) {
        throw error;
      }
      const delay = Math.min(OUTCOME_BASE_DELAY_MS * Math.pow(2, attempt), OUTCOME_MAX_DELAY_MS);
      const canContinue = await sleepOutcomeRetry(
        delay,
        shouldAbandonOutcome,
        abortController?.signal
      );
      if (!canContinue || shouldAbandonOutcome?.()) return { abandoned: true };
    }
  }
  return { abandoned: true };
}
