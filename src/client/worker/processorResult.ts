import type { AbortHandleLike } from './lazyAbort';
import type { ObservableLike } from '../types';

function isObservable<T>(value: unknown): value is ObservableLike<T> {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { subscribe?: unknown }).subscribe === 'function'
  );
}

function abortError(source: AbortSignal | AbortHandleLike): Error {
  if (source.reason instanceof Error) return source.reason;
  return new DOMException('Job processing aborted', 'AbortError');
}

export interface ResolveProcessorResultOptions<T> {
  readonly onNext?: (value: T) => void | Promise<void>;
  readonly onEmit?: (value: T) => void;
  readonly drainTimeoutMs?: number;
}

const DEFAULT_CHECKPOINT_DRAIN_TIMEOUT_MS = 5_000;

function drainCheckpointChain(chain: Promise<void>, timeoutMs: number): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([
    chain,
    new Promise<void>((res) => {
      timer = setTimeout(res, timeoutMs);
    }),
  ]).finally(() => {
    if (timer !== undefined) clearTimeout(timer);
  });
}

export async function resolveProcessorResult<T>(
  value: Promise<T> | ObservableLike<T> | T,
  source: AbortSignal | AbortHandleLike,
  options?: ResolveProcessorResultOptions<T>
): Promise<T> {
  if (source.aborted) {
    if (value instanceof Promise) void value.catch(() => undefined);
    throw abortError(source);
  }
  if (!isObservable<T>(value)) {
    return await value;
  }
  const signal = 'signal' in source ? source.signal : source;
  const onEmit = options?.onEmit;
  const onNext = options?.onNext;
  const drainTimeoutMs = options?.drainTimeoutMs ?? DEFAULT_CHECKPOINT_DRAIN_TIMEOUT_MS;

  return await new Promise<T>((resolve, reject) => {
    let settled = false;
    let hasValue = false;
    let lastValue: T;
    let cleanup: (() => void) | undefined;
    let cleaned = false;
    let checkpointChain: Promise<void> = Promise.resolve();
    const runCleanup = () => {
      if (cleaned || !cleanup) return;
      cleaned = true;
      try {
        cleanup();
      } catch {
        // Observable teardown cannot change an already-settled processor result.
      }
    };
    const finish = (callback: () => void) => {
      if (settled) return;
      settled = true;
      signal.removeEventListener('abort', onAbort);
      runCleanup();
      void drainCheckpointChain(checkpointChain, drainTimeoutMs).then(callback, callback);
    };
    const onAbort = () => finish(() => reject(abortError(signal)));
    signal.addEventListener('abort', onAbort, { once: true });

    try {
      const subscription = value.subscribe({
        next(nextValue) {
          if (settled) return;
          hasValue = true;
          lastValue = nextValue;
          if (onEmit) {
            try {
              onEmit(nextValue);
            } catch {
              // Sync emit hook must not break Observable settlement.
            }
          }
          if (onNext) {
            checkpointChain = checkpointChain
              .then(() => onNext(nextValue))
              .then(
                () => undefined,
                () => undefined
              );
          }
        },
        error(error) {
          finish(() => reject(error));
        },
        complete() {
          finish(() =>
            hasValue
              ? resolve(lastValue)
              : reject(new Error('Processor Observable completed without a value'))
          );
        },
      });
      cleanup =
        typeof subscription === 'function'
          ? subscription
          : subscription
            ? () => subscription.unsubscribe()
            : undefined;
      if (settled) runCleanup();
      else if (signal.aborted) onAbort();
    } catch (error) {
      finish(() => reject(error));
    }
  });
}
