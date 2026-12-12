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

export async function resolveProcessorResult<T>(
  value: Promise<T> | ObservableLike<T> | T,
  source: AbortSignal | AbortHandleLike
): Promise<T> {
  if (source.aborted) {
    if (value instanceof Promise) void value.catch(() => undefined);
    throw abortError(source);
  }
  if (!isObservable<T>(value)) {
    return await value;
  }
  const signal = 'signal' in source ? source.signal : source;

  return await new Promise<T>((resolve, reject) => {
    let settled = false;
    let hasValue = false;
    let lastValue: T;
    let cleanup: (() => void) | undefined;
    let cleaned = false;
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
      callback();
      runCleanup();
    };
    const onAbort = () => finish(() => reject(abortError(signal)));
    signal.addEventListener('abort', onAbort, { once: true });

    try {
      const subscription = value.subscribe({
        next(nextValue) {
          hasValue = true;
          lastValue = nextValue;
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
