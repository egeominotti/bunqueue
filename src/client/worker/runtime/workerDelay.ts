import { assertDuration } from '../../../shared/durations';
import { safeTimeout, type SafeTimer } from '../../../shared/timers';
import { coerceNumericString } from '../../tcp/numeric';

/**
 * BullMQ-compatible `Worker.delay(milliseconds?, abortController?)` implementation.
 */
export async function workerDelay(
  milliseconds?: number,
  abortController?: AbortController
): Promise<void> {
  const requested = coerceNumericString(milliseconds ?? 0);
  if (typeof requested === 'number' && requested <= 0) return;
  const ms = assertDuration(requested, 'Worker.delay: milliseconds');
  if (ms === 0) return;
  const signal = abortController?.signal;
  if (signal?.aborted) throw new Error('Delay aborted');
  return new Promise<void>((resolve, reject) => {
    let timer: SafeTimer | null = null;
    const onAbort = (): void => {
      timer?.clear();
      reject(new Error('Delay aborted'));
    };
    timer = safeTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}
