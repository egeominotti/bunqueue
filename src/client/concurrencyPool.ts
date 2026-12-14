import { assertPositiveSafeInteger } from '../domain/types/group';

export interface ConcurrencyPoolOptions {
  /** Maximum concurrent executions shared across all workers bound to this pool. */
  max: number;
}

interface PoolWaiter {
  readonly resolve: (release: () => void) => void;
  readonly reject: (error: Error) => void;
  readonly signal: AbortSignal | undefined;
  readonly cleanup: () => void;
}

function toAbortError(signal: AbortSignal): Error {
  if (signal.reason instanceof Error) return signal.reason;
  const err = new Error(
    signal.reason !== undefined ? String(signal.reason) : 'ConcurrencyPool acquire aborted'
  );
  err.name = 'AbortError';
  return err;
}

/**
 * Shared FIFO concurrency limiter coordinating pre-pull slot acquisition across
 * multiple `Worker`, `SandboxedWorker`, and `Bunqueue` instances.
 */
export class ConcurrencyPool {
  private _max: number;
  private _active = 0;
  private readonly waiters = new Set<PoolWaiter>();

  constructor(opts: ConcurrencyPoolOptions) {
    if (!opts || typeof opts !== 'object' || Array.isArray(opts)) {
      throw new TypeError('ConcurrencyPool: options must be an object');
    }
    assertPositiveSafeInteger(opts.max, 'ConcurrencyPool: max');
    this._max = opts.max;
  }

  get max(): number {
    return this._max;
  }

  set max(value: number) {
    assertPositiveSafeInteger(value, 'ConcurrencyPool: max');
    this._max = value;
    this.drainWaiters();
  }

  get active(): number {
    return this._active;
  }

  get waiting(): number {
    return this.waiters.size;
  }

  /**
   * Non-blocking slot acquisition. Succeeds only when capacity is available and no
   * FIFO waiter is ahead in line, preventing fast polling callers from starving waiters.
   */
  tryAcquire(): (() => void) | null {
    if (this._active >= this._max || this.waiters.size > 0) return null;
    this._active++;
    return this.createRelease();
  }

  /**
   * Acquire a concurrency slot, queuing in strict FIFO order when full.
   * Rejects immediately if `signal` is already aborted or aborts while waiting,
   * cleaning up its abort listener on both grant and cancellation.
   */
  acquire(signal?: AbortSignal): Promise<() => void> {
    if (signal?.aborted) return Promise.reject(toAbortError(signal));
    if (this._active < this._max && this.waiters.size === 0) {
      this._active++;
      return Promise.resolve(this.createRelease());
    }
    return new Promise<() => void>((resolve, reject) => {
      const onAbort = (): void => {
        if (!this.waiters.delete(waiter)) return;
        cleanup();
        reject(toAbortError(signal!));
      };
      const cleanup = (): void => {
        signal?.removeEventListener('abort', onAbort);
      };
      const waiter: PoolWaiter = { resolve, reject, signal, cleanup };
      this.waiters.add(waiter);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
  }

  private createRelease(): () => void {
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this._active--;
      this.drainWaiters();
    };
  }

  private drainWaiters(): void {
    while (this._active < this._max && this.waiters.size > 0) {
      const waiter = this.waiters.values().next().value;
      if (!waiter) break;
      this.waiters.delete(waiter);
      waiter.cleanup();
      if (waiter.signal?.aborted) {
        waiter.reject(toAbortError(waiter.signal));
        continue;
      }
      this._active++;
      waiter.resolve(this.createRelease());
    }
  }
}

export function assertConcurrencyPool(raw: unknown, owner: string): ConcurrencyPool | undefined {
  if (raw === undefined) return undefined;
  if (!(raw instanceof ConcurrencyPool)) {
    throw new TypeError(`${owner}: concurrencyPool must be a ConcurrencyPool instance`);
  }
  return raw;
}
