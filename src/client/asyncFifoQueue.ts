/**
 * AsyncFifoQueue - FIFO completion queue for concurrent in-flight promises.
 *
 * Settled results (and rejections when `ignoreErrors` is false) are delivered
 * to `fetch()` callers strictly in completion order without ever triggering
 * unhandled promise rejections while queued.
 */

type SettledItem<T> =
  { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: unknown };

interface FetchWaiter<T> {
  readonly resolve: (value: T | void) => void;
  readonly reject: (reason: unknown) => void;
}

export class AsyncFifoQueue<T> {
  private readonly ignoreErrors: boolean;
  private readonly pending = new Set<Promise<void>>();
  private queued: Array<SettledItem<T> | undefined> = [];
  private queuedHead = 0;
  private waiters: Array<FetchWaiter<T> | undefined> = [];
  private waitersHead = 0;

  constructor(ignoreErrors = false) {
    this.ignoreErrors = ignoreErrors;
  }

  /** Track an in-flight promise and enqueue its settlement in completion order. */
  add(promise: Promise<T>): void {
    let tracked: Promise<void>;
    const settle = (item: SettledItem<T>): void => {
      this.pending.delete(tracked);
      if (!item.ok && this.ignoreErrors) {
        this.drainWaitersIfIdle();
        return;
      }
      const waiter = this.dequeueWaiter();
      if (waiter) {
        if (item.ok) waiter.resolve(item.value);
        else waiter.reject(item.error);
      } else {
        this.queued.push(item);
      }
      this.drainWaitersIfIdle();
    };

    tracked = Promise.resolve(promise).then(
      (value) => settle({ ok: true, value }),
      (error: unknown) => settle({ ok: false, error })
    );
    this.pending.add(tracked);
  }

  /** Fetch the next settled item in FIFO completion order, or `undefined` when drained. */
  fetch(): Promise<T | void> {
    const item = this.dequeueItem();
    if (item !== undefined) {
      return item.ok ? Promise.resolve(item.value) : Promise.reject(item.error);
    }
    if (this.pending.size === 0) {
      return Promise.resolve(undefined);
    }
    return new Promise<T | void>((resolve, reject) => {
      this.waiters.push({ resolve, reject });
    });
  }

  /** Number of unresolved promises currently tracked. */
  numPending(): number {
    return this.pending.size;
  }

  /** Number of settled items waiting to be fetched. */
  numQueued(): number {
    return this.queued.length - this.queuedHead;
  }

  /** Total number of pending plus queued items. */
  numTotal(): number {
    return this.numPending() + this.numQueued();
  }

  /** Wait until all currently pending promises have settled (never throws). */
  async waitAll(): Promise<void> {
    if (this.pending.size === 0) return;
    await Promise.all(Array.from(this.pending));
  }

  private dequeueItem(): SettledItem<T> | undefined {
    if (this.queuedHead >= this.queued.length) return undefined;
    const item = this.queued[this.queuedHead];
    this.queued[this.queuedHead] = undefined;
    this.queuedHead++;
    if (this.queuedHead === this.queued.length) {
      this.queued.length = 0;
      this.queuedHead = 0;
    } else if (this.queuedHead >= 64 && this.queuedHead * 2 >= this.queued.length) {
      this.queued = this.queued.slice(this.queuedHead);
      this.queuedHead = 0;
    }
    return item;
  }

  private dequeueWaiter(): FetchWaiter<T> | undefined {
    if (this.waitersHead >= this.waiters.length) return undefined;
    const waiter = this.waiters[this.waitersHead];
    this.waiters[this.waitersHead] = undefined;
    this.waitersHead++;
    if (this.waitersHead === this.waiters.length) {
      this.waiters.length = 0;
      this.waitersHead = 0;
    } else if (this.waitersHead >= 64 && this.waitersHead * 2 >= this.waiters.length) {
      this.waiters = this.waiters.slice(this.waitersHead);
      this.waitersHead = 0;
    }
    return waiter;
  }

  private drainWaitersIfIdle(): void {
    if (this.pending.size > 0 || this.numQueued() > 0) return;
    while (this.waitersHead < this.waiters.length) {
      const waiter = this.dequeueWaiter();
      waiter?.resolve(undefined);
    }
  }
}
