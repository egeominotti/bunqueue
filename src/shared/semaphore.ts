/**
 * Semaphore for concurrency limiting
 * Used to limit parallel operations (e.g., TCP command processing)
 */

export class Semaphore {
  private permits: number;
  private readonly maxPermits: number;
  private readonly maxWaiting: number;
  private waitQueue: Array<() => void> = [];
  private head = 0;

  constructor(maxPermits: number, maxWaiting = Infinity) {
    this.permits = maxPermits;
    this.maxPermits = maxPermits;
    this.maxWaiting = maxWaiting;
  }

  /** Acquire a permit, waiting if necessary */
  async acquire(): Promise<void> {
    if (this.permits > 0) {
      this.permits--;
      return;
    }
    if (this.waiting() >= this.maxWaiting) {
      throw new Error('Too many queued operations on connection');
    }

    // Wait for a permit to be released
    return new Promise((resolve) => {
      this.waitQueue.push(resolve);
    });
  }

  /** Try to acquire a permit without waiting */
  tryAcquire(): boolean {
    if (this.permits > 0) {
      this.permits--;
      return true;
    }
    return false;
  }

  /** Release a permit - O(1) amortized head index */
  release(): void {
    if (this.head < this.waitQueue.length) {
      const next = this.waitQueue[this.head++];
      if (this.head >= 64 && this.head * 2 >= this.waitQueue.length) {
        this.waitQueue = this.waitQueue.slice(this.head);
        this.head = 0;
      }
      next();
    } else {
      if (this.waitQueue.length > 0) {
        this.waitQueue = [];
        this.head = 0;
      }
      // No waiters, increase available permits
      this.permits = Math.min(this.permits + 1, this.maxPermits);
    }
  }

  /** Get available permits */
  available(): number {
    return this.permits;
  }

  /** Get number of waiters */
  waiting(): number {
    return this.waitQueue.length - this.head;
  }
}

/**
 * Run function with semaphore-controlled concurrency
 */
export async function withSemaphore<T>(semaphore: Semaphore, fn: () => Promise<T>): Promise<T> {
  await semaphore.acquire();
  try {
    return await fn();
  } finally {
    semaphore.release();
  }
}
