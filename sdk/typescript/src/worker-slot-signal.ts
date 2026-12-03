/** One-shot wake-up used by the pull loop while every worker slot is busy. */
export class SlotSignal {
  private waiter: (() => void) | null = null;

  wait(timeoutMs: number): Promise<void> {
    return new Promise((resolve) => {
      let settled = false;
      const finish = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (this.waiter === finish) this.waiter = null;
        resolve();
      };
      const timer = setTimeout(finish, timeoutMs);
      this.waiter = finish;
    });
  }

  notify(): void {
    this.waiter?.();
  }
}

/** One-shot worker readiness gate: settles once on registration or rejects cleanly on pre-ready close. */
export class ReadyGate {
  readonly promise: Promise<void>;
  private resolveFn: (() => void) | null = null;
  private rejectFn: ((err: Error) => void) | null = null;
  private ready = false;

  constructor() {
    this.promise = new Promise<void>((resolve, reject) => {
      this.resolveFn = resolve;
      this.rejectFn = reject;
    });
    // Suppress unhandled rejection when no caller awaits waitUntilReady().
    this.promise.catch(() => {});
  }

  get isReady(): boolean {
    return this.ready;
  }

  markReady(): boolean {
    if (this.ready) return false;
    this.ready = true;
    this.resolveFn?.();
    this.resolveFn = null;
    this.rejectFn = null;
    return true;
  }

  failIfPending(err: Error): void {
    if (this.ready) return;
    this.rejectFn?.(err);
    this.resolveFn = null;
    this.rejectFn = null;
  }
}
