import { safeDeadline, type SafeTimer } from '../../shared/timers';

interface TimerEntry {
  readonly queue: string;
  readonly timer: SafeTimer;
}

/**
 * Unref'd deadline timers that wake long-polling waiters when a temporary
 * global or per-group concurrency limit expires.
 */
export class ExpiryWakeTimers {
  private readonly entries = new Map<string, TimerEntry>();
  private readonly byQueue = new Map<string, Set<string>>();

  schedule(queue: string, key: string, expiresAt: number | null, onExpire: () => void): void {
    this.cancel(key);
    if (expiresAt === null || !Number.isFinite(expiresAt)) return;
    const timer = safeDeadline(() => {
      this.deleteEntry(key);
      onExpire();
    }, expiresAt).unref();
    this.entries.set(key, { queue, timer });
    let keys = this.byQueue.get(queue);
    if (!keys) {
      keys = new Set<string>();
      this.byQueue.set(queue, keys);
    }
    keys.add(key);
  }

  cancel(key: string): void {
    const entry = this.entries.get(key);
    if (!entry) return;
    entry.timer.clear();
    this.deleteEntry(key);
  }

  cancelQueue(queue: string): void {
    const keys = this.byQueue.get(queue);
    if (!keys) return;
    for (const key of [...keys]) this.cancel(key);
  }

  clear(): void {
    for (const entry of this.entries.values()) entry.timer.clear();
    this.entries.clear();
    this.byQueue.clear();
  }

  private deleteEntry(key: string): void {
    const entry = this.entries.get(key);
    if (!entry) return;
    this.entries.delete(key);
    const keys = this.byQueue.get(entry.queue);
    if (keys) {
      keys.delete(key);
      if (keys.size === 0) this.byQueue.delete(entry.queue);
    }
  }
}
