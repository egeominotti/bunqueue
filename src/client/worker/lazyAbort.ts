/**
 * Lazy AbortController handle and per-job registry for worker deliveries.
 *
 * Avoids allocating a native `AbortController` (and a per-job `Set`) on the common
 * path where a processor neither reads `ctx.signal`, returns an Observable, nor
 * hits a timeout/cancellation. Materializes on first `.signal` access.
 */
export interface AbortHandleLike {
  readonly aborted: boolean;
  readonly reason: unknown;
  readonly signal: AbortSignal;
  abort(reason?: unknown): void;
}

export class LazyAbortHandle implements AbortHandleLike {
  private controller: AbortController | null = null;
  private _aborted = false;
  private _reason: unknown = undefined;

  get aborted(): boolean {
    return this.controller ? this.controller.signal.aborted : this._aborted;
  }

  get reason(): unknown {
    return this.controller ? this.controller.signal.reason : this._reason;
  }

  get signal(): AbortSignal {
    if (!this.controller) {
      this.controller = new AbortController();
      if (this._aborted) this.controller.abort(this._reason);
    }
    return this.controller.signal;
  }

  abort(reason?: unknown): void {
    if (this._aborted) return;
    this._aborted = true;
    this._reason = reason;
    if (this.controller && !this.controller.signal.aborted) {
      this.controller.abort(reason);
    }
  }
}

export class DeliveryAbortRegistry {
  private readonly entries = new Map<string, AbortHandleLike | Set<AbortHandleLike>>();

  create(jobId: string): AbortHandleLike {
    const handle = new LazyAbortHandle();
    const existing = this.entries.get(jobId);
    if (!existing) this.entries.set(jobId, handle);
    else if (existing instanceof Set) existing.add(handle);
    else this.entries.set(jobId, new Set([existing, handle]));
    return handle;
  }

  release(jobId: string, handle: AbortHandleLike): void {
    const existing = this.entries.get(jobId);
    if (!existing) return;
    if (existing instanceof Set) {
      existing.delete(handle);
      if (existing.size === 0) this.entries.delete(jobId);
    } else if (existing === handle) {
      this.entries.delete(jobId);
    }
  }

  abortJob(jobId: string, reason: string): boolean {
    const existing = this.entries.get(jobId);
    if (!existing) return false;
    if (existing instanceof Set) {
      if (existing.size === 0) return false;
      for (const handle of existing) handle.abort(new Error(reason));
    } else existing.abort(new Error(reason));
    return true;
  }

  abortAll(reason: string): void {
    for (const existing of this.entries.values()) {
      if (existing instanceof Set) {
        for (const handle of existing) handle.abort(new Error(reason));
      } else existing.abort(new Error(reason));
    }
    this.entries.clear();
  }
}
