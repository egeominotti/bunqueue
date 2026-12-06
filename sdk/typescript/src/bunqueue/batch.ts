/**
 * Bunqueue Simple Mode — batch processing.
 * Accumulates jobs and processes them in groups; flushes on size, on timeout,
 * and on destroy (close).
 */

import type { Job } from '../job.js';
import { legacyDelay } from '../legacy-coercion.js';
import { type SafeTimer, safeTimeout } from '../timing.js';
import type { Processor } from '../worker-types.js';
import type { BatchConfig } from './types.js';

interface BufferEntry<T, R> {
  job: Job<T>;
  resolve: (value: R) => void;
  reject: (err: Error) => void;
}

export class BatchAccumulator<T = unknown, R = unknown> {
  private readonly buffer: BufferEntry<T, R>[] = [];
  private timer: SafeTimer | null = null;
  private draining = false;
  private destroyed = false;
  private readonly config: BatchConfig<T, R>;
  /** Validated by the Bunqueue constructor; read once so the hot path does no lookups. */
  private readonly size: number;
  private readonly timeoutMs: number;

  constructor(config: BatchConfig<T, R>) {
    this.config = config;
    this.size = config.size;
    this.timeoutMs = legacyDelay(config.timeout ?? 5000, 'Bunqueue: batch.timeout');
  }

  /** Build a Processor that buffers jobs into batches. */
  buildProcessor(): Processor<T, R> {
    return (job: Job<T>): Promise<R> => {
      if (this.destroyed) {
        return Promise.reject(new Error('BatchAccumulator has been destroyed'));
      }
      return new Promise<R>((resolve, reject) => {
        this.buffer.push({ job, resolve, reject });

        if (this.buffer.length >= this.size) {
          this.flush();
        } else if (!this.timer) {
          const delay = this.draining ? 0 : this.timeoutMs;
          this.timer = safeTimeout(this.flushOnTimeout, delay).unref();
        }
      });
    };
  }

  private readonly flushOnTimeout = (): void => {
    this.flush();
  };

  flush(): void {
    if (this.timer) {
      this.timer.clear();
      this.timer = null;
    }

    const batch = this.buffer.splice(0);
    if (batch.length === 0) return;

    const jobs = batch.map((b) => b.job);
    Promise.resolve()
      .then(() => this.config.processor(jobs))
      .then(
        (results) => {
          if (!Array.isArray(results)) {
            const err = new TypeError('Batch processor must return an array of results');
            for (const b of batch) b.reject(err);
            return;
          }
          for (let i = 0; i < batch.length; i++) {
            batch[i].resolve(results[i] === undefined ? (undefined as unknown as R) : results[i]);
          }
        },
        (err: unknown) => {
          const error = err instanceof Error ? err : new Error(String(err));
          for (const b of batch) {
            b.reject(error);
          }
        }
      );
  }

  /** Enter graceful drain: flush current buffered items and flush any arriving stragglers immediately. */
  startDrain(): void {
    this.draining = true;
    if (this.buffer.length > 0) this.flush();
  }

  destroy(force = false): void {
    this.destroyed = true;
    if (this.timer) {
      this.timer.clear();
      this.timer = null;
    }
    if (force) {
      const abandoned = this.buffer.splice(0);
      if (abandoned.length > 0) {
        const err = new Error('BatchAccumulator destroyed');
        for (const b of abandoned) b.reject(err);
      }
      return;
    }
    if (this.buffer.length > 0) {
      this.flush();
    }
  }
}
