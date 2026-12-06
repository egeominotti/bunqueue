/**
 * Bunqueue Simple Mode — event triggers.
 * When a job completes/fails, automatically create another job while isolating
 * user callback errors and enqueue rejections.
 */

import type { Job } from '../job.js';
import type { Queue } from '../queue.js';
import type { JobOptions } from '../types.js';
import type { Worker } from '../worker.js';
import type { TriggerRule } from './types.js';

export type TriggerEnqueue<T> = (name: string, data: T, opts?: JobOptions) => Promise<unknown>;

export class TriggerManager<T = unknown, R = unknown> {
  private readonly rules: TriggerRule<T>[] = [];
  private readonly inFlight = new Set<Promise<void>>();
  private active = false;
  private readonly worker: Worker<T, R>;
  private readonly enqueue: TriggerEnqueue<T>;

  constructor(queue: Queue<T>, worker: Worker<T, R>, enqueue?: TriggerEnqueue<T>) {
    this.worker = worker;
    this.enqueue = enqueue ?? ((name, data, opts) => queue.add(name, data, opts));
  }

  add(rule: TriggerRule<T>): void {
    this.rules.push(rule);
    this.ensureActive();
  }

  private ensureActive(): void {
    if (this.active) return;
    this.active = true;

    this.worker.on('completed', (job, result) => {
      this.fire('completed', job as Job<T>, result);
    });

    this.worker.on('failed', (job, error) => {
      this.fire('failed', job as Job<T>, error);
    });
  }

  private reportError(err: unknown): void {
    if (this.worker.listenerCount('error') === 0) return;
    const error = err instanceof Error ? err : new Error(String(err));
    try {
      this.worker.emit('error', error);
    } catch {
      // Never let a throwing error listener disrupt job completion.
    }
  }

  private fire(event: 'completed' | 'failed', job: Job<T>, resultOrError: unknown): void {
    for (const rule of this.rules) {
      if (rule.on !== job.name) continue;
      if ((rule.event ?? 'completed') !== event) continue;

      let shouldFire = true;
      if (rule.condition) {
        try {
          shouldFire = Boolean(rule.condition(resultOrError, job));
        } catch (err) {
          this.reportError(err);
          continue;
        }
      }
      if (!shouldFire) continue;

      let data: T;
      try {
        data = rule.data(resultOrError, job);
      } catch (err) {
        this.reportError(err);
        continue;
      }

      const task = Promise.resolve()
        .then(() => this.enqueue(rule.create, data, rule.opts))
        .then(
          () => {},
          (err: unknown) => {
            this.reportError(err);
          }
        )
        .finally(() => {
          this.inFlight.delete(task);
        });
      this.inFlight.add(task);
    }
  }

  /** Wait for all in-flight trigger enqueue promises to settle. */
  async drain(): Promise<void> {
    while (this.inFlight.size > 0) {
      await Promise.all([...this.inFlight]);
    }
  }
}
