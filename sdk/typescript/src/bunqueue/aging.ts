/**
 * Bunqueue Simple Mode — priority aging.
 * Automatically boosts the priority of old waiting/prioritized jobs over TCP.
 */

import { numericString } from '../legacy-coercion.js';
import type { Queue } from '../queue.js';
import { type SafeTimer, safeInterval } from '../timing.js';
import type { PriorityAgingConfig } from './types.js';

/** A failed tick is skipped; the interval keeps running. */
const skipFailedTick = (): void => undefined;

export class PriorityAger<T = unknown> {
  private timer: SafeTimer | null = null;
  private generation = 0;
  /** The tick in progress, of any generation; at most one runs at a time. */
  private inFlight: Promise<void> | null = null;
  private readonly queue: Queue<T>;
  /** Validated by the Bunqueue constructor and read once. */
  private readonly interval: number;
  private readonly minAge: number;
  private readonly boost: number;
  private readonly maxPriority: number;
  private readonly maxScan: number;

  constructor(config: PriorityAgingConfig, queue: Queue<T>) {
    this.queue = queue;
    this.interval = numericString(config.interval ?? 60000) as number;
    this.minAge = config.minAge ?? 60000;
    this.boost = config.boost ?? 1;
    this.maxPriority = config.maxPriority ?? 100;
    this.maxScan = config.maxScan ?? 100;
  }

  start(): void {
    if (this.timer !== null) return;
    const generation = ++this.generation;
    this.timer = safeInterval(() => this.runTick(generation), this.interval).unref();
  }

  private runTick(generation: number): void {
    if (generation !== this.generation || this.inFlight !== null) return;
    const run: Promise<void> = this.tick(generation)
      .catch(skipFailedTick)
      .finally(() => {
        if (this.inFlight === run) this.inFlight = null;
      });
    this.inFlight = run;
  }

  private async tick(generation: number): Promise<void> {
    if (generation !== this.generation) return;
    const { minAge, boost, maxPriority, maxScan } = this;
    if (maxScan < 0 || Number.isNaN(maxScan) || boost < 0 || Number.isNaN(boost)) return;

    // Both waiting and prioritized jobs (priority > 0 means "prioritized")
    const [waiting, prioritized] = await Promise.all([
      this.queue.getJobs({ state: 'waiting', start: 0, end: maxScan }),
      this.queue.getJobs({ state: 'prioritized', start: 0, end: maxScan }),
    ]);
    if (generation !== this.generation) return;
    const combined = [...waiting, ...prioritized];
    const jobs = maxScan > 0 ? combined.slice(0, maxScan) : combined;
    const now = Date.now();

    for (const job of jobs) {
      if (generation !== this.generation) return;
      const age = now - job.timestamp;
      if (age >= minAge && job.priority < maxPriority) {
        const newPriority = Math.min(job.priority + boost, maxPriority);
        if (!Number.isFinite(newPriority) || newPriority < job.priority) continue;
        if (boost > 0 && newPriority === job.priority) continue;
        try {
          await this.queue.changeJobPriority(job.id, { priority: newPriority });
        } catch {
          // Best-effort — the job may have been processed meanwhile
        }
      }
    }
  }

  destroy(): void {
    this.generation++;
    const timer = this.timer;
    this.timer = null;
    timer?.clear();
  }
}
