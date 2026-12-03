/**
 * Bunqueue Simple Mode — circuit breaker for worker protection.
 * Guards concurrent failures while open, performs state transitions and
 * pause/resume before user hooks (isolated in try/catch), and gates half-open
 * recovery to a single probe job.
 */

import { legacyDelay } from '../legacy-coercion.js';
import { type SafeTimer, safeTimeout } from '../timing.js';
import type { WorkerBase } from '../worker-base.js';
import type { CircuitBreakerConfig, CircuitState } from './types.js';

function safeInvoke(fn: (() => void) | undefined): void {
  if (!fn) return;
  try {
    fn();
  } catch {
    // Isolate user hook errors so breaker state transitions always finish.
  }
}

export class WorkerCircuitBreaker {
  private state: CircuitState = 'closed';
  private epoch = 0;
  private failures = 0;
  private halfOpenProbeInFlight = false;
  private timer: SafeTimer | null = null;
  private destroyed = false;
  private readonly config: CircuitBreakerConfig;
  private readonly worker: WorkerBase;
  /** Validated by the Bunqueue constructor and read once. */
  private readonly threshold: number;
  private readonly resetTimeoutMs: number;

  constructor(config: CircuitBreakerConfig, worker: WorkerBase) {
    this.config = config;
    this.worker = worker;
    this.threshold = config.threshold ?? 5;
    this.resetTimeoutMs = legacyDelay(
      config.resetTimeout ?? 30000,
      'Bunqueue: circuitBreaker.resetTimeout',
      true
    );
  }

  get currentState(): CircuitState {
    return this.state;
  }

  isOpen(): boolean {
    return this.state === 'open';
  }

  /** Admit a job execution and return the breaker epoch (or null when rejected). */
  acquireEpoch(): number | null {
    if (this.destroyed || this.state === 'open') return null;
    if (this.state === 'half-open') {
      if (this.halfOpenProbeInFlight) return null;
      this.halfOpenProbeInFlight = true;
      return this.epoch;
    }
    return this.epoch;
  }

  /** Admit a job execution; in half-open state only one probe is admitted at a time. */
  tryAcquire(): boolean {
    return this.acquireEpoch() !== null;
  }

  onSuccess(expectedEpoch?: number): void {
    if (this.destroyed) return;
    if (expectedEpoch !== undefined && expectedEpoch !== this.epoch) return;
    if (this.state === 'half-open') {
      this.state = 'closed';
      this.epoch += 1;
      this.failures = 0;
      this.halfOpenProbeInFlight = false;
      safeInvoke(this.config.onClose);
    } else if (this.state === 'closed') {
      this.failures = 0;
    }
  }

  onFailure(expectedEpoch?: number): void {
    if (this.destroyed || this.state === 'open') return;
    if (expectedEpoch !== undefined && expectedEpoch !== this.epoch) return;
    this.failures++;

    if (this.state === 'half-open' || this.failures >= this.threshold) {
      this.open();
    }
  }

  private open(): void {
    if (this.destroyed) return;
    const failureCount = this.failures;
    this.state = 'open';
    this.epoch += 1;
    this.halfOpenProbeInFlight = false;
    this.worker.pause();

    this.timer?.clear();
    const timer = safeTimeout(() => {
      if (this.destroyed || this.timer !== timer) return;
      this.timer = null;
      this.state = 'half-open';
      this.epoch += 1;
      this.halfOpenProbeInFlight = false;
      this.worker.resume();
      safeInvoke(this.config.onHalfOpen);
    }, this.resetTimeoutMs);
    timer.unref();
    this.timer = timer;

    safeInvoke(() => this.config.onOpen?.(failureCount));
  }

  reset(): void {
    if (this.destroyed) return;
    this.state = 'closed';
    this.epoch += 1;
    this.failures = 0;
    this.halfOpenProbeInFlight = false;
    if (this.timer) {
      this.timer.clear();
      this.timer = null;
    }
    if (this.worker.isPaused()) {
      this.worker.resume();
    }
  }

  destroy(): void {
    this.destroyed = true;
    this.epoch += 1;
    this.halfOpenProbeInFlight = false;
    if (this.timer) {
      this.timer.clear();
      this.timer = null;
    }
  }
}
