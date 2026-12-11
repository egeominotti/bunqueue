/**
 * ACK Batcher
 * Batches acknowledgments for efficient TCP communication
 */

import type { KeepJobsPolicy } from '../../domain/types/jobs/retention';
import type { PendingAck, TcpConnection } from './types';
import { safeTimeout, type SafeTimer } from '../../shared/timers';
import {
  executeAckBatchRequest,
  isItemPermanentAckError,
  isPermanentAckError,
  partitionActiveAcks,
  sendSingleAckWithRetry,
} from './ackOutcome';

/** ACK batcher configuration */
export interface AckBatcherConfig {
  batchSize: number;
  interval: number;
  embedded: boolean;
  maxBatchSize?: (pendingCount: number) => number;
  /** Receives an error thrown by `maxBatchSize`; the static `batchSize` applies instead. */
  onThresholdError?: (error: Error) => void;
  maxRetries?: number;
  retryDelayMs?: number;
}

const DEFAULT_MAX_RETRIES = 10;
const DEFAULT_RETRY_DELAY_MS = 100;
const MAX_RETRY_DELAY_MS = 2_000;

/**
 * Batches ACK operations for efficient processing
 */
export class AckBatcher {
  private readonly MAX_PENDING_ACKS = 10000;
  private readonly pendingAcks: PendingAck[] = [];
  private ackTimer: SafeTimer | null = null;
  private readonly config: AckBatcherConfig;
  private tcp: TcpConnection | null = null;
  private stopped = false;
  // Track in-flight flush operations to ensure all complete before close
  private readonly inFlightFlushes: Set<Promise<void>> = new Set();
  private readonly retryCancels: Set<() => void> = new Set();

  constructor(config: AckBatcherConfig) {
    this.config = config;
  }

  /** Set TCP connection */
  setTcp(tcp: TcpConnection | null): void {
    this.tcp = tcp;
  }

  /** Queue ACK for batch processing (with optional lock token) */
  async queue(
    id: string,
    result: unknown,
    token?: string,
    removeOnComplete?: KeepJobsPolicy,
    onQueued?: () => void,
    shouldAbandon?: () => boolean
  ): Promise<boolean> {
    if (this.stopped) return Promise.reject(new Error('AckBatcher stopped'));

    // Backpressure: never silently drop accepted ACKs. When the buffer is at/over
    // capacity, force a flush of the pending ACKs (sending them to the server)
    // before accepting more. If a flush is already in-flight, await it first to
    // avoid reentrancy/double-send, then re-check and flush any remainder.
    while (this.pendingAcks.length >= this.MAX_PENDING_ACKS && !this.stopped) {
      // Wait for any in-flight flush to drain the buffer it owns.
      await this.waitForInFlight();
      // If still over capacity (buffer refilled or nothing was in-flight),
      // flush the current pending ACKs ourselves to make room. The enclosing
      // while-loop already re-checks `stopped`, so at most one extra flush runs
      // if stop() lands during the await above (flushing on shutdown is fine).
      if (this.pendingAcks.length >= this.MAX_PENDING_ACKS && !this.stopped) {
        await this.startTrackedFlush();
      }
    }

    if (this.stopped) return Promise.reject(new Error('AckBatcher stopped'));

    return new Promise<boolean>((resolve, reject) => {
      // Transfer the delivery from the Worker's unqueued frontier into this
      // pending batch in one synchronous turn.
      onQueued?.();
      if (this.stopped) {
        reject(new Error('AckBatcher stopped'));
        return;
      }
      this.pendingAcks.push({
        id,
        result,
        token,
        removeOnComplete,
        shouldAbandon,
        resolve,
        reject,
      });

      if (!this.flushIfThresholdReached()) {
        this.ackTimer ??= safeTimeout(() => {
          this.ackTimer = null;
          void this.startTrackedFlush();
        }, this.config.interval);
      }
    });
  }

  /** Re-evaluate a dynamic batch ceiling after worker capacity changes. */
  notifyCapacityChanged(): void {
    this.flushIfThresholdReached();
  }

  /** Flush pending ACKs with retry logic */
  async flush(): Promise<void> {
    if (this.pendingAcks.length === 0) return;

    const batch = this.pendingAcks.splice(0, this.pendingAcks.length);

    this.ackTimer?.clear();
    this.ackTimer = null;

    await this.sendBatchWithRetry(batch);
  }

  /** Send batch with exponential backoff retry */
  private async sendBatchWithRetry(batch: PendingAck[]): Promise<void> {
    const maxRetries = this.config.maxRetries ?? DEFAULT_MAX_RETRIES;
    const baseDelay = this.config.retryDelayMs ?? DEFAULT_RETRY_DELAY_MS;
    let lastError: Error | null = null;
    let attempts = 0;

    for (let attempt = 0; attempt <= maxRetries; attempt++) {
      batch = partitionActiveAcks(batch);
      if (batch.length === 0) return;
      if (this.stopped) {
        // If stopped, don't retry - just fail remaining
        const error = new Error('AckBatcher stopped');
        for (const ack of batch) {
          ack.reject(error);
        }
        return;
      }

      attempts++;
      try {
        const ignoredIndices = await executeAckBatchRequest(batch, this.config.embedded, this.tcp);
        for (let index = 0; index < batch.length; index++) {
          batch[index].resolve(!ignoredIndices.has(index));
        }
        return;
      } catch (err) {
        lastError = err instanceof Error ? err : new Error(String(err));
        if (batch.length > 1 && isItemPermanentAckError(lastError.message)) {
          await this.sendItemsIndividually(batch, maxRetries, baseDelay);
          return;
        }
        if (isPermanentAckError(lastError)) break;
        if (attempt < maxRetries) {
          const delay = Math.min(baseDelay * Math.pow(2, attempt), MAX_RETRY_DELAY_MS);
          await this.sleepRetry(delay);
        }
      }
    }

    batch = partitionActiveAcks(batch);
    if (batch.length === 0) return;
    if (this.stopped) {
      const error = new Error('AckBatcher stopped');
      for (const ack of batch) ack.reject(error);
      return;
    }

    // All retries exhausted or permanent error
    console.error(
      `[AckBatcher] Flush failed after ${attempts} ${attempts === 1 ? 'attempt' : 'attempts'}:`,
      lastError?.message,
      `(${batch.length} acks lost)`
    );
    for (const ack of batch) ack.reject(lastError ?? new Error('Unknown error'));
  }

  /** Isolate an item-scoped batch error (e.g. one expired lock token) without poisoning siblings. */
  private async sendItemsIndividually(
    batch: PendingAck[],
    maxRetries: number,
    baseDelay: number
  ): Promise<void> {
    const deps = {
      embedded: this.config.embedded,
      getTcp: () => this.tcp,
      maxRetries,
      baseDelay,
      maxRetryDelayMs: MAX_RETRY_DELAY_MS,
      isStopped: () => this.stopped,
      sleepRetry: (ms: number) => this.sleepRetry(ms),
    };
    let fatalError: Error | null = null;
    for (const ack of batch) {
      if (ack.shouldAbandon?.()) {
        ack.resolve(false);
        continue;
      }
      if (fatalError) {
        ack.reject(fatalError);
        continue;
      }
      fatalError = await sendSingleAckWithRetry(ack, deps);
    }
  }

  private sleepRetry(delayMs: number): Promise<void> {
    if (this.stopped) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const cancel = () => {
        timer.clear();
        this.retryCancels.delete(cancel);
        resolve();
      };
      const timer = safeTimeout(cancel, delayMs);
      this.retryCancels.add(cancel);
    });
  }

  /** Stop and cleanup - rejects remaining buffered acks so callers never hang */
  stop(): void {
    this.stopped = true;
    this.ackTimer?.clear();
    this.ackTimer = null;
    for (const cancel of [...this.retryCancels]) cancel();
    const error = new Error('AckBatcher stopped');
    const remaining = this.pendingAcks.splice(0, this.pendingAcks.length);
    for (const ack of remaining) ack.reject(error);
  }

  /** Check if there are pending acks */
  hasPending(): boolean {
    return this.pendingAcks.length > 0;
  }

  /** Wait for all in-flight flush operations to complete */
  async waitForInFlight(): Promise<void> {
    while (this.inFlightFlushes.size > 0) {
      await Promise.all([...this.inFlightFlushes]);
    }
  }

  /**
   * Never throws: `queue()` evaluates this after an ACK is already buffered, and
   * `notifyCapacityChanged()` runs from worker setters and failure paths. A
   * throwing dynamic ceiling falls back to the static `batchSize`, so the ACK
   * stays owned by this batcher and is still flushed by size or by the timer.
   */
  private effectiveBatchSize(): number {
    const dynamicMaximum = this.config.maxBatchSize;
    if (dynamicMaximum === undefined) return this.config.batchSize;
    let maximum: number;
    try {
      maximum = dynamicMaximum(this.pendingAcks.length);
    } catch (errorValue) {
      this.reportThresholdError(errorValue);
      return this.config.batchSize;
    }
    return Math.min(this.config.batchSize, maximum);
  }

  private reportThresholdError(errorValue: unknown): void {
    try {
      const error = errorValue instanceof Error ? errorValue : new Error(String(errorValue));
      this.config.onThresholdError?.(error);
    } catch {
      // Reporting is best effort: it must never strand or reject a buffered ACK.
    }
  }

  private flushIfThresholdReached(): boolean {
    if (
      this.stopped ||
      this.pendingAcks.length === 0 ||
      this.pendingAcks.length < this.effectiveBatchSize()
    ) {
      return false;
    }
    void this.startTrackedFlush();
    return true;
  }

  private startTrackedFlush(): Promise<void> {
    const flushPromise = this.flush();
    this.inFlightFlushes.add(flushPromise);
    void flushPromise.finally(() => this.inFlightFlushes.delete(flushPromise));
    return flushPromise;
  }
}
