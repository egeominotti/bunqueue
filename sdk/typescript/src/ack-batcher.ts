/**
 * Batches completed-job ACKs into ACKB round-trips for higher throughput.
 *
 * Opt-in (see WorkerOptions.ackBatch). Items flush when the buffer reaches
 * `maxSize` or after `maxDelayMs`, whichever comes first; `flushAll()` drains
 * both buffered and in-flight flushes on shutdown.
 */

import type { Connection } from './connection.js';
import { CommandError, SerializationError } from './errors.js';
import { compact } from './frame.js';
import { ignoredAckIndices, terminalOutcomeWasApplied } from './terminal-outcome.js';
import { type SafeTimer, safeTimeout } from './timing.js';
import { callWithTransientRetry, isTransientSettlementError } from './worker-retry.js';

export interface AckItem {
  id: string;
  token: string;
  result: unknown;
  /** `applied` is defined only after a successful, authoritative response. */
  onSettled: (err?: unknown, applied?: boolean) => void;
}

function settleItem(item: AckItem, err: unknown, applied: boolean | undefined): void {
  try {
    item.onSettled(err, applied);
  } catch {
    // A callback error must never prevent remaining items from settling.
  }
}

const EMPTY_IGNORED: ReadonlySet<number> = new Set();

export class AckBatcher {
  private buffer: AckItem[] = [];
  private timer: SafeTimer | null = null;
  private stopped = false;
  private readonly stopController = new AbortController();
  private readonly inFlightFlushes = new Set<Promise<void>>();

  constructor(
    private readonly connection: Connection,
    private readonly maxSize: number,
    private readonly maxDelayMs: number
  ) {}

  add(item: AckItem): void {
    if (this.stopped) {
      settleItem(item, new Error('AckBatcher stopped'), undefined);
      return;
    }
    this.buffer.push(item);
    if (this.buffer.length >= this.maxSize) {
      void this.flush();
    } else if (!this.timer) {
      // unref: don't keep the process alive for a pending flush.
      this.timer = safeTimeout(() => void this.flush(), this.maxDelayMs).unref();
    }
  }

  /** Stop the batcher immediately, clearing any timer and failing buffered items. */
  stop(): void {
    this.stopped = true;
    this.stopController.abort();
    if (this.timer) {
      this.timer.clear();
      this.timer = null;
    }
    if (this.buffer.length === 0) return;
    const error = new Error('AckBatcher stopped');
    const remaining = this.buffer;
    this.buffer = [];
    for (const item of remaining) settleItem(item, error, undefined);
  }

  /** Wait for all currently executing ACKB / fallback flushes to settle. */
  async waitForInFlight(): Promise<void> {
    while (this.inFlightFlushes.size > 0) {
      await Promise.all([...this.inFlightFlushes]);
    }
  }

  /** Flush buffered items and wait until no buffered or in-flight flushes remain. */
  async flushAll(): Promise<void> {
    while (this.buffer.length > 0 || this.inFlightFlushes.size > 0) {
      if (this.buffer.length > 0) {
        await this.flush();
      } else {
        await this.waitForInFlight();
      }
    }
  }

  /** Send the buffered ACKs as one or two ACKB round-trips (no-op when empty). */
  flush(): Promise<void> {
    if (this.timer) {
      this.timer.clear();
      this.timer = null;
    }
    if (this.buffer.length === 0) return Promise.resolve();
    const batch = this.buffer;
    this.buffer = [];

    const task = this.dispatchBatch(batch).finally(() => {
      this.inFlightFlushes.delete(task);
    });
    this.inFlightFlushes.add(task);
    return task;
  }

  private async dispatchBatch(batch: AckItem[]): Promise<void> {
    let withResCount = 0;
    for (let i = 0; i < batch.length; i++) {
      if (batch[i].result !== undefined) withResCount++;
    }
    if (withResCount === 0) {
      await this.sendSubBatch(batch, false);
    } else if (withResCount === batch.length) {
      await this.sendSubBatch(batch, true);
    } else {
      const withResults: AckItem[] = [];
      const withoutResults: AckItem[] = [];
      for (let i = 0; i < batch.length; i++) {
        const item = batch[i];
        if (item.result !== undefined) withResults.push(item);
        else withoutResults.push(item);
      }
      await Promise.all([
        this.sendSubBatch(withResults, true),
        this.sendSubBatch(withoutResults, false),
      ]);
    }
  }

  private async sendSubBatch(batch: AckItem[], includeResults: boolean): Promise<void> {
    let error: unknown;
    let ignoredIndices: ReadonlySet<number> = EMPTY_IGNORED;
    try {
      const len = batch.length;
      const ids = new Array<string>(len);
      const tokens = new Array<string>(len);
      let cmd: { cmd: string; ids: string[]; tokens: string[]; results?: unknown[] };
      if (includeResults) {
        const results = new Array<unknown>(len);
        for (let i = 0; i < len; i++) {
          ids[i] = batch[i].id;
          tokens[i] = batch[i].token;
          results[i] = batch[i].result;
        }
        cmd = { cmd: 'ACKB', ids, tokens, results };
      } else {
        for (let i = 0; i < len; i++) {
          ids[i] = batch[i].id;
          tokens[i] = batch[i].token;
        }
        cmd = { cmd: 'ACKB', ids, tokens };
      }
      const response = await callWithTransientRetry(this.connection, cmd, {
        isAborted: () => this.stopped,
        signal: this.stopController.signal,
      });
      ignoredIndices = ignoredAckIndices(response.data, batch);
    } catch (err) {
      // Broker v2.9.24 rejects ACKB if a single token is stale, and local serialization
      // throws SerializationError if one result is invalid. Fall back per job to isolate siblings.
      if (
        (err instanceof CommandError || err instanceof SerializationError) &&
        !isTransientSettlementError(err) &&
        batch.length > 1
      ) {
        await this.fallbackIndividual(batch);
        return;
      }
      error = err ?? new Error('ACKB failed');
    }
    for (let index = 0; index < batch.length; index++) {
      settleItem(batch[index], error, error === undefined ? !ignoredIndices.has(index) : undefined);
    }
  }

  private async fallbackIndividual(batch: AckItem[]): Promise<void> {
    for (const item of batch) {
      if (this.stopped) {
        settleItem(item, new Error('AckBatcher stopped'), undefined);
        continue;
      }
      let itemError: unknown;
      let applied: boolean | undefined;
      try {
        const cmd = compact({
          cmd: 'ACK',
          id: item.id,
          token: item.token,
          ...(item.result !== undefined ? { result: item.result } : {}),
        }) as { cmd: string };
        const response = await callWithTransientRetry(this.connection, cmd, {
          isAborted: () => this.stopped,
          signal: this.stopController.signal,
        });
        applied = terminalOutcomeWasApplied(response.data);
      } catch (err) {
        itemError = err ?? new Error('ACK failed');
      }
      settleItem(item, itemError, itemError === undefined ? applied : undefined);
    }
  }
}
